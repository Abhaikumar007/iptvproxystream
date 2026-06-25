"""Phase 4 smoke test: multi-provider dedup end-to-end.

Wires up TWO FakeProviders serving slightly different versions of the same
channels (different names, same tvg-ids), then verifies the merger collapses
them into unified channels with multiple sources.
"""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider

from providers.models import LiveStream, Series, VodStream


class FakeProviderA(FakeProvider):
    """Provider A: serves beIN Sports 1 HD (with tvg-id) + BBC News + Matrix (1999)."""
    def __init__(self):
        super().__init__(provider_id="provider_a", display_name="Provider A")
        # Override provider_id on all child objects
        for s in self.live_streams:
            s.provider_id = "provider_a"
        for v in self.vod_streams:
            v.provider_id = "provider_a"
        for s in self.series:
            s.provider_id = "provider_a"


class FakeProviderB(FakeProvider):
    """Provider B: serves BeIN 1 (same tvg-id as A's beIN Sports 1 HD) + different VOD."""
    def __init__(self):
        super().__init__(provider_id="provider_b", display_name="Provider B")
        # Override streams — same tvg-ids as A but different names
        self.live_streams = [
            LiveStream(
                stream_id="B1001", name="BeIN 1",  # DIFFERENT name
                category_id="2",
                epg_channel_id="beinsports1",  # SAME tvg-id as A
                direct_url="https://b.local/live/B1001.ts",
                provider_id="provider_b",
            ),
            LiveStream(
                stream_id="B1002", name="BBC News HD",  # close to A's "BBC News"
                category_id="1",
                epg_channel_id="bbcnews",  # SAME tvg-id
                direct_url="https://b.local/live/B1002.ts",
                provider_id="provider_b",
            ),
            # Extra channel only B has
            LiveStream(
                stream_id="B1003", name="Discovery Channel",
                category_id="3",
                epg_channel_id="discovery",
                direct_url="https://b.local/live/B1003.ts",
                provider_id="provider_b",
            ),
        ]
        # Same VOD title+year as A — should merge
        self.vod_streams = [
            VodStream(
                vod_id="B5001", name="The Matrix",
                category_id="10", year=1999, rating=8.7,
                poster="https://b.local/matrix.jpg",
                container_extension="mp4",
                direct_url="https://b.local/movie/B5001.mp4",
                provider_id="provider_b",
            ),
        ]
        self.series = [
            Series(series_id="B7001", name="Breaking Bad",
                   category_id="20", rating=9.5,
                   cover="https://b.local/bb.jpg",
                   provider_id="provider_b"),
        ]


async def main():
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"

    import providers.registry as pr_module
    from providers.registry import ProviderRegistry
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    new_registry._providers["provider_a"] = FakeProviderA()
    new_registry._providers["provider_b"] = FakeProviderB()
    # Provider B has higher priority (lower number = tried first)
    new_registry._providers["provider_b"]._priority = 5  # B is preferred
    new_registry._providers["provider_a"]._priority = 10
    pr_module.provider_registry = new_registry

    import aggregator.catalog as cat_module
    from aggregator.catalog import CatalogManager
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    await new_catalog.refresh_now()

    snap = new_catalog.snapshot
    print("=== Catalog merged from 2 providers ===")
    print(f"  Live categories: {len(snap.unified_live_categories)}")
    print(f"  Unified channels: {len(snap.unified_channels)}")
    print(f"  VOD categories:   {len(snap.unified_vod_categories)}")
    print(f"  Unified VOD:      {len(snap.unified_vod)}")
    print(f"  Series categories: {len(snap.unified_series_categories)}")
    print(f"  Unified series:   {len(snap.unified_series)}")

    print("\n=== Unified channels (should show 3, not 5) ===")
    # Provider A: beIN Sports 1 HD, BBC News
    # Provider B: BeIN 1 (tvg-id match with A's beIN), BBC News HD (tvg-id match with A's BBC), Discovery
    # Expected: 3 unified channels (beIN, BBC, Discovery) — each of beIN and BBC has 2 sources
    for c in snap.unified_channels:
        sources_str = ", ".join(f"{s.provider_id}:{s.stream_id}" for s in c.sources)
        best = c.best_source()
        best_str = best.provider_id if best else None
        print(f"  - {c.name!r} (id={c.unified_id}) sources=[{sources_str}] best={best_str}")

    assert len(snap.unified_channels) == 3, f"expected 3 unified channels, got {len(snap.unified_channels)}"

    # Verify beIN channel has 2 sources
    bein = next(c for c in snap.unified_channels if "beIN" in c.name or "bein" in c.name.lower())
    assert len(bein.sources) == 2, f"beIN should have 2 sources, got {len(bein.sources)}"
    # Provider B has higher priority (5 < 10), so best_source should be B
    best = bein.best_source()
    assert best.provider_id == "provider_b", f"best should be provider_b (priority 5), got {best.provider_id}"

    # Verify BBC channel has 2 sources
    bbc = next(c for c in snap.unified_channels if "bbc" in c.name.lower())
    assert len(bbc.sources) == 2

    # Verify Discovery has only 1 source
    disc = next(c for c in snap.unified_channels if "discovery" in c.name.lower())
    assert len(disc.sources) == 1
    assert disc.sources[0].provider_id == "provider_b"

    print("\n=== Unified VOD (should be 1, not 2 — same title + year) ===")
    for v in snap.unified_vod:
        sources_str = ", ".join(f"{s.provider_id}:{s.vod_id}" for s in v.sources)
        print(f"  - {v.name!r} ({v.year}) sources=[{sources_str}]")
    assert len(snap.unified_vod) == 1
    assert len(snap.unified_vod[0].sources) == 2

    print("\n=== Unified series (should be 1, not 2 — same title) ===")
    for s in snap.unified_series:
        sources_str = ", ".join(f"{src.provider_id}:{src.series_id}" for src in s.sources)
        print(f"  - {s.name!r} sources=[{sources_str}]")
    assert len(snap.unified_series) == 1
    assert len(snap.unified_series[0].sources) == 2

    # --- Now exercise the Xtream API to verify it serves unified content ---
    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        print("\n=== GET /player_api.php?action=get_live_streams ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_live_streams")
        streams = r.json()
        print(f"  HTTP {r.status_code}  count={len(streams)} (expected 3)")
        for s in streams:
            print(f"    - id={s['stream_id']} name={s['name']!r}")
        assert len(streams) == 3

        # Pick the beIN channel and stream it — should use provider_b (higher priority)
        bein_id = bein.unified_id
        print(f"\n=== GET /live/testuser/testpass/{bein_id}.ts ===")
        # Patch httpx inside aggregator.failover (that's where the actual
        # upstream calls happen now — Phase 5 wrapped streaming in the failover manager)
        import aggregator.failover as failover_module
        original_async_client = failover_module.httpx.AsyncClient

        captured = {"url": None}
        class FakeStreamResp:
            status_code = 200
            reason_phrase = "OK"
            async def aiter_raw(self, chunk_size=1024):
                yield b"TS_DATA_FROM_B"
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False

        class FakeAsyncClient:
            def __init__(self, *args, **kwargs): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
            async def aclose(self): pass
            def stream(self, method, url, **kwargs):
                captured["url"] = url
                return FakeStreamResp()

        failover_module.httpx.AsyncClient = FakeAsyncClient
        try:
            r = await client.get(f"/live/testuser/testpass/{bein_id}.ts",
                                 follow_redirects=False)
            print(f"  HTTP {r.status_code}  body={r.content!r}")
            print(f"  upstream called: {captured['url']}")
            # Should have called Provider B's URL (priority 5 < 10)
            assert captured["url"] == "https://b.local/live/B1001.ts", (
                f"expected provider B's URL, got {captured['url']}"
            )
            print("  ✓ Failover-preferred provider B was used")
        finally:
            failover_module.httpx.AsyncClient = original_async_client

    # Restore
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)

    print("\n✅ All Phase 4 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
