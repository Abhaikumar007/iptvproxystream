"""Phase 5 smoke test: live stream failover end-to-end.

Wires up a unified channel with TWO providers, where Provider A returns 403
and Provider B returns streaming bytes. Verifies the proxy:
  1. Tries Provider A first (priority 10)
  2. Detects the 403
  3. Records the failover event
  4. Puts A in cooldown
  5. Switches to Provider B (priority 20)
  6. Streams B's bytes to the client
  7. The failover log endpoint shows the switch

Then verifies cooldown behavior:
  8. Second stream request skips A entirely (cooldown active)
"""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider

from aggregator.failover import failover_log, source_cooldown
from providers.models import LiveStream


class ProviderAFails(FakeProvider):
    """Provider A: beIN Sports 1 HD (tvg-id matches B), priority 10."""
    def __init__(self):
        super().__init__(provider_id="provider_a", display_name="Provider A")
        # Override stream's direct_url — we'll patch httpx to return 403 for A
        for s in self.live_streams:
            s.provider_id = "provider_a"
            s.direct_url = "https://provider_a.local/live/1001.ts"
        for v in self.vod_streams:
            v.provider_id = "provider_a"
        for s in self.series:
            s.provider_id = "provider_a"


class ProviderBWorks(FakeProvider):
    """Provider B: BeIN 1 (tvg-id matches A), priority 20."""
    def __init__(self):
        super().__init__(provider_id="provider_b", display_name="Provider B")
        self.live_streams = [
            LiveStream(
                stream_id="B1001", name="BeIN 1",
                category_id="2",
                epg_channel_id="beinsports1",  # SAME tvg-id as A
                direct_url="https://provider_b.local/live/B1001.ts",
                provider_id="provider_b",
            ),
        ]
        self.vod_streams = []
        self.series = []


async def main():
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"
    settings.admin_username = "admin"
    settings.admin_password_plain = "adminpass"
    import admin.auth
    admin.auth._cached_hash = None
    # Set a short cooldown for the test (default is 5 min — too long to wait)
    original_cooldown = settings.failover_cooldown_seconds
    settings.failover_cooldown_seconds = 2

    # Reset failover state
    failover_log.clear()
    source_cooldown.clear()
    # Phase 6: also reset health scores so they don't affect source selection
    from aggregator.health import health_manager
    health_manager.clear()

    import providers.registry as pr_module
    from providers.registry import ProviderRegistry
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    new_registry._providers["provider_a"] = ProviderAFails()
    new_registry._providers["provider_b"] = ProviderBWorks()
    # A is preferred (priority 10), B is backup (priority 20)
    new_registry._providers["provider_a"]._priority = 10
    new_registry._providers["provider_b"]._priority = 20
    pr_module.provider_registry = new_registry

    import aggregator.catalog as cat_module
    from aggregator.catalog import CatalogManager
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    await new_catalog.refresh_now()

    snap = new_catalog.snapshot
    print("=== Catalog ===")
    print(f"  Unified channels: {len(snap.unified_channels)}")
    for c in snap.unified_channels:
        sources_str = ", ".join(
            f"{s.provider_id}(prio={s.priority})" for s in c.sources
        )
        print(f"    - {c.name!r} sources=[{sources_str}]")

    bein = next(c for c in snap.unified_channels if "bein" in c.name.lower())
    assert len(bein.sources) == 2
    print("\n  beIN has 2 sources (A=priority 10, B=priority 20)")

    # Patch httpx inside failover module
    import aggregator.failover as failover_module
    original_async_client = failover_module.httpx.AsyncClient

    class FakeStreamResp:
        def __init__(self, status_code, chunks, reason="OK"):
            self.status_code = status_code
            self.reason_phrase = reason
            self._chunks = chunks
        async def aiter_raw(self, chunk_size=1024):
            for c in self._chunks:
                yield c
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def aclose(self): pass
        def stream(self, method, url, **kwargs):
            if "provider_a.local" in url:
                return FakeStreamResp(403, [], "Forbidden")
            elif "provider_b.local" in url:
                return FakeStreamResp(200, [b"B_CHUNK_1_", b"B_CHUNK_2_", b"END"], "OK")
            return FakeStreamResp(404, [], "Not Found")

    failover_module.httpx.AsyncClient = FakeAsyncClient

    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Log in to admin panel (Phase 10 requires auth for /admin/* endpoints)
        await client.post("/admin/login",
                         data={"username": "admin", "password": "adminpass"},
                         follow_redirects=False)
        print("\n=== Test 1: Stream beIN — A should fail with 403, B should succeed ===")
        r = await client.get(f"/live/testuser/testpass/{bein.unified_id}.ts",
                             follow_redirects=False)
        body = r.content
        print(f"  HTTP {r.status_code}")
        print(f"  Body: {body!r}")
        assert body == b"B_CHUNK_1_B_CHUNK_2_END", f"expected B's chunks, got {body!r}"
        print("  ✓ Got Provider B's bytes")

        print("\n=== Test 2: Failover log should show the switch ===")
        r = await client.get("/admin/failover-log?limit=10")
        data = r.json()
        print(f"  HTTP {r.status_code}  events={data['total_logged']}  cooldowns={data['active_cooldowns']}")
        for ev in data["events"]:
            print(f"    - {ev['timestamp']}  {ev['from_provider']} → {ev['to_provider']}  "
                  f"reason={ev['reason']}  detail={ev['detail']!r}")
        assert data["total_logged"] >= 1
        # Find the A→B switch event (or A-failed event)
        a_failed = [ev for ev in data["events"] if ev["from_provider"] == "provider_a"]
        assert len(a_failed) >= 1
        assert a_failed[0]["reason"] == "http_403"
        print("  ✓ Failover event logged with reason=http_403")

        print("\n=== Test 3: Cooldowns endpoint should show A in cooldown ===")
        r = await client.get("/admin/cooldowns")
        data = r.json()
        print(f"  HTTP {r.status_code}  count={data['count']}")
        for cd in data["cooldowns"]:
            print(f"    - provider={cd['provider_id']} stream={cd['stream_id']} "
                  f"reason={cd['reason']} expires_in={cd['expires_in_seconds']}s")
        assert data["count"] == 1
        assert data["cooldowns"][0]["provider_id"] == "provider_a"
        print("  ✓ Provider A is in cooldown")

        print("\n=== Test 4: Second stream request should skip A (cooldown) ===")
        # Reset the mock's URL capture if needed
        urls_called = []
        original_stream = FakeAsyncClient.stream
        def tracking_stream(self, method, url, **kwargs):
            urls_called.append(url)
            return original_stream(self, method, url, **kwargs)
        FakeAsyncClient.stream = tracking_stream

        r = await client.get(f"/live/testuser/testpass/{bein.unified_id}.ts",
                             follow_redirects=False)
        body2 = r.content
        print(f"  HTTP {r.status_code}")
        print(f"  Body: {body2!r}")
        print(f"  URLs called: {urls_called}")
        assert body2 == b"B_CHUNK_1_B_CHUNK_2_END"
        # A should NOT have been called — only B
        assert all("provider_b.local" in u for u in urls_called), (
            f"expected only provider B URLs, got {urls_called}"
        )
        print("  ✓ Only Provider B was called (A skipped due to cooldown)")

        print("\n=== Test 5: Wait for cooldown to expire → A is eligible again ===")
        FakeAsyncClient.stream = original_stream  # restore
        print("  Waiting 2.5 seconds for cooldown to expire...")
        await asyncio.sleep(2.5)

        r = await client.get("/admin/cooldowns")
        data = r.json()
        print(f"  Cooldowns after wait: {data['count']}")
        assert data["count"] == 0, f"expected cooldown to expire, still {data['count']} active"
        print("  ✓ Cooldown expired, A is eligible again")

        print("\n=== Test 6: Clear cooldowns manually via admin endpoint ===")
        # Re-block A by streaming again (A returns 403 again)
        # Note: with Phase 6 health scoring, A's score (50) is now lower than B's (100),
        # so the failover manager will pick B first — no new failover event happens.
        # To force A to be retried, we need to clear health scores too.
        r = await client.post("/admin/health/clear")
        print(f"  Cleared health scores: {r.json()}")
        r = await client.get(f"/live/testuser/testpass/{bein.unified_id}.ts",
                             follow_redirects=False)
        r = await client.get("/admin/cooldowns")
        assert r.json()["count"] >= 1, (
            f"expected A to fail again and be put in cooldown, got {r.json()}"
        )
        print(f"  Re-triggered failover, cooldowns={r.json()['count']}")

        r = await client.post("/admin/cooldowns/clear")
        data = r.json()
        print(f"  POST /admin/cooldowns/clear → {r.status_code}: {data}")
        assert data["cleared"] >= 1

        r = await client.get("/admin/cooldowns")
        assert r.json()["count"] == 0
        print("  ✓ All cooldowns cleared")

    # Restore
    failover_module.httpx.AsyncClient = original_async_client
    settings.failover_cooldown_seconds = original_cooldown
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    failover_log.clear()
    source_cooldown.clear()
    health_manager.clear()
    importlib.reload(main_module)

    print("\n✅ All Phase 5 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
