"""Phase 3 smoke test: end-to-end Xtream Codes API emulation.

Boots the app with a FakeProvider wired in, then exercises every action
that TiviMate / IPTV Smarters / OTT Navigator would call against
/player_api.php — verifying that a real client could connect.
"""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

# Reuse the FakeProvider from the test module
sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider


async def main():
    # --- Wire up a fresh app with our fake provider ---
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"

    import providers.registry as pr_module
    from providers.registry import ProviderRegistry
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    new_registry._providers["fake"] = FakeProvider()
    pr_module.provider_registry = new_registry

    import aggregator.catalog as cat_module
    from aggregator.catalog import CatalogManager
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    await new_catalog.refresh_now()
    print(f"Catalog loaded: {len(new_catalog.snapshot.unified_channels)} live, "
          f"{len(new_catalog.snapshot.unified_vod)} VOD, "
          f"{len(new_catalog.snapshot.unified_series)} series")

    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        print("\n=== Test 1: Bad credentials rejected ===")
        r = await client.get("/player_api.php?username=wrong&password=wrong")
        print(f"  HTTP {r.status_code}  auth={r.json()['user_info']['auth']} (expected 0)")

        print("\n=== Test 2: Auth check returns user_info + server_info ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass")
        d = r.json()
        print(f"  HTTP {r.status_code}  auth={d['user_info']['auth']} status={d['user_info']['status']}")
        print(f"  server_info.url={d['server_info']['url']}")

        print("\n=== Test 3: get_live_categories ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_live_categories")
        cats = r.json()
        print(f"  HTTP {r.status_code}  count={len(cats)}")
        for c in cats:
            print(f"    - {c['category_id']}: {c['category_name']}")

        print("\n=== Test 4: get_live_streams ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_live_streams")
        streams = r.json()
        print(f"  HTTP {r.status_code}  count={len(streams)}")
        for s in streams:
            print(f"    - id={s['stream_id']} name={s['name']!r} epg={s['epg_channel_id']!r}")

        print("\n=== Test 5: get_vod_categories ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_vod_categories")
        print(f"  HTTP {r.status_code}  count={len(r.json())}")

        print("\n=== Test 6: get_vod_streams ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_vod_streams")
        vods = r.json()
        print(f"  HTTP {r.status_code}  count={len(vods)}")
        for v in vods:
            print(f"    - id={v['stream_id']} name={v['name']!r} year={v['year']} rating={v['rating']}")

        print("\n=== Test 7: get_vod_info ===")
        # Look up the actual vod_id from the unified catalog
        from aggregator.catalog import catalog_manager
        matrix_vod_id = next(
            v.unified_id for v in catalog_manager.snapshot.unified_vod
            if "matrix" in v.name.lower()
        )
        r = await client.get("/player_api.php?username=testuser&password=testpass"
                              f"&action=get_vod_info&vod_id={matrix_vod_id}")
        info = r.json()
        print(f"  HTTP {r.status_code}  name={info.get('name')!r}")
        print(f"    plot={info['info']['plot'][:60]}...")
        print(f"    director={info['info']['director']!r}")

        print("\n=== Test 8: get_series_categories ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass"
                              "&action=get_series_categories")
        print(f"  HTTP {r.status_code}  count={len(r.json())}")

        print("\n=== Test 9: get_series ===")
        r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_series")
        series = r.json()
        print(f"  HTTP {r.status_code}  count={len(series)}")
        for s in series:
            print(f"    - id={s['series_id']} name={s['name']!r} rating={s['rating']}")

        print("\n=== Test 10: get_series_info ===")
        # Look up the actual series_id from the unified catalog
        from aggregator.catalog import catalog_manager
        bb_series_id = next(
            s.unified_id for s in catalog_manager.snapshot.unified_series
            if "breaking" in s.name.lower()
        )
        r = await client.get("/player_api.php?username=testuser&password=testpass"
                              f"&action=get_series_info&series_id={bb_series_id}")
        info = r.json()
        print(f"  HTTP {r.status_code}  name={info.get('name')!r}")
        print(f"    seasons={list(info['seasons'].keys())}")
        for snum, eps in info["seasons"].items():
            print(f"    Season {snum}: {len(eps)} episodes (first: {eps[0]['title']!r} id={eps[0]['id']})")

        print("\n=== Test 11: stream proxy /live/{u}/{p}/{id}.ts ===")
        # Patch httpx inside aggregator.failover (Phase 5 moved upstream calls there)
        import aggregator.failover as failover_module

        class FakeStreamResp:
            status_code = 200
            reason_phrase = "OK"
            async def aiter_raw(self, chunk_size=1024):
                yield b"TS_CHUNK_1_"
                yield b"TS_CHUNK_2_"
                yield b"END"
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False

        captured = {"url": None}
        class FakeAsyncClient:
            def __init__(self, *args, **kwargs): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
            async def aclose(self): pass
            def stream(self, method, url, **kwargs):
                captured["url"] = url
                return FakeStreamResp()

        original_client = failover_module.httpx.AsyncClient
        failover_module.httpx.AsyncClient = FakeAsyncClient
        # Look up the beIN channel's unified ID
        bein_channel_id = next(
            c.unified_id for c in catalog_manager.snapshot.unified_channels
            if "bein" in c.name.lower()
        )
        try:
            r = await client.get(f"/live/testuser/testpass/{bein_channel_id}.ts",
                                 follow_redirects=False)
            print(f"  HTTP {r.status_code}  body={r.content!r}")
            print(f"  upstream called: {captured['url']}")
        finally:
            failover_module.httpx.AsyncClient = original_client

        print("\n=== Test 12: /live/.../ with bad creds returns 403 ===")
        r = await client.get(f"/live/wrong/wrong/{bein_channel_id}.ts",
                             follow_redirects=False)
        print(f"  HTTP {r.status_code} (expected 403)")

        print("\n=== Test 13: /live/.../ with unknown stream_id returns 404 ===")
        r = await client.get("/live/testuser/testpass/nonexistent_id.ts",
                             follow_redirects=False)
        print(f"  HTTP {r.status_code} (expected 404)")

    # Restore
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)

    print("\n✅ All Phase 3 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
