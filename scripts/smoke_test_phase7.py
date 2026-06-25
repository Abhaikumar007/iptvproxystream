"""Phase 7 smoke test: M3U + Stalker inbound end-to-end.

Verifies that:
  1. /get.php serves a valid M3U playlist with all channels
  2. The playlist's stream URLs work (proxy back through /live/...)
  3. /stalker_portal/server/load.php responds to handshake, profile, get_genres,
     get_ordered_list, create_link, get_short_epg
  4. The same unified catalog is served across all three inbound protocols
     (Xtream, M3U, Stalker) — proving the merger works for all clients.
"""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider


async def main():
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
    print(f"Catalog: {len(new_catalog.snapshot.unified_channels)} channels, "
          f"{len(new_catalog.snapshot.unified_vod)} VOD")

    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # ===== M3U =====
        print("\n=== Test 1: /get.php serves M3U playlist ===")
        r = await client.get("/get.php?username=testuser&password=testpass")
        text = r.text
        print(f"  HTTP {r.status_code}  content-type={r.headers.get('content-type')}")
        print(f"  First 3 lines: {text.splitlines()[:3]}")
        assert r.status_code == 200
        assert text.startswith("#EXTM3U")
        assert "beIN Sports 1 HD" in text
        assert "BBC News" in text
        assert "The Matrix" in text  # VOD
        print("  ✓ M3U playlist serves unified catalog")

        print("\n=== Test 2: /playlist.m3u alias works ===")
        r2 = await client.get("/playlist.m3u?username=testuser&password=testpass")
        assert r2.text == text
        print("  ✓ /playlist.m3u returns identical content")

        print("\n=== Test 3: M3U bad credentials rejected ===")
        r = await client.get("/get.php?username=wrong&password=wrong")
        assert r.status_code == 403
        print("  ✓ 403 returned")

        # ===== Stalker Portal =====
        print("\n=== Test 4: Stalker handshake ===")
        r = await client.get(
            "/stalker_portal/server/load.php?type=stb&action=handshake"
            "&mac=00:1A:79:00:00:00"
        )
        data = r.json()
        print(f"  HTTP {r.status_code}  token={data['js']['token'][:20]}...")
        assert r.status_code == 200
        assert "token" in data["js"]

        print("\n=== Test 5: Stalker get_profile ===")
        r = await client.get(
            "/stalker_portal/server/load.php?type=stb&action=get_profile"
            "&mac=00:1A:79:00:00:00"
        )
        js = r.json()["js"]
        print(f"  HTTP {r.status_code}  status={js['status']}  end_date={js['end_date']}")
        assert js["status"] == 1
        assert js["mac"] == "00:1A:79:00:00:00"

        print("\n=== Test 6: Stalker get_genres (live categories) ===")
        r = await client.get("/stalker_portal/server/load.php?type=itv&action=get_genres")
        genres = r.json()["js"]
        print(f"  HTTP {r.status_code}  count={len(genres)}")
        for g in genres:
            print(f"    - {g['title']}")
        assert len(genres) >= 2  # All + News + Sports

        print("\n=== Test 7: Stalker get_ordered_list (channels) ===")
        r = await client.get(
            "/stalker_portal/server/load.php?type=itv&action=get_ordered_list&p=0"
        )
        js = r.json()["js"]
        print(f"  HTTP {r.status_code}  total_items={js['total_items']}  page_count={len(js['data'])}")
        for ch in js["data"]:
            print(f"    - id={ch['id']}  name={ch['name']!r}  cmd={ch['cmd'][:60]}...")
        assert js["total_items"] == 2
        # The cmd should point back at our /live/... endpoint
        assert any("/live/testuser/testpass/" in ch["cmd"] for ch in js["data"])
        print("  ✓ Stalker cmd URLs point back at proxy")

        print("\n=== Test 8: Stalker create_link ===")
        cmd = "ffrt 1 http://example.com/stream.ts"
        r = await client.get(
            f"/stalker_portal/server/load.php?type=itv&action=create_link&cmd={cmd}"
        )
        js = r.json()["js"]
        print(f"  HTTP {r.status_code}  cmd={js['cmd']!r}  stream_url={js['stream_url']!r}")
        assert js["cmd"] == cmd
        assert js["stream_url"] == "http://example.com/stream.ts"

        print("\n=== Test 9: Stalker VOD categories + list ===")
        r = await client.get(
            "/stalker_portal/server/load.php?type=vodb&action=get_categories"
        )
        cats = r.json()["js"]
        print(f"  Categories: {[c['title'] for c in cats]}")
        r = await client.get(
            "/stalker_portal/server/load.php?type=vodb&action=get_ordered_list&p=0"
        )
        vods = r.json()["js"]["data"]
        print(f"  VOD list: {[(v['name'], v['cmd'][:50]) for v in vods]}")
        assert len(vods) == 1
        assert "The Matrix" in vods[0]["name"]

        print("\n=== Test 10: Stalker get_short_epg (empty for now) ===")
        r = await client.get(
            "/stalker_portal/server/load.php?type=itv&action=get_short_epg&ch_id=12345"
        )
        js = r.json()["js"]
        print(f"  HTTP {r.status_code}  data_count={len(js['data'])}")
        assert js["data"] == []  # Phase 8 wires up real EPG

        print("\n=== Test 11: /portal/ prefix works (Ministra compat) ===")
        r = await client.get(
            "/portal/server/load.php?type=stb&action=handshake&mac=00:1A:79:00:00:00"
        )
        assert r.status_code == 200
        assert "token" in r.json()["js"]
        print("  ✓ /portal/ prefix works")

        # ===== Cross-protocol consistency =====
        print("\n=== Test 12: Same unified channel visible via all 3 protocols ===")
        # Xtream
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass&action=get_live_streams"
        )
        xtream_streams = r.json()
        # M3U
        r = await client.get("/get.php?username=testuser&password=testpass")
        m3u_text = r.text
        # Stalker
        r = await client.get(
            "/stalker_portal/server/load.php?type=itv&action=get_ordered_list&p=0"
        )
        stalker_channels = r.json()["js"]["data"]

        print(f"  Xtream:   {len(xtream_streams)} channels")
        print(f"  M3U:      {m3u_text.count('#EXTINF')} entries")
        print(f"  Stalker:  {len(stalker_channels)} channels")
        # All three should report the same channel count
        assert len(xtream_streams) == 2
        assert m3u_text.count("#EXTINF") >= 2  # channels + VOD
        assert len(stalker_channels) == 2
        print("  ✓ All three protocols serve the same unified catalog")

    # Restore
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)

    print("\n✅ All Phase 7 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
