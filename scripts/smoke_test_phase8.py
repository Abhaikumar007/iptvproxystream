"""Phase 8 smoke test: EPG aggregation end-to-end.

Verifies that:
  1. EPG is fetched from multiple XMLTV sources
  2. Programmes are merged by tvg-id across sources
  3. /epg.xml serves valid XMLTV
  4. /xmltv alias works
  5. /admin/epg shows status
  6. /admin/epg/refresh forces a refresh
  7. Stalker get_short_epg returns real EPG data (not empty)
  8. EPG mapping works via tvg-id from the unified catalog
"""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider

# Sample XMLTV with EPG for beinsports1 (matches FakeProvider's beIN channel)
EPG_SOURCE_1 = b"""<?xml version="1.0" encoding="UTF-8"?>
<tv>
  <channel id="beinsports1">
    <display-name>beIN Sports 1</display-name>
    <icon src="http://logo/bein1.png"/>
  </channel>
  <channel id="bbcnews">
    <display-name>BBC News</display-name>
  </channel>
  <programme start="20210101000000 +0000" stop="20210101003000 +0000" channel="beinsports1">
    <title>Live Football</title>
    <desc>PSG vs Marseille</desc>
    <category>Sports</category>
  </programme>
  <programme start="20210101003000 +0000" stop="20210101010000 +0000" channel="beinsports1">
    <title>Sports News</title>
    <desc>Daily sports roundup</desc>
    <category>Sports</category>
  </programme>
  <programme start="20210101000000 +0000" stop="20210101001500 +0000" channel="bbcnews">
    <title>BBC News at Midnight</title>
    <desc>Latest news</desc>
    <category>News</category>
  </programme>
</tv>
"""

# Second source adds more programmes for beinsports1 (merge by tvg-id)
EPG_SOURCE_2 = b"""<?xml version="1.0" encoding="UTF-8"?>
<tv>
  <channel id="beinsports1">
    <display-name>beIN Sports 1 HD</display-name>
  </channel>
  <programme start="20210101100000 +0000" stop="20210101113000 +0000" channel="beinsports1">
    <title>Tennis: ATP Final</title>
    <desc>Live ATP tennis</desc>
    <category>Sports</category>
  </programme>
</tv>
"""


async def main():
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"
    settings.admin_username = "admin"
    settings.admin_password_plain = "adminpass"
    import admin.auth
    admin.auth._cached_hash = None
    # Configure EPG sources
    settings.epg_source_urls = [
        "http://epg-source-1.example.com/epg.xml",
        "http://epg-source-2.example.com/epg.xml",
    ]

    # Reset state
    from aggregator.epg import epg_manager
    epg_manager._snapshot = type(epg_manager._snapshot)()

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

    # Patch httpx inside epg module to return our sample XMLTV
    import aggregator.epg as epg_module
    original_async_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            if "epg-source-1" in url:
                return __import__("httpx").Response(200, content=EPG_SOURCE_1)
            elif "epg-source-2" in url:
                return __import__("httpx").Response(200, content=EPG_SOURCE_2)
            return __import__("httpx").Response(404, text="Not Found")

    epg_module.httpx.AsyncClient = FakeAsyncClient

    # Force refresh
    snap = await epg_manager.refresh_now()
    print("=== EPG loaded ===")
    print(f"  Sources fetched: {len(snap.sources_fetched)}")
    print(f"  Sources failed:  {len(snap.sources_failed)}")
    print(f"  Total channels:  {snap.total_channels()}")
    print(f"  Total programmes: {snap.total_programmes()}")
    assert snap.total_channels() == 2  # beinsports1 + bbcnews
    # beinsports1: 2 from source 1 + 1 from source 2 = 3
    # bbcnews: 1 from source 1
    # Total = 4
    assert snap.total_programmes() == 4, f"expected 4, got {snap.total_programmes()}"

    bein_progs = snap.get_programmes_for_channel("beinsports1")
    print(f"  beinsports1 programmes: {len(bein_progs)}")
    for p in bein_progs:
        print(f"    - {p.start.strftime('%H:%M')}-{p.end.strftime('%H:%M')} {p.title!r}")
    assert len(bein_progs) == 3  # merged across both sources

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
        print("\n=== Test 1: GET /epg.xml ===")
        r = await client.get("/epg.xml")
        print(f"  HTTP {r.status_code}  content-type={r.headers.get('content-type')}")
        print(f"  Body length: {len(r.content)} bytes")
        assert r.status_code == 200
        assert "xml" in r.headers.get("content-type", "").lower()
        # Verify it's valid XML
        from lxml import etree
        root = etree.fromstring(r.content)
        assert root.tag == "tv"
        channels = root.findall("channel")
        programmes = root.findall("programme")
        print(f"  XMLTV channels: {len(channels)}")
        print(f"  XMLTV programmes: {len(programmes)}")
        assert len(channels) == 2
        assert len(programmes) == 4
        print("  ✓ /epg.xml serves valid merged XMLTV")

        print("\n=== Test 2: GET /xmltv alias ===")
        r2 = await client.get("/xmltv")
        assert r2.content == r.content
        print("  ✓ /xmltv returns identical content")

        print("\n=== Test 3: GET /admin/epg status ===")
        r = await client.get("/admin/epg")
        data = r.json()
        print(f"  HTTP {r.status_code}")
        print(f"  ready: {data['ready']}")
        print(f"  fetched_at: {data['fetched_at']}")
        print(f"  total_channels: {data['total_channels']}")
        print(f"  total_programmes: {data['total_programmes']}")
        print(f"  sources configured: {data['sources']['configured']}")
        print(f"  sources fetched: {data['sources']['fetched']}")
        print(f"  sources failed: {data['sources']['failed']}")
        assert data["ready"] is True
        assert data["total_channels"] == 2
        assert data["total_programmes"] == 4
        assert len(data["sources"]["fetched"]) == 2
        print("  ✓ Admin EPG status correct")

        print("\n=== Test 4: POST /admin/epg/refresh ===")
        r = await client.post("/admin/epg/refresh")
        data = r.json()
        print(f"  HTTP {r.status_code}")
        print(f"  status: {data['status']}")
        print(f"  channels: {data['channels']}")
        print(f"  programmes: {data['programmes']}")
        print(f"  sources_ok: {data['sources_ok']}")
        assert data["status"] == "refreshed"
        assert data["channels"] == 2
        assert data["programmes"] == 4
        print("  ✓ Force refresh works")

        print("\n=== Test 5: Stalker get_short_epg returns real EPG ===")
        # First get the beIN channel's unified ID from Stalker
        r = await client.get(
            "/stalker_portal/server/load.php?type=itv&action=get_ordered_list&p=0"
        )
        channels = r.json()["js"]["data"]
        bein_ch = next(c for c in channels if "beIN" in c["name"])
        bein_id = bein_ch["id"]
        print(f"  beIN channel unified_id: {bein_id}")

        # Now fetch EPG for this channel via Stalker
        r = await client.get(
            f"/stalker_portal/server/load.php?type=itv&action=get_short_epg"
            f"&ch_id={bein_id}&size=10"
        )
        data = r.json()["js"]
        print(f"  HTTP {r.status_code}")
        print(f"  EPG entries: {len(data['data'])}")
        for prog in data["data"]:
            print(f"    - {prog['name']!r}  start={prog['start_timestamp']}  "
                  f"duration={prog['duration']}s  category={prog['category']!r}")
        assert len(data["data"]) == 3  # beinsports1 has 3 programmes
        titles = [p["name"] for p in data["data"]]
        assert "Live Football" in titles
        assert "Sports News" in titles
        assert "Tennis: ATP Final" in titles  # from source 2
        print("  ✓ Stalker get_short_epg returns real merged EPG data")

        print("\n=== Test 6: Stalker EPG for channel with no EPG ===")
        # BBC News has EPG, but let's test a channel with no EPG data
        # by using an invalid ch_id
        r = await client.get(
            "/stalker_portal/server/load.php?type=itv&action=get_short_epg"
            "&ch_id=nonexistent_id&size=10"
        )
        data = r.json()["js"]
        print(f"  HTTP {r.status_code}  data_count={len(data['data'])}")
        assert data["data"] == []
        print("  ✓ Returns empty for unknown channel")

        print("\n=== Test 7: EPG mapping via tvg-id ===")
        # Verify that the EPG is mapped to the unified channel via tvg-id
        # The FakeProvider's beIN channel has epg_channel_id="beinsports1"
        # which matches the channel id in our XMLTV
        from aggregator.catalog import catalog_manager
        bein_channel = next(
            c for c in catalog_manager.snapshot.unified_channels
            if "bein" in c.name.lower()
        )
        print(f"  beIN channel epg_channel_id (tvg-id): {bein_channel.epg_channel_id}")
        assert bein_channel.epg_channel_id == "beinsports1"
        # EPG programmes are keyed by tvg-id
        progs = epg_manager.get_programmes("beinsports1")
        assert len(progs) == 3
        print(f"  Programmes found via tvg-id: {len(progs)}")
        print("  ✓ EPG mapped to unified channels via tvg-id")

    # Restore
    epg_module.httpx.AsyncClient = original_async_client
    settings.epg_source_urls = []
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    epg_manager._snapshot = type(epg_manager._snapshot)()
    importlib.reload(main_module)

    print("\n✅ All Phase 8 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
