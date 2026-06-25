"""Tests for the Stalker Portal inbound emulation route.

(/stalker_portal/server/load.php)
"""
from __future__ import annotations

import sys

import httpx
import pytest_asyncio

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider


@pytest_asyncio.fixture
async def client():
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

    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c

    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)


# =============================================================================
# Handshake
# =============================================================================
async def test_handshake_returns_token(client):
    r = await client.get("/stalker_portal/server/load.php?type=stb&action=handshake&mac=00:1A:79:00:00:00")
    assert r.status_code == 200
    data = r.json()
    assert "js" in data
    assert "token" in data["js"]
    assert isinstance(data["js"]["token"], str)
    assert len(data["js"]["token"]) > 0


# =============================================================================
# Profile
# =============================================================================
async def test_get_profile_returns_user_info(client):
    r = await client.get("/stalker_portal/server/load.php?type=stb&action=get_profile&mac=00:1A:79:00:00:00")
    assert r.status_code == 200
    data = r.json()
    js = data["js"]
    assert js["mac"] == "00:1A:79:00:00:00"
    assert js["status"] == 1
    assert "end_date" in js


# =============================================================================
# Genres (live categories)
# =============================================================================
async def test_get_genres_returns_categories(client):
    r = await client.get("/stalker_portal/server/load.php?type=itv&action=get_genres")
    assert r.status_code == 200
    data = r.json()["js"]
    # First entry is the "All Channels" pseudo-genre
    assert data[0]["title"] == "All Channels"
    # Real categories follow
    titles = [g["title"] for g in data]
    assert "News" in titles
    assert "Sports" in titles


# =============================================================================
# get_ordered_list (live channels)
# =============================================================================
async def test_get_ordered_list_returns_channels(client):
    r = await client.get("/stalker_portal/server/load.php?type=itv&action=get_ordered_list&p=0")
    assert r.status_code == 200
    js = r.json()["js"]
    assert "data" in js
    assert "total_items" in js
    assert js["total_items"] == 2  # beIN + BBC
    assert len(js["data"]) == 2
    ch = js["data"][0]
    assert "id" in ch
    assert "name" in ch
    assert "cmd" in ch
    assert "logo" in ch


async def test_get_ordered_list_cmd_contains_proxy_url(client):
    r = await client.get("/stalker_portal/server/load.php?type=itv&action=get_ordered_list&p=0")
    js = r.json()["js"]
    # The cmd should point back at our /live/... endpoint
    assert any("/live/testuser/testpass/" in ch["cmd"] for ch in js["data"])


async def test_get_ordered_list_by_genre(client):
    """Filtering by genre should still work."""
    r = await client.get(
        "/stalker_portal/server/load.php?type=itv&action=get_ordered_list"
        "&p=0&genre=Sports"
    )
    assert r.status_code == 200


# =============================================================================
# create_link
# =============================================================================
async def test_create_link_echoes_cmd(client):
    cmd = "ffrt 1 http://example.com/stream.ts"
    r = await client.get(f"/stalker_portal/server/load.php?type=itv&action=create_link&cmd={cmd}")
    assert r.status_code == 200
    js = r.json()["js"]
    assert js["cmd"] == cmd
    assert js["stream_url"] == "http://example.com/stream.ts"


# =============================================================================
# VOD (vodb)
# =============================================================================
async def test_vodb_get_categories(client):
    r = await client.get("/stalker_portal/server/load.php?type=vodb&action=get_categories")
    assert r.status_code == 200
    js = r.json()["js"]
    assert len(js) >= 1
    assert any("Action" in c["title"] for c in js)


async def test_vodb_get_ordered_list(client):
    r = await client.get("/stalker_portal/server/load.php?type=vodb&action=get_ordered_list&p=0")
    assert r.status_code == 200
    js = r.json()["js"]
    assert "data" in js
    assert js["total_items"] >= 1


async def test_vodb_get_vod_info(client):
    # First get the VOD list to find a valid ID
    r = await client.get("/stalker_portal/server/load.php?type=vodb&action=get_ordered_list&p=0")
    vods = r.json()["js"]["data"]
    vod_id = vods[0]["id"]

    r = await client.get(
        f"/stalker_portal/server/load.php?type=vodb&action=get_vod_info&id={vod_id}"
    )
    assert r.status_code == 200
    js = r.json()["js"]
    assert "name" in js
    assert "info" in js
    assert "description" in js["info"]


# =============================================================================
# get_short_epg
# =============================================================================
async def test_get_short_epg_returns_empty(client):
    r = await client.get(
        "/stalker_portal/server/load.php?type=itv&action=get_short_epg&ch_id=12345&size=10"
    )
    assert r.status_code == 200
    js = r.json()["js"]
    assert "data" in js
    assert js["data"] == []  # Phase 8 will wire up real EPG


# =============================================================================
# Unknown action
# =============================================================================
async def test_unknown_action_returns_empty_js(client):
    r = await client.get(
        "/stalker_portal/server/load.php?type=itv&action=get_unknown_thing"
    )
    assert r.status_code == 200
    assert r.json() == {"js": {}}


# =============================================================================
# Portal URL alias (/portal/ works too)
# =============================================================================
async def test_portal_prefix_works(client):
    """Some Ministra installs use /portal/ instead of /stalker_portal/."""
    r = await client.get("/portal/server/load.php?type=stb&action=handshake&mac=00:1A:79:00:00:00")
    assert r.status_code == 200
    data = r.json()
    assert "token" in data["js"]


# =============================================================================
# Response envelope
# =============================================================================
async def test_responses_wrapped_in_js_envelope(client):
    """All Stalker responses should be wrapped in {js: ...}."""
    r = await client.get("/stalker_portal/server/load.php?type=itv&action=get_genres")
    data = r.json()
    assert "js" in data
    # The js field should be the actual payload (list or dict)
