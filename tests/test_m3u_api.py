"""Tests for the M3U playlist output route (/get.php, /playlist.m3u).

Uses the existing FakeProvider from test_xtream_api.py + ASGI transport.
"""
from __future__ import annotations

import sys

import httpx
import pytest_asyncio

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider


@pytest_asyncio.fixture
async def client():
    """httpx client bound to the app, with FakeProvider catalog."""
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
# /get.php + /playlist.m3u
# =============================================================================
async def test_m3u_playlist_bad_credentials_403(client):
    r = await client.get("/get.php?username=wrong&password=wrong")
    assert r.status_code == 403


async def test_m3u_playlist_serves_content_type(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    assert r.status_code == 200
    assert "mpegurl" in r.headers.get("content-type", "").lower()


async def test_m3u_playlist_starts_with_extm3u(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    assert text.startswith("#EXTM3U\n")


async def test_m3u_playlist_contains_all_channels(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # The FakeProvider has 2 live channels: beIN Sports 1 HD + BBC News
    assert "beIN Sports 1 HD" in text
    assert "BBC News" in text


async def test_m3u_playlist_contains_vod(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # The Matrix VOD
    assert "The Matrix" in text


async def test_m3u_playlist_has_extinf_with_attributes(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # Find an EXTINF line and verify it has the expected attributes
    lines = text.splitlines()
    extinf_lines = [line for line in lines if line.startswith("#EXTINF")]
    assert len(extinf_lines) >= 2  # at least 2 channels + 1 vod = 3

    # First EXTINF (beIN) should have tvg-id, tvg-name, tvg-logo, group-title
    bein_extinf = next(line for line in extinf_lines if "beIN" in line)
    assert 'tvg-id="beinsports1"' in bein_extinf
    assert 'tvg-name="' in bein_extinf
    assert 'tvg-logo="' in bein_extinf
    assert 'group-title="' in bein_extinf


async def test_m3u_playlist_stream_urls_point_back_at_proxy(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # Verify there's a /live/testuser/testpass/... URL
    assert "/live/testuser/testpass/" in text
    # And a /movie/testuser/testpass/ URL for VOD
    assert "/movie/testuser/testpass/" in text


async def test_m3u_playlist_extension_for_vod(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # The Matrix VOD uses .mp4 extension
    assert ".mp4" in text


async def test_m3u_playlist_extension_for_live(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # Live channels use .ts extension
    assert ".ts" in text


async def test_playlist_m3u_alias_works(client):
    """Same content served at /playlist.m3u"""
    r1 = await client.get("/get.php?username=testuser&password=testpass")
    r2 = await client.get("/playlist.m3u?username=testuser&password=testpass")
    assert r1.text == r2.text


async def test_playlist_has_content_disposition_header(client):
    r = await client.get("/get.php?username=testuser&password=testpass")
    assert "content-disposition" in {k.lower() for k in r.headers}
    assert "proxystream.m3u" in r.headers.get("content-disposition", "")


async def test_playlist_groups_channels_by_category(client):
    """group-title should reflect the channel's unified category name."""
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    # FakeProvider has Sports + News categories
    # beIN Sports 1 HD is in Sports
    bein_extinf = next(
        line for line in text.splitlines()
        if line.startswith("#EXTINF") and "beIN" in line
    )
    assert 'group-title="Sports"' in bein_extinf

    bbc_extinf = next(
        line for line in text.splitlines()
        if line.startswith("#EXTINF") and "BBC" in line
    )
    assert 'group-title="News"' in bbc_extinf


async def test_playlist_vod_has_movie_type(client):
    """VOD entries should have type="movie" attribute."""
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    matrix_extinf = next(
        line for line in text.splitlines()
        if line.startswith("#EXTINF") and "Matrix" in line
    )
    assert 'type="movie"' in matrix_extinf


async def test_playlist_live_has_live_type(client):
    """Live entries should have type="live" attribute."""
    r = await client.get("/get.php?username=testuser&password=testpass")
    text = r.text
    bein_extinf = next(
        line for line in text.splitlines()
        if line.startswith("#EXTINF") and "beIN" in line
    )
    assert 'type="live"' in bein_extinf
