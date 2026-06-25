"""Tests for the M3U provider backend.

Uses httpx.MockTransport to feed canned M3U text and verify parsing.
"""
from __future__ import annotations

import httpx
import pytest
import pytest_asyncio

from providers.config import M3UProviderConfig
from providers.m3u import M3UProvider, _parse_m3u_text
from providers.models import LiveStream, VodStream


# =============================================================================
# M3U parsing tests (pure function, no HTTP)
# =============================================================================
class TestParseM3U:
    def test_empty_input(self):
        assert _parse_m3u_text("") == []

    def test_minimal_playlist(self):
        text = """#EXTM3U
#EXTINF:-1,Channel 1
http://stream.example.com/1.ts
#EXTINF:-1,Channel 2
http://stream.example.com/2.ts
"""
        entries = _parse_m3u_text(text)
        assert len(entries) == 2
        assert entries[0].name == "Channel 1"
        assert entries[0].url == "http://stream.example.com/1.ts"
        assert entries[1].name == "Channel 2"

    def test_extinf_with_attributes(self):
        text = """#EXTM3U
#EXTINF:-1 tvg-id="bbc1" tvg-name="BBC One" tvg-logo="http://logo.png" group-title="News",BBC One HD
http://stream.example.com/bbc1.ts
"""
        entries = _parse_m3u_text(text)
        assert len(entries) == 1
        e = entries[0]
        assert e.tvg_id == "bbc1"
        assert e.tvg_name == "BBC One"
        assert e.tvg_logo == "http://logo.png"
        assert e.group == "News"
        assert e.name == "BBC One HD"
        assert e.url == "http://stream.example.com/bbc1.ts"

    def test_extgrp_directive(self):
        text = """#EXTINF:-1,Channel 1
#EXTGRP:Sports
http://stream.example.com/1.ts
"""
        entries = _parse_m3u_text(text)
        assert len(entries) == 1
        assert entries[0].group == "Sports"

    def test_url_without_extinf(self):
        """URLs without preceding EXTINF still get a minimal entry."""
        text = """#EXTM3U
http://stream.example.com/1.ts
"""
        entries = _parse_m3u_text(text)
        assert len(entries) == 1
        assert entries[0].url == "http://stream.example.com/1.ts"

    def test_kind_inference_live(self):
        text = """#EXTINF:-1,Channel
http://example.com/live/1.ts
"""
        entries = _parse_m3u_text(text)
        assert entries[0].kind == "live"

    def test_kind_inference_vod_movie_path(self):
        text = """#EXTINF:-1,Movie
http://example.com/movie/1.mp4
"""
        entries = _parse_m3u_text(text)
        assert entries[0].kind == "vod"

    def test_kind_inference_vod_extension(self):
        text = """#EXTINF:-1,Movie
http://example.com/path/file.mkv
"""
        entries = _parse_m3u_text(text)
        assert entries[0].kind == "vod"

    def test_kind_inference_via_type_attr(self):
        text = """#EXTINF:-1 type="movie",Movie Title
http://example.com/anything
"""
        entries = _parse_m3u_text(text)
        assert entries[0].kind == "vod"

    def test_stable_id_from_url(self):
        text = """#EXTINF:-1,Channel
http://example.com/1.ts
"""
        e1 = _parse_m3u_text(text)[0]
        e2 = _parse_m3u_text(text)[0]
        assert e1.id == e2.id

    def test_different_urls_different_ids(self):
        text = """#EXTINF:-1,Channel
http://example.com/1.ts
"""
        text2 = """#EXTINF:-1,Channel
http://example.com/2.ts
"""
        assert _parse_m3u_text(text)[0].id != _parse_m3u_text(text2)[0].id

    def test_unknown_directives_ignored(self):
        text = """#EXTM3U
#EXTVLCOPT:network-caching=1000
#EXTINF:-1,Channel
http://example.com/1.ts
"""
        entries = _parse_m3u_text(text)
        assert len(entries) == 1

    def test_blank_lines_ignored(self):
        text = """#EXTM3U

#EXTINF:-1,Channel

http://example.com/1.ts

"""
        entries = _parse_m3u_text(text)
        assert len(entries) == 1


# =============================================================================
# M3UProvider tests (with mocked HTTP)
# =============================================================================
SAMPLE_PLAYLIST = """#EXTM3U
#EXTINF:-1 tvg-id="bbc1" tvg-name="BBC One" tvg-logo="http://logo/bbc.png" group-title="News",BBC One HD
http://stream.example.com/bbc1.ts
#EXTINF:-1 tvg-id="bein1" tvg-name="beIN Sports 1" tvg-logo="http://logo/bein.png" group-title="Sports",beIN Sports 1 HD
http://stream.example.com/bein1.ts
#EXTINF:-1 type="movie" tvg-name="The Matrix" group-title="Movies",The Matrix (1999)
http://stream.example.com/movie/matrix.mp4
"""


def _make_handler(playlist_text: str = SAMPLE_PLAYLIST):
    """Make a MockTransport handler that serves the playlist."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=playlist_text)
    return handler


def _make_provider(playlist_text: str = SAMPLE_PLAYLIST) -> M3UProvider:
    cfg = M3UProviderConfig(
        id="test-m3u",
        name="Test M3U",
        type="m3u",
        url="http://test.example.com/playlist.m3u",
        priority=30,
    )
    p = M3UProvider(cfg)
    # Inject mock transport
    client = p._get_client()
    client._transport = httpx.MockTransport(_make_handler(playlist_text))
    return p


@pytest_asyncio.fixture
async def provider():
    p = _make_provider()
    yield p
    await p.close()


# =============================================================================
# Auth / test_connection
# =============================================================================
async def test_authenticate_fetches_playlist(provider: M3UProvider):
    await provider.authenticate()
    assert provider._authed is True


async def test_test_connection_success(provider: M3UProvider):
    status = await provider.test_connection()
    assert status.online is True
    assert status.auth_ok is True
    assert status.streams_count == 3  # 2 live + 1 vod


# =============================================================================
# Live
# =============================================================================
async def test_list_live_categories(provider: M3UProvider):
    cats = await provider.list_live_categories()
    # News + Sports (Movies is VOD)
    cat_names = {c.category_name for c in cats}
    assert "News" in cat_names
    assert "Sports" in cat_names
    assert "Movies" not in cat_names  # VOD category


async def test_list_live_streams(provider: M3UProvider):
    streams = await provider.list_live_streams()
    assert len(streams) == 2
    # Both should be LiveStream instances
    for s in streams:
        assert isinstance(s, LiveStream)
    # Check BBC One
    bbc = next(s for s in streams if "BBC" in s.name)
    assert bbc.name == "BBC One HD"
    assert bbc.epg_channel_id == "bbc1"
    assert bbc.logo == "http://logo/bbc.png"
    assert bbc.category_id == "News"
    assert bbc.direct_url == "http://stream.example.com/bbc1.ts"
    assert bbc.provider_id == "test-m3u"


async def test_list_live_streams_by_category(provider: M3UProvider):
    streams = await provider.list_live_streams(category_id="Sports")
    assert len(streams) == 1
    assert "beIN" in streams[0].name


async def test_resolve_live_stream_url(provider: M3UProvider):
    streams = await provider.list_live_streams()
    url = await provider.resolve_live_stream_url(streams[0].stream_id)
    assert url == streams[0].direct_url


# =============================================================================
# VOD
# =============================================================================
async def test_list_vod_categories(provider: M3UProvider):
    cats = await provider.list_vod_categories()
    assert len(cats) == 1
    assert cats[0].category_name == "Movies"


async def test_list_vod_streams(provider: M3UProvider):
    vods = await provider.list_vod_streams()
    assert len(vods) == 1
    v = vods[0]
    assert isinstance(v, VodStream)
    assert v.name == "The Matrix (1999)"
    assert v.category_id == "Movies"
    assert v.direct_url == "http://stream.example.com/movie/matrix.mp4"
    assert v.container_extension == "mp4"
    assert v.provider_id == "test-m3u"


async def test_get_vod_info(provider: M3UProvider):
    vods = await provider.list_vod_streams()
    info = await provider.get_vod_info(vods[0].vod_id)
    assert info is not None
    assert info.name == "The Matrix (1999)"
    assert info.direct_url == "http://stream.example.com/movie/matrix.mp4"


async def test_get_vod_info_not_found(provider: M3UProvider):
    info = await provider.get_vod_info("nonexistent")
    assert info is None


# =============================================================================
# Series (M3U doesn't support)
# =============================================================================
async def test_list_series_empty(provider: M3UProvider):
    assert await provider.list_series() == []
    assert await provider.list_series_categories() == []


# =============================================================================
# Error handling
# =============================================================================
async def test_404_response_raises_permanent_error():
    cfg = M3UProviderConfig(
        id="bad-m3u", name="Bad", type="m3u",
        url="http://example.com/missing.m3u",
    )
    p = M3UProvider(cfg)
    client = p._get_client()
    client._transport = httpx.MockTransport(
        lambda req: httpx.Response(404, text="Not Found")
    )
    try:
        from providers.base import ProviderError
        with pytest.raises(ProviderError) as exc_info:
            await p.authenticate()
        assert exc_info.value.permanent is True
    finally:
        await p.close()


async def test_5xx_response_raises_connection_error():
    cfg = M3UProviderConfig(
        id="bad-m3u", name="Bad", type="m3u",
        url="http://example.com/playlist.m3u",
    )
    p = M3UProvider(cfg)
    client = p._get_client()
    client._transport = httpx.MockTransport(
        lambda req: httpx.Response(503, text="Service Unavailable")
    )
    try:
        from providers.base import ProviderConnectionError
        with pytest.raises(ProviderConnectionError):
            await p.authenticate()
    finally:
        await p.close()


async def test_resolve_live_stream_url_not_found(provider: M3UProvider):
    from providers.base import ProviderError
    with pytest.raises(ProviderError):
        await provider.resolve_live_stream_url("nonexistent_id")
