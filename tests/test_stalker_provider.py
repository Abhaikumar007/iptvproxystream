"""Tests for the Stalker Portal provider backend.

Uses httpx.MockTransport to feed canned Stalker JSON responses.
"""
from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest
import pytest_asyncio

from providers.config import StalkerProviderConfig
from providers.models import LiveStream, VodStream
from providers.stalker import StalkerProvider, _extract_url_from_cmd


# =============================================================================
# Helper tests
# =============================================================================
class TestExtractUrl:
    def test_http_url(self):
        assert _extract_url_from_cmd("ffrt 1 http://stream.example.com/1.ts") == \
            "http://stream.example.com/1.ts"

    def test_https_url(self):
        assert _extract_url_from_cmd("ffmpeg https://stream.example.com/1.ts") == \
            "https://stream.example.com/1.ts"

    def test_rtsp_url(self):
        assert _extract_url_from_cmd("ffrt rtsp://stream.example.com/1") == \
            "rtsp://stream.example.com/1"

    def test_empty_cmd(self):
        assert _extract_url_from_cmd("") == ""

    def test_no_url(self):
        assert _extract_url_from_cmd("ffrt 1 something") == ""


# =============================================================================
# Canned Stalker responses
# =============================================================================
HANDSHAKE_OK = {"js": {"token": "abc123token"}}
PROFILE_OK = {
    "js": {
        "mac": "00:1A:79:00:00:00",
        "login": "test",
        "status": 1,
        "end_date": "2030-01-01 00:00:00",
    }
}
GENRES_OK = {
    "js": {
        "data": [
            {"id": 1, "title": "News"},
            {"id": 2, "title": "Sports"},
            {"id": 3, "title": "Entertainment"},
        ]
    }
}
CHANNELS_PAGE_1 = {
    "js": {
        "data": [
            {
                "id": 101,
                "name": "beIN Sports 1 HD",
                "logo": "http://logo/bein.png",
                "cmd": "ffrt 1 http://stream.example.com/bein1.ts",
                "tv_genre_id": "2",
                "xmltv_id": "beinsports1",
                "archive": 0,
            },
            {
                "id": 102,
                "name": "BBC News HD",
                "logo": "http://logo/bbc.png",
                "cmd": "ffrt 1 http://stream.example.com/bbc1.ts",
                "tv_genre_id": "1",
                "xmltv_id": "bbcnews",
                "archive": 0,
            },
        ],
        "total_items": 2,
        "max_page_items": 50,
        "cur_page": 0,
    }
}
VOD_CATEGORIES_OK = {
    "js": {
        "data": [
            {"id": 10, "title": "Action Movies"},
            {"id": 11, "title": "Comedy"},
        ]
    }
}
VOD_LIST_OK = {
    "js": {
        "data": [
            {
                "id": 501,
                "name": "The Matrix",
                "screenshot": "http://poster/matrix.jpg",
                "cmd": "ffrt 1 http://stream.example.com/matrix.mp4",
                "category_id": "10",
            }
        ],
        "total_items": 1,
    }
}
VOD_INFO_OK = {
    "js": {
        "name": "The Matrix",
        "screenshot": "http://poster/matrix.jpg",
        "cmd": "ffrt 1 http://stream.example.com/matrix.mp4",
        "info": {
            "description": "A computer hacker learns about reality.",
            "genre": "Sci-Fi",
            "rating_imdb": "8.7",
            "director": "Wachowskis",
        }
    }
}


def _make_handler(handlers: dict[str, Callable]) -> Callable:
    """Build a MockTransport handler that routes by action query param."""
    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        action = params.get("action", "")
        type_ = params.get("type", "")
        key = f"{type_}:{action}"
        if key in handlers:
            result = handlers[key]
            if callable(result):
                return result(request)
            return httpx.Response(200, json=result)
        # Default: empty success
        return httpx.Response(200, json={"js": {}})
    return handler


def _make_provider(handlers: dict) -> StalkerProvider:
    cfg = StalkerProviderConfig(
        id="test-stalker",
        name="Test Stalker",
        type="stalker",
        portal_url="http://portal.example.com/stalker_portal",
        mac="00:1A:79:00:00:00",
        priority=40,
    )
    p = StalkerProvider(cfg)
    client = p._get_client()
    client._transport = httpx.MockTransport(_make_handler(handlers))
    return p


@pytest_asyncio.fixture
async def provider():
    p = _make_provider({
        "stb:handshake": HANDSHAKE_OK,
        "stb:get_profile": PROFILE_OK,
        "itv:get_genres": GENRES_OK,
        "itv:get_ordered_list": CHANNELS_PAGE_1,
        "vodb:get_categories": VOD_CATEGORIES_OK,
        "vodb:get_ordered_list": VOD_LIST_OK,
        "vodb:get_vod_info": VOD_INFO_OK,
    })
    yield p
    await p.close()


# =============================================================================
# Auth
# =============================================================================
async def test_authenticate_gets_token(provider: StalkerProvider):
    await provider.authenticate()
    assert provider._authed is True
    assert provider._token == "abc123token"


async def test_test_connection_success(provider: StalkerProvider):
    status = await provider.test_connection()
    assert status.online is True
    assert status.auth_ok is True
    assert status.auth_info["mac"] == "00:1A:79:00:00:00"


async def test_handshake_failure_no_token():
    p = _make_provider({
        "stb:handshake": {"js": {}},  # no token
        "stb:get_profile": PROFILE_OK,
    })
    try:
        from providers.base import ProviderAuthError
        with pytest.raises(ProviderAuthError):
            await p.authenticate()
    finally:
        await p.close()


async def test_403_response_raises_auth_error():
    p = _make_provider({})
    client = p._get_client()
    client._transport = httpx.MockTransport(
        lambda req: httpx.Response(403, text="Forbidden")
    )
    try:
        from providers.base import ProviderAuthError
        with pytest.raises(ProviderAuthError):
            await p.authenticate()
    finally:
        await p.close()


# =============================================================================
# Live
# =============================================================================
async def test_list_live_categories(provider: StalkerProvider):
    cats = await provider.list_live_categories()
    assert len(cats) == 3
    assert cats[0].category_name == "News"
    assert cats[1].category_name == "Sports"
    assert cats[2].category_name == "Entertainment"


async def test_list_live_streams(provider: StalkerProvider):
    streams = await provider.list_live_streams()
    assert len(streams) == 2
    for s in streams:
        assert isinstance(s, LiveStream)
    bein = next(s for s in streams if "beIN" in s.name)
    assert bein.stream_id == "101"
    assert bein.name == "beIN Sports 1 HD"
    assert bein.logo == "http://logo/bein.png"
    assert bein.category_id == "2"
    assert bein.epg_channel_id == "beinsports1"
    assert bein.direct_url == "http://stream.example.com/bein1.ts"
    assert bein.provider_id == "test-stalker"


async def test_list_live_streams_by_category(provider: StalkerProvider):
    streams = await provider.list_live_streams(category_id="2")
    # The handler returns the same channel list regardless of category —
    # we just verify the call works
    assert len(streams) == 2


# =============================================================================
# VOD
# =============================================================================
async def test_list_vod_categories(provider: StalkerProvider):
    cats = await provider.list_vod_categories()
    assert len(cats) == 2
    assert cats[0].category_name == "Action Movies"


async def test_list_vod_streams(provider: StalkerProvider):
    vods = await provider.list_vod_streams()
    assert len(vods) == 1
    v = vods[0]
    assert isinstance(v, VodStream)
    assert v.vod_id == "501"
    assert v.name == "The Matrix"
    assert v.direct_url == "http://stream.example.com/matrix.mp4"
    assert v.poster == "http://poster/matrix.jpg"


async def test_get_vod_info(provider: StalkerProvider):
    info = await provider.get_vod_info("501")
    assert info is not None
    assert info.name == "The Matrix"
    assert info.plot.startswith("A computer hacker")
    assert info.rating == 8.7
    assert info.direct_url == "http://stream.example.com/matrix.mp4"


async def test_get_vod_info_not_found(provider: StalkerProvider):
    # Override to return empty
    p = _make_provider({
        "stb:handshake": HANDSHAKE_OK,
        "stb:get_profile": PROFILE_OK,
        "vodb:get_vod_info": {"js": {}},
    })
    try:
        info = await p.get_vod_info("99999")
        assert info is None
    finally:
        await p.close()


# =============================================================================
# URL resolution
# =============================================================================
async def test_resolve_live_stream_url_falls_back_to_stored(provider: StalkerProvider):
    # create_link handler not registered → falls back to stored direct_url
    url = await provider.resolve_live_stream_url("101")
    assert url == "http://stream.example.com/bein1.ts"


async def test_resolve_vod_stream_url(provider: StalkerProvider):
    url = await provider.resolve_vod_stream_url("501")
    assert url == "http://stream.example.com/matrix.mp4"


# =============================================================================
# Series (Stalker provider returns empty for series)
# =============================================================================
async def test_list_series_empty(provider: StalkerProvider):
    assert await provider.list_series() == []
    assert await provider.list_series_categories() == []


# =============================================================================
# MAC validation in config
# =============================================================================
def test_invalid_mac_raises():
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        StalkerProviderConfig(
            id="bad", name="Bad", type="stalker",
            portal_url="http://portal.example.com",
            mac="not-a-mac-address",
        )


def test_valid_mac_uppercase_normalized():
    cfg = StalkerProviderConfig(
        id="ok", name="OK", type="stalker",
        portal_url="http://portal.example.com",
        mac="00:1a:79:00:00:00",
    )
    assert cfg.mac == "00:1A:79:00:00:00"


# =============================================================================
# Portal URL trailing slash stripped
# =============================================================================
def test_portal_url_trailing_slash_stripped():
    cfg = StalkerProviderConfig(
        id="ok", name="OK", type="stalker",
        portal_url="http://portal.example.com/stalker_portal/",
        mac="00:1A:79:00:00:00",
    )
    assert cfg.portal_url == "http://portal.example.com/stalker_portal"
