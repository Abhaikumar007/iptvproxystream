"""Tests for XtreamProvider using httpx MockTransport.

Verifies:
  - authenticate() captures user_info + server_info
  - list_live_categories() / list_live_streams() / list_vod_* / list_series_* return canonical models
  - resolve_*_url() builds correct URLs
  - error handling: 401, 429, timeout, malformed JSON
  - cache hits on second call
  - only_categories / exclude_categories filters apply
"""
from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest
import pytest_asyncio

from providers.base import (
    ProviderAuthError,
    ProviderConnectionError,
    ProviderParseError,
    ProviderRateLimitError,
)
from providers.config import XtreamProviderConfig
from providers.models import LiveStream, VodStream
from providers.xtream import XtreamProvider

# --- Sample upstream responses -------------------------------------------
AUTH_OK = {
    "user_info": {
        "username": "testuser",
        "password": "testpass",
        "auth": 1,
        "status": "Active",
        "exp_date": "1735689600",
    },
    "server_info": {
        "url": "https://upstream.example.com",
        "port": "8080",
        "https_port": "8443",
        "server_protocol": "https",
    },
}

LIVE_CATEGORIES = [
    {"category_id": "1", "category_name": "News"},
    {"category_id": "2", "category_name": "Sports"},
    {"category_id": "3", "category_name": "Entertainment"},
]

LIVE_STREAMS = [
    {
        "num": 1,
        "name": "beIN Sports 1 HD",
        "stream_type": "live",
        "stream_id": 1001,
        "stream_icon": "https://upstream.example.com/logo/bein1.png",
        "epg_channel_id": "beinsports1hd",
        "category_id": "2",
        "tv_archive": 1,
        "tv_archive_duration": 24,
        "direct_source": 0,
    },
    {
        "num": 2,
        "name": "BBC News HD",
        "stream_type": "live",
        "stream_id": 1002,
        "stream_icon": "https://upstream.example.com/logo/bbc.png",
        "epg_channel_id": "bbcnews",
        "category_id": "1",
        "tv_archive": 0,
        "tv_archive_duration": 0,
        "direct_source": 0,
    },
]

VOD_CATEGORIES = [
    {"category_id": "10", "category_name": "Action Movies"},
    {"category_id": "11", "category_name": "Comedy"},
]

VOD_STREAMS = [
    {
        "num": 1,
        "name": "The Matrix",
        "stream_type": "movie",
        "stream_id": 5001,
        "stream_icon": "https://upstream.example.com/poster/matrix.jpg",
        "rating": "8.7",
        "rating_5based": 4.5,
        "category_id": "10",
        "container_extension": "mp4",
        "direct_source": 0,
    },
]

VOD_INFO = {
    "name": "The Matrix",
    "category_id": "10",
    "info": {
        "plot": "A computer hacker learns the true nature of reality.",
        "genre": "Action, Sci-Fi",
        "director": "The Wachowskis",
        "cast": "Keanu Reeves, Laurence Fishburne",
        "rating": "8.7",
        "duration": "136 min",
        "releasedate": "1999",
        "youtube_trailer": "vKQi3bBA1y8",
        "tmdb_id": "603",
    },
    "movie_image": "https://upstream.example.com/poster/matrix.jpg",
    "container_extension": "mp4",
    "direct_source": 0,
}

SERIES_CATEGORIES = [
    {"category_id": "20", "category_name": "Crime Drama"},
]

SERIES_LIST = [
    {
        "num": 1,
        "name": "Breaking Bad",
        "series_id": 7001,
        "cover": "https://upstream.example.com/cover/bb.jpg",
        "plot": "A chemistry teacher turns to crime.",
        "genre": "Crime, Drama",
        "category_id": "20",
        "rating": "9.5",
    },
]

SERIES_INFO = {
    "name": "Breaking Bad",
    "category_id": "20",
    "cover": "https://upstream.example.com/cover/bb.jpg",
    "info": {
        "plot": "A chemistry teacher turns to crime.",
        "genre": "Crime, Drama",
        "cast": "Bryan Cranston, Aaron Paul",
        "director": "Vince Gilligan",
        "rating": "9.5",
    },
    "seasons": [
        {
            "1": [
                {
                    "id": "8001",
                    "title": "Pilot",
                    "episode_num": 1,
                    "season": 1,
                    "container_extension": "mp4",
                    "direct_source": 0,
                    "info": {"plot": "Walter White is diagnosed with cancer."},
                },
                {
                    "id": "8002",
                    "title": "Cat's in the Bag...",
                    "episode_num": 2,
                    "season": 1,
                    "container_extension": "mp4",
                    "direct_source": 0,
                    "info": {},
                },
            ],
        },
        {
            "2": [
                {
                    "id": "8010",
                    "title": "Seven Thirty-Seven",
                    "episode_num": 1,
                    "season": 2,
                    "container_extension": "mp4",
                    "direct_source": 0,
                    "info": {},
                },
            ],
        },
    ],
    "cast": "Bryan Cranston, Aaron Paul",
}


# --- Mock transport -------------------------------------------------------
def make_mock_transport(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.MockTransport:
    return httpx.MockTransport(handler)


def default_handler(request: httpx.Request) -> httpx.Response:
    """Routes /player_api.php requests based on the `action` query param."""
    params = dict(request.url.params)
    action = params.get("action", "")

    # Always validate username/password first
    if params.get("username") != "testuser" or params.get("password") != "testpass":
        # Xtream returns 200 with auth=0 for bad creds
        return httpx.Response(200, json={"user_info": {"auth": 0}, "server_info": {}})

    if action == "":
        return httpx.Response(200, json=AUTH_OK)
    if action == "get_live_categories":
        return httpx.Response(200, json=LIVE_CATEGORIES)
    if action == "get_live_streams":
        return httpx.Response(200, json=LIVE_STREAMS)
    if action == "get_vod_categories":
        return httpx.Response(200, json=VOD_CATEGORIES)
    if action == "get_vod_streams":
        return httpx.Response(200, json=VOD_STREAMS)
    if action == "get_vod_info":
        return httpx.Response(200, json=VOD_INFO)
    if action == "get_series_categories":
        return httpx.Response(200, json=SERIES_CATEGORIES)
    if action == "get_series":
        return httpx.Response(200, json=SERIES_LIST)
    if action == "get_series_info":
        return httpx.Response(200, json=SERIES_INFO)
    return httpx.Response(200, json=[])


def make_provider(handler: Callable[[httpx.Request], httpx.Response] = default_handler,
                   only_categories: list[str] | None = None,
                   exclude_categories: list[str] | None = None) -> XtreamProvider:
    cfg = XtreamProviderConfig(
        id="test-xtream",
        name="Test Xtream",
        type="xtream",
        server="https://upstream.example.com:8080",
        username="testuser",
        password="testpass",
        priority=10,
        weight=1,
        only_categories=only_categories or [],
        exclude_categories=exclude_categories or [],
    )
    p = XtreamProvider(cfg)
    # Inject mock transport into the httpx client
    client = p._get_client()
    # Replace the underlying transport
    client._transport = httpx.MockTransport(handler)
    return p


# --- Tests ----------------------------------------------------------------
@pytest_asyncio.fixture
async def provider():
    p = make_provider()
    yield p
    await p.close()


async def test_authenticate_success(provider: XtreamProvider):
    await provider.authenticate()
    assert provider._auth_ok is True
    assert provider._user_info["username"] == "testuser"
    assert provider._user_info["status"] == "Active"
    assert provider._server_info["url"] == "https://upstream.example.com"


async def test_authenticate_bad_credentials():
    def handler(request):
        return httpx.Response(200, json={"user_info": {"auth": 0}, "server_info": {}})

    p = make_provider(handler)
    try:
        with pytest.raises(ProviderAuthError) as exc_info:
            await p.authenticate()
        assert exc_info.value.permanent is True
    finally:
        await p.close()


async def test_authenticate_401():
    def handler(request):
        return httpx.Response(401, text="Unauthorized")

    p = make_provider(handler)
    try:
        with pytest.raises(ProviderAuthError):
            await p.authenticate()
    finally:
        await p.close()


async def test_rate_limit_429():
    def handler(request):
        return httpx.Response(429, text="Connection limit exceeded")

    p = make_provider(handler)
    try:
        with pytest.raises(ProviderRateLimitError):
            await p.authenticate()
    finally:
        await p.close()


async def test_5xx_server_error():
    def handler(request):
        return httpx.Response(503, text="Service Unavailable")

    p = make_provider(handler)
    try:
        with pytest.raises(ProviderConnectionError):
            await p.authenticate()
    finally:
        await p.close()


async def test_timeout():
    def handler(request):
        raise httpx.TimeoutException("simulated")

    p = make_provider(handler)
    try:
        with pytest.raises(ProviderConnectionError):
            await p.authenticate()
    finally:
        await p.close()


async def test_malformed_json():
    def handler(request):
        return httpx.Response(200, text="<html>error page</html>")

    p = make_provider(handler)
    try:
        with pytest.raises(ProviderParseError):
            await p.authenticate()
    finally:
        await p.close()


async def test_list_live_categories(provider: XtreamProvider):
    cats = await provider.list_live_categories()
    assert len(cats) == 3
    assert cats[0].category_id == "1"
    assert cats[0].category_name == "News"
    assert cats[1].category_name == "Sports"


async def test_list_live_streams(provider: XtreamProvider):
    streams = await provider.list_live_streams()
    assert len(streams) == 2
    s = streams[0]
    assert isinstance(s, LiveStream)
    assert s.stream_id == "1001"
    assert s.name == "beIN Sports 1 HD"
    assert s.epg_channel_id == "beinsports1hd"
    assert s.category_id == "2"
    assert s.logo == "https://upstream.example.com/logo/bein1.png"
    assert s.has_archive is True
    assert s.archive_duration == 24
    assert s.provider_id == "test-xtream"
    assert s.direct_url == "https://upstream.example.com:8080/live/testuser/testpass/1001.ts"


async def test_list_live_streams_by_category(provider: XtreamProvider):
    streams = await provider.list_live_streams(category_id="2")
    assert len(streams) == 2  # mock returns same list regardless
    # Verify category_id was passed in the request URL


async def test_list_vod_categories(provider: XtreamProvider):
    cats = await provider.list_vod_categories()
    assert len(cats) == 2
    assert cats[0].category_name == "Action Movies"


async def test_list_vod_streams(provider: XtreamProvider):
    vods = await provider.list_vod_streams()
    assert len(vods) == 1
    v = vods[0]
    assert isinstance(v, VodStream)
    assert v.vod_id == "5001"
    assert v.name == "The Matrix"
    assert v.year is None  # not in list response, only in info
    assert v.rating == 8.7
    assert v.container_extension == "mp4"
    assert v.direct_url == "https://upstream.example.com:8080/movie/testuser/testpass/5001.mp4"


async def test_get_vod_info(provider: XtreamProvider):
    info = await provider.get_vod_info("5001")
    assert info is not None
    assert info.name == "The Matrix"
    assert info.plot.startswith("A computer hacker")
    assert info.director == "The Wachowskis"
    assert info.year == 1999
    assert info.rating == 8.7
    assert info.youtube_trailer == "vKQi3bBA1y8"
    assert info.tmdb_id == "603"
    assert info.direct_url == "https://upstream.example.com:8080/movie/testuser/testpass/5001.mp4"


async def test_get_vod_info_not_found(provider: XtreamProvider):
    # Override handler to return empty
    def handler(request):
        return httpx.Response(200, json={})

    provider._get_client()._transport = httpx.MockTransport(handler)
    info = await provider.get_vod_info("99999")
    assert info is None


async def test_list_series_categories(provider: XtreamProvider):
    cats = await provider.list_series_categories()
    assert len(cats) == 1
    assert cats[0].category_name == "Crime Drama"


async def test_list_series(provider: XtreamProvider):
    series = await provider.list_series()
    assert len(series) == 1
    s = series[0]
    assert s.series_id == "7001"
    assert s.name == "Breaking Bad"
    assert s.rating == 9.5
    assert s.provider_id == "test-xtream"


async def test_get_series_info(provider: XtreamProvider):
    info = await provider.get_series_info("7001")
    assert info is not None
    assert info.name == "Breaking Bad"
    assert len(info.seasons) == 2
    assert info.seasons[0].season_number == 1
    assert len(info.seasons[0].episodes) == 2
    assert info.seasons[0].episodes[0].episode_id == "8001"
    assert info.seasons[0].episodes[0].title == "Pilot"
    assert info.seasons[0].episodes[0].direct_url == \
        "https://upstream.example.com:8080/series/testuser/testpass/8001.mp4"
    assert info.seasons[1].season_number == 2
    assert len(info.seasons[1].episodes) == 1
    assert info.episode_count == 3


async def test_resolve_live_stream_url(provider: XtreamProvider):
    url = await provider.resolve_live_stream_url("1001", ext="m3u8")
    assert url == "https://upstream.example.com:8080/live/testuser/testpass/1001.m3u8"


async def test_resolve_vod_stream_url(provider: XtreamProvider):
    url = await provider.resolve_vod_stream_url("5001")
    assert url == "https://upstream.example.com:8080/movie/testuser/testpass/5001.mp4"


async def test_resolve_series_episode_url(provider: XtreamProvider):
    url = await provider.resolve_series_episode_url("8001")
    assert url == "https://upstream.example.com:8080/series/testuser/testpass/8001.mp4"


async def test_cache_hits_on_second_call(provider: XtreamProvider):
    """Second identical call should hit cache — mock handler counts requests."""
    call_count = {"n": 0}

    def handler(request):
        call_count["n"] += 1
        return default_handler(request)

    provider._get_client()._transport = httpx.MockTransport(handler)

    cats1 = await provider.list_live_categories()
    cats2 = await provider.list_live_categories()
    assert cats1 == cats2
    assert call_count["n"] == 1, f"expected 1 upstream call, got {call_count['n']}"


async def test_invalidate_cache(provider: XtreamProvider):
    await provider.list_live_categories()
    assert "live_categories" in provider._cache
    provider.invalidate_cache("live_categories")
    assert "live_categories" not in provider._cache


async def test_only_categories_filter():
    p = make_provider(only_categories=["2"])  # only Sports
    try:
        cats = await p.list_live_categories()
        assert len(cats) == 1
        assert cats[0].category_id == "2"
        assert cats[0].category_name == "Sports"
    finally:
        await p.close()


async def test_exclude_categories_filter():
    p = make_provider(exclude_categories=["1", "3"])  # exclude News, Entertainment
    try:
        cats = await p.list_live_categories()
        assert len(cats) == 1
        assert cats[0].category_id == "2"
    finally:
        await p.close()


async def test_test_connection_success(provider: XtreamProvider):
    status = await provider.test_connection()
    assert status.online is True
    assert status.auth_ok is True
    assert status.auth_info["username"] == "testuser"
    assert status.server_info["url"] == "https://upstream.example.com"


async def test_test_connection_failure():
    def handler(request):
        return httpx.Response(503, text="down")

    p = make_provider(handler)
    try:
        status = await p.test_connection()
        assert status.online is False
        assert status.auth_ok is False
        assert "upstream server error" in (status.last_error or "")
    finally:
        await p.close()


async def test_provider_id_and_display_name(provider: XtreamProvider):
    assert provider.provider_id == "test-xtream"
    assert provider.display_name == "Test Xtream"
    assert provider.priority == 10
    assert provider.weight == 1
    assert provider.provider_type == "xtream"
