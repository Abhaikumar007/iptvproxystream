"""Tests for the Xtream API emulation (inbound /player_api.php + stream routes).

Strategy:
  - Create a fake Provider subclass that returns canned catalog data
  - Inject it into a fresh ProviderRegistry
  - Use httpx ASGITransport to hit /player_api.php as a real client would
  - Verify JSON shape matches Xtream's expected format
"""
from __future__ import annotations

from typing import ClassVar

import httpx
import pytest
import pytest_asyncio

from aggregator.catalog import CatalogManager
from providers.base import Provider
from providers.models import (
    Episode,
    LiveCategory,
    LiveStream,
    ProviderStatus,
    Season,
    Series,
    SeriesCategory,
    SeriesInfo,
    VodCategory,
    VodInfo,
    VodStream,
)
from providers.registry import ProviderRegistry


# =============================================================================
# Fake provider for testing
# =============================================================================
class FakeProvider(Provider):
    """In-memory provider that returns canned data without network calls."""

    def __init__(self, provider_id: str = "fake", display_name: str = "Fake"):
        super().__init__(provider_id, display_name, priority=10, weight=1)
        self._authed = False

        self.live_cats = [
            LiveCategory(category_id="1", category_name="News"),
            LiveCategory(category_id="2", category_name="Sports"),
        ]
        self.live_streams = [
            LiveStream(
                stream_id="1001",
                name="beIN Sports 1 HD",
                category_id="2",
                epg_channel_id="beinsports1",
                logo="https://fake.local/logo.png",
                has_archive=True,
                archive_duration=24,
                direct_url="https://fake.local/live/1001.ts",
                provider_id=provider_id,
            ),
            LiveStream(
                stream_id="1002",
                name="BBC News",
                category_id="1",
                epg_channel_id="bbcnews",
                direct_url="https://fake.local/live/1002.ts",
                provider_id=provider_id,
            ),
        ]
        self.vod_cats = [
            VodCategory(category_id="10", category_name="Action"),
        ]
        self.vod_streams = [
            VodStream(
                vod_id="5001",
                name="The Matrix",
                category_id="10",
                year=1999,
                rating=8.7,
                poster="https://fake.local/matrix.jpg",
                container_extension="mp4",
                direct_url="https://fake.local/movie/5001.mp4",
                provider_id=provider_id,
            ),
        ]
        self.series_cats = [
            SeriesCategory(category_id="20", category_name="Drama"),
        ]
        self.series = [
            Series(
                series_id="7001",
                name="Breaking Bad",
                category_id="20",
                cover="https://fake.local/bb.jpg",
                rating=9.5,
                provider_id=provider_id,
            ),
        ]
        self.series_info = SeriesInfo(
            series_id="7001",
            name="Breaking Bad",
            cover="https://fake.local/bb.jpg",
            rating=9.5,
            provider_id=provider_id,
            seasons=[
                Season(season_number=1, episodes=[
                    Episode(
                        episode_id="8001",
                        title="Pilot",
                        episode_num=1,
                        season=1,
                        direct_url="https://fake.local/series/8001.mp4",
                    ),
                    Episode(
                        episode_id="8002",
                        title="Cat's in the Bag",
                        episode_num=2,
                        season=1,
                        direct_url="https://fake.local/series/8002.mp4",
                    ),
                ]),
            ],
            episode_count=2,
        )
        self.vod_info = VodInfo(
            vod_id="5001",
            name="The Matrix",
            year=1999,
            rating=8.7,
            plot="A computer hacker learns about reality.",
            genre="Action, Sci-Fi",
            director="The Wachowskis",
            cast="Keanu Reeves",
            poster="https://fake.local/matrix.jpg",
            container_extension="mp4",
            direct_url="https://fake.local/movie/5001.mp4",
            provider_id=provider_id,
        )

    @property
    def provider_type(self) -> str:
        return "xtream"

    async def authenticate(self) -> None:
        self._authed = True

    async def test_connection(self) -> ProviderStatus:
        return ProviderStatus(
            provider_id=self.provider_id,
            online=True,
            auth_ok=True,
            auth_info={"username": "fake"},
        )

    async def close(self) -> None:
        pass

    async def list_live_categories(self) -> list[LiveCategory]:
        return self.live_cats

    async def list_live_streams(self, category_id: str | None = None) -> list[LiveStream]:
        if category_id is None:
            return self.live_streams
        return [s for s in self.live_streams if s.category_id == category_id]

    async def list_vod_categories(self) -> list[VodCategory]:
        return self.vod_cats

    async def list_vod_streams(self, category_id: str | None = None) -> list[VodStream]:
        if category_id is None:
            return self.vod_streams
        return [v for v in self.vod_streams if v.category_id == category_id]

    async def get_vod_info(self, vod_id: str) -> VodInfo | None:
        if vod_id == "5001":
            return self.vod_info
        return None

    async def list_series_categories(self) -> list[SeriesCategory]:
        return self.series_cats

    async def list_series(self, category_id: str | None = None) -> list[Series]:
        if category_id is None:
            return self.series
        return [s for s in self.series if s.category_id == category_id]

    async def get_series_info(self, series_id: str) -> SeriesInfo | None:
        if series_id == "7001":
            return self.series_info
        return None

    async def resolve_live_stream_url(self, stream_id: str, ext: str = "ts") -> str:
        return f"https://fake.local/live/{stream_id}.{ext}"

    async def resolve_vod_stream_url(self, vod_id: str, ext: str | None = None) -> str:
        return f"https://fake.local/movie/{vod_id}.{ext or 'mp4'}"

    async def resolve_series_episode_url(self, episode_id: str, ext: str | None = None) -> str:
        return f"https://fake.local/series/{episode_id}.{ext or 'mp4'}"


# =============================================================================
# Test fixtures
# =============================================================================
@pytest_asyncio.fixture
async def client():
    """httpx client bound to the app via ASGI transport.

    Skips the app lifespan (which would try to load providers from YAML and
    connect to Redis) and instead directly patches the registry + catalog
    singletons with a fake provider + pre-populated snapshot.
    """
    # Patch settings: known proxy credentials for tests
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"

    # Replace provider_registry singleton with one containing the fake provider
    import providers.registry as pr_module
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    fake = FakeProvider()
    new_registry._providers["fake"] = fake
    pr_module.provider_registry = new_registry

    # Replace catalog_manager singleton with a pre-populated one
    import aggregator.catalog as cat_module
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    # Populate snapshot
    await new_catalog.refresh_now()
    assert len(new_catalog.snapshot.unified_channels) == 2, (
        f"expected 2 unified channels, got {len(new_catalog.snapshot.unified_channels)}"
    )

    # Re-import main so the app object picks up the patched singletons
    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        # Skip lifespan — app.state values normally set by lifespan are
        # not needed for these route-level tests.
        #
        # Expose unified IDs so tests can reference channels/VOD/series by their
        # actual stable hash IDs (rather than hardcoding, which would break if
        # the hashing scheme changes).
        from aggregator.catalog import catalog_manager
        snap = catalog_manager.snapshot
        ids = {
            "bein_channel_id": next(
                (c.unified_id for c in snap.unified_channels
                 if "beIN" in c.name or "bein" in c.name.lower()),
                None,
            ),
            "bbc_channel_id": next(
                (c.unified_id for c in snap.unified_channels
                 if "BBC" in c.name or "bbc" in c.name.lower()),
                None,
            ),
            "sports_cat_id": next(
                (c.unified_id for c in snap.unified_live_categories
                 if "sports" in c.name.lower()),
                None,
            ),
            "news_cat_id": next(
                (c.unified_id for c in snap.unified_live_categories
                 if "news" in c.name.lower()),
                None,
            ),
            "matrix_vod_id": next(
                (v.unified_id for v in snap.unified_vod
                 if "matrix" in v.name.lower()),
                None,
            ),
            "action_vod_cat_id": next(
                (c.unified_id for c in snap.unified_vod_categories
                 if "action" in c.name.lower()),
                None,
            ),
            "breaking_bad_series_id": next(
                (s.unified_id for s in snap.unified_series
                 if "breaking" in s.name.lower()),
                None,
            ),
            "drama_series_cat_id": next(
                (c.unified_id for c in snap.unified_series_categories
                 if "drama" in c.name.lower()),
                None,
            ),
        }
        # Attach to client so tests can access via client.ids
        c.ids = ids  # type: ignore[attr-defined]
        yield c

    # Restore original singletons + reload main so it uses them
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)


# =============================================================================
# Auth tests
# =============================================================================
async def test_player_api_no_credentials_returns_auth_failed(client):
    r = await client.get("/player_api.php")
    assert r.status_code == 200
    data = r.json()
    assert data["user_info"]["auth"] == 0


async def test_player_api_bad_credentials_returns_auth_failed(client):
    r = await client.get("/player_api.php?username=wrong&password=wrong")
    assert r.status_code == 200
    data = r.json()
    assert data["user_info"]["auth"] == 0


async def test_player_api_good_credentials_returns_auth_ok(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass")
    assert r.status_code == 200
    data = r.json()
    assert data["user_info"]["auth"] == 1
    assert data["user_info"]["username"] == "testuser"
    assert data["user_info"]["status"] == "Active"
    assert "server_info" in data
    assert data["server_info"]["url"]


async def test_player_api_alternate_param_names(client):
    r = await client.get("/player_api.php?u=testuser&p=testpass")
    assert r.status_code == 200
    data = r.json()
    assert data["user_info"]["auth"] == 1


# =============================================================================
# Live categories + streams
# =============================================================================
async def test_get_live_categories(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_live_categories")
    assert r.status_code == 200
    cats = r.json()
    assert len(cats) == 2
    # Unified IDs are stable hashes — verify the two categories are present
    cat_ids = {c["category_id"] for c in cats}
    assert client.ids["news_cat_id"] in cat_ids
    assert client.ids["sports_cat_id"] in cat_ids
    names = {c["category_name"] for c in cats}
    assert names == {"News", "Sports"}


async def test_get_live_streams_all(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_live_streams")
    assert r.status_code == 200
    streams = r.json()
    assert len(streams) == 2
    # Find beIN stream (unified ID is a hash, look it up)
    bein = next(s for s in streams if "beIN" in s["name"] or "bein" in s["name"].lower())
    assert bein["stream_id"] == client.ids["bein_channel_id"]
    assert bein["stream_type"] == "live"
    assert bein["stream_icon"] == "https://fake.local/logo.png"
    assert bein["epg_channel_id"] == "beinsports1"
    assert bein["tv_archive"] == 1
    assert bein["tv_archive_duration"] == 24


async def test_get_live_streams_by_category(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass"
        f"&action=get_live_streams&category_id={client.ids['sports_cat_id']}"
    )
    assert r.status_code == 200
    streams = r.json()
    assert len(streams) == 1
    assert "beIN" in streams[0]["name"] or "bein" in streams[0]["name"].lower()


async def test_get_live_streams_unknown_category_returns_empty(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass"
        "&action=get_live_streams&category_id=nonexistent_id"
    )
    assert r.status_code == 200
    assert r.json() == []


# =============================================================================
# VOD
# =============================================================================
async def test_get_vod_categories(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_vod_categories")
    assert r.status_code == 200
    cats = r.json()
    assert len(cats) == 1
    assert cats[0]["category_id"] == client.ids["action_vod_cat_id"]
    assert cats[0]["category_name"] == "Action"


async def test_get_vod_streams(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_vod_streams")
    assert r.status_code == 200
    vods = r.json()
    assert len(vods) == 1
    v = vods[0]
    assert v["stream_id"] == client.ids["matrix_vod_id"]
    assert v["name"] == "The Matrix"
    assert v["stream_type"] == "movie"
    assert v["year"] == 1999
    assert v["rating"] == "8.7"
    assert v["rating_5based"] == 4.35
    assert v["container_extension"] == "mp4"


async def test_get_vod_info(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass"
        f"&action=get_vod_info&vod_id={client.ids['matrix_vod_id']}"
    )
    assert r.status_code == 200
    info = r.json()
    assert info["name"] == "The Matrix"
    assert info["info"]["plot"].startswith("A computer hacker")
    assert info["info"]["director"] == "The Wachowskis"
    assert info["info"]["rating"] == "8.7"
    assert info["movie_image"] == "https://fake.local/matrix.jpg"


async def test_get_vod_info_missing_returns_empty(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass"
        "&action=get_vod_info&vod_id=nonexistent_vod_id"
    )
    assert r.status_code == 200
    assert r.json() == {}


# =============================================================================
# Series
# =============================================================================
async def test_get_series_categories(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_series_categories")
    assert r.status_code == 200
    cats = r.json()
    assert len(cats) == 1
    assert cats[0]["category_id"] == client.ids["drama_series_cat_id"]


async def test_get_series(client):
    r = await client.get("/player_api.php?username=testuser&password=testpass&action=get_series")
    assert r.status_code == 200
    series = r.json()
    assert len(series) == 1
    s = series[0]
    assert s["series_id"] == client.ids["breaking_bad_series_id"]
    assert s["name"] == "Breaking Bad"
    assert s["rating"] == "9.5"


async def test_get_series_info(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass"
        f"&action=get_series_info&series_id={client.ids['breaking_bad_series_id']}"
    )
    assert r.status_code == 200
    info = r.json()
    assert info["name"] == "Breaking Bad"
    assert "seasons" in info
    assert "1" in info["seasons"]
    eps = info["seasons"]["1"]
    assert len(eps) == 2
    # Episode IDs are still in "provider_id:original_episode_id" form
    # (episodes aren't deduplicated across providers, just series)
    assert eps[0]["id"] == "fake:8001"
    assert eps[0]["title"] == "Pilot"
    assert eps[0]["episode_num"] == 1
    assert eps[0]["season"] == 1


async def test_get_series_info_missing_returns_empty(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass"
        "&action=get_series_info&series_id=nonexistent_series_id"
    )
    assert r.status_code == 200
    assert r.json() == {}


# =============================================================================
# Unknown action
# =============================================================================
async def test_unknown_action_returns_empty_list(client):
    r = await client.get(
        "/player_api.php?username=testuser&password=testpass&action=get_unknown_thing"
    )
    assert r.status_code == 200
    assert r.json() == []


# =============================================================================
# Stream routes (basic — Phase 3, no failover yet)
# =============================================================================
async def test_live_stream_bad_credentials_403(client):
    r = await client.get("/live/wrong/wrong/fake:1001.ts", follow_redirects=False)
    assert r.status_code == 403


async def test_live_stream_not_found_404(client):
    r = await client.get("/live/testuser/testpass/nonexistent_id.ts", follow_redirects=False)
    assert r.status_code == 404


class _FakeStreamResponse:
    """Mock httpx stream response used by stream proxy tests."""
    def __init__(self, chunks: list[bytes], status_code: int = 200,
                 reason_phrase: str = "OK"):
        self.status_code = status_code
        self.reason_phrase = reason_phrase
        self._chunks = chunks

    async def aiter_raw(self, chunk_size: int = 1024):
        for c in self._chunks:
            yield c

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class _FakeAsyncClient:
    """Mock httpx.AsyncClient for stream proxy tests."""
    _chunks: ClassVar[list[bytes]] = []

    def __init__(self, *args, **kwargs):
        self.captured_url: str | None = None
        self.captured_headers: dict | None = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    def stream(self, method, url, **kwargs):
        self.captured_url = url
        self.captured_headers = kwargs.get("headers")
        return _FakeStreamResponse(chunks=self._chunks)


@pytest.fixture
def patch_httpx_stream(monkeypatch):
    """Monkeypatch httpx.AsyncClient inside xtream_api module so we can test
    the stream routes without making real HTTP calls.

    Usage:
        def test_foo(patch_httpx_stream):
            patch_httpx_stream.set_chunks([b"A", b"B"])
            r = await client.get("/live/...")
            assert r.content == b"AB"
            assert patch_httpx_stream.captured_url == "https://fake.local/..."
    """
    import api.xtream_api as xtream_api_module
    original = xtream_api_module.httpx.AsyncClient

    fake = _FakeAsyncClient()
    # IMPORTANT: do NOT set instance _chunks — that would shadow the class attr
    # that set_chunks() updates. Class-level access is what we want.

    def factory(*args, **kwargs):
        return fake

    xtream_api_module.httpx.AsyncClient = factory

    def set_chunks(chunks: list[bytes]) -> None:
        # Update class attr so all instances (including the one returned by
        # factory) see the new chunks.
        _FakeAsyncClient._chunks = chunks

    fake.set_chunks = set_chunks  # type: ignore[attr-defined]
    # captured_url is set by stream() — initialize to None for clarity.
    fake.captured_url = None  # type: ignore[attr-defined]
    yield fake

    xtream_api_module.httpx.AsyncClient = original
    # Reset for next test
    _FakeAsyncClient._chunks = []


async def test_live_stream_proxies_upstream(client, patch_httpx_stream):
    patch_httpx_stream.set_chunks([b"FAKE_TS_DATA_CHUNK_1", b"FAKE_TS_DATA_CHUNK_2"])
    url = f"/live/testuser/testpass/{client.ids['bein_channel_id']}.ts"
    r = await client.get(url, follow_redirects=False)
    assert r.status_code == 200
    assert r.content == b"FAKE_TS_DATA_CHUNK_1FAKE_TS_DATA_CHUNK_2"
    # The fake provider's direct_url for beIN is https://fake.local/live/1001.ts
    assert patch_httpx_stream.captured_url == "https://fake.local/live/1001.ts"


async def test_movie_stream_proxies_upstream(client, patch_httpx_stream):
    patch_httpx_stream.set_chunks([b"MOVIE_BYTES"])
    url = f"/movie/testuser/testpass/{client.ids['matrix_vod_id']}.mp4"
    r = await client.get(url, follow_redirects=False)
    assert r.status_code == 200
    assert r.content == b"MOVIE_BYTES"
    assert patch_httpx_stream.captured_url == "https://fake.local/movie/5001.mp4"


async def test_series_stream_proxies_upstream(client, patch_httpx_stream):
    patch_httpx_stream.set_chunks([b"EPISODE_BYTES"])
    r = await client.get("/series/testuser/testpass/fake:8001.mp4", follow_redirects=False)
    assert r.status_code == 200
    assert r.content == b"EPISODE_BYTES"
    assert patch_httpx_stream.captured_url == "https://fake.local/series/8001.mp4"


async def test_series_stream_invalid_episode_id_404(client):
    r = await client.get("/series/testuser/testpass/notaunifiedid.mp4", follow_redirects=False)
    assert r.status_code == 404
