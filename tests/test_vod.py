"""Tests for Phase 9 VOD support — search, pagination, filtering, admin browser."""
from __future__ import annotations

import sys

import httpx
import pytest_asyncio

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider

from providers.models import VodStream


class MultiVodFakeProvider(FakeProvider):
    """Fake provider with many VOD entries for testing search/pagination."""
    def __init__(self):
        super().__init__(provider_id="fake", display_name="Fake")
        self.vod_streams = [
            VodStream(
                vod_id="5001", name="The Matrix", year=1999,
                genre="Action, Sci-Fi", rating=8.7,
                category_id="10", container_extension="mp4",
                direct_url="https://fake.local/movie/5001.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5002", name="The Matrix Reloaded", year=2003,
                genre="Action, Sci-Fi", rating=7.2,
                category_id="10", container_extension="mp4",
                direct_url="https://fake.local/movie/5002.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5003", name="The Matrix Revolutions", year=2003,
                genre="Action, Sci-Fi", rating=6.7,
                category_id="10", container_extension="mp4",
                direct_url="https://fake.local/movie/5003.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5004", name="Inception", year=2010,
                genre="Action, Sci-Fi, Thriller", rating=8.8,
                category_id="10", container_extension="mp4",
                direct_url="https://fake.local/movie/5004.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5005", name="The Dark Knight", year=2008,
                genre="Action, Crime, Drama", rating=9.0,
                category_id="10", container_extension="mp4",
                direct_url="https://fake.local/movie/5005.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5006", name="Pulp Fiction", year=1994,
                genre="Crime, Drama", rating=8.9,
                category_id="11", container_extension="mp4",
                direct_url="https://fake.local/movie/5006.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5007", name="The Godfather", year=1972,
                genre="Crime, Drama", rating=9.2,
                category_id="11", container_extension="mp4",
                direct_url="https://fake.local/movie/5007.mp4",
                provider_id="fake",
            ),
            VodStream(
                vod_id="5008", name="Interstellar", year=2014,
                genre="Adventure, Drama, Sci-Fi", rating=8.6,
                category_id="10", container_extension="mp4",
                direct_url="https://fake.local/movie/5008.mp4",
                provider_id="fake",
            ),
        ]
        self.vod_cats = [
            type(self.vod_cats[0])(category_id="10", category_name="Action"),
            type(self.vod_cats[0])(category_id="11", category_name="Drama"),
        ]


@pytest_asyncio.fixture
async def catalog_setup():
    """Set up the catalog_manager singleton with MultiVodFakeProvider (no HTTP client).

    Used by tests that call catalog_manager methods directly.
    """
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"

    import providers.registry as pr_module
    from providers.registry import ProviderRegistry
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    new_registry._providers["fake"] = MultiVodFakeProvider()
    pr_module.provider_registry = new_registry

    import aggregator.catalog as cat_module
    from aggregator.catalog import CatalogManager
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    await new_catalog.refresh_now()

    yield

    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog


@pytest_asyncio.fixture
async def client(catalog_setup):
    """httpx client bound to the app, with FakeProvider catalog.

    Authenticates as admin since Phase 10 requires auth for /admin/* endpoints.
    """
    from config import settings
    settings.admin_username = "admin"
    settings.admin_password_plain = "testpass"
    # Reset the cached hash so the new password takes effect
    import admin.auth
    admin.auth._cached_hash = None

    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        # Log in to the admin panel
        await c.post("/admin/login",
                     data={"username": "admin", "password": "testpass"},
                     follow_redirects=False)
        yield c

    importlib.reload(main_module)


# =============================================================================
# CatalogManager search_vod tests
# =============================================================================
class TestSearchVod:
    def test_no_query_returns_all(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod(limit=50)
        assert result["total"] == 8
        assert len(result["items"]) == 8

    def test_fuzzy_search_finds_matches(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod("matrix")
        assert result["total"] >= 3  # Matrix, Reloaded, Revolutions
        titles = [v.name for v in result["items"]]
        assert any("Matrix" in t for t in titles)

    def test_fuzzy_search_ranks_relevant_first(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod("the matrix")
        # Exact match "The Matrix" should rank first
        assert "The Matrix" == result["items"][0].name or "The Matrix" in result["items"][0].name

    def test_search_no_results(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod("zzznonexistent")
        assert result["total"] == 0
        assert result["items"] == []

    def test_filter_by_year(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod(year=2003)
        assert result["total"] == 2  # Reloaded + Revolutions
        for v in result["items"]:
            assert v.year == 2003

    def test_filter_by_genre(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod(genre="Crime")
        # Pulp Fiction, Dark Knight, Godfather
        assert result["total"] == 3
        for v in result["items"]:
            assert "Crime" in (v.genre or "")

    def test_filter_by_category_id(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        # Find the Drama category's unified_id first
        drama_cat = next(
            c for c in catalog_manager.list_vod_categories()
            if "Drama" in c.name
        )
        result = catalog_manager.search_vod(category_id=drama_cat.unified_id)
        # Pulp Fiction + Godfather are in category 11 (Drama)
        assert result["total"] == 2

    def test_combined_filter_search(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        # Search "godfather" + filter by year 1972
        result = catalog_manager.search_vod("godfather", year=1972)
        assert result["total"] == 1
        assert result["items"][0].name == "The Godfather"

    def test_pagination(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        page1 = catalog_manager.search_vod(limit=3, offset=0)
        page2 = catalog_manager.search_vod(limit=3, offset=3)
        page3 = catalog_manager.search_vod(limit=3, offset=6)
        assert len(page1["items"]) == 3
        assert len(page2["items"]) == 3
        assert len(page3["items"]) == 2  # only 8 total
        # No overlap
        page1_ids = {v.unified_id for v in page1["items"]}
        page2_ids = {v.unified_id for v in page2["items"]}
        assert page1_ids.isdisjoint(page2_ids)

    def test_pagination_metadata(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod(limit=5, offset=2)
        assert result["total"] == 8
        assert result["limit"] == 5
        assert result["offset"] == 2
        assert len(result["items"]) == 5


# =============================================================================
# CatalogManager search_series tests
# =============================================================================
class TestSearchSeries:
    def test_search_series_no_query(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_series()
        assert result["total"] == 1  # Breaking Bad
        assert "Breaking" in result["items"][0].name

    def test_search_series_fuzzy(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_series("breaking")
        assert result["total"] == 1

    def test_search_series_no_results(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_series("nonexistent series")
        assert result["total"] == 0


# =============================================================================
# CatalogManager list_vod_years / list_vod_genres
# =============================================================================
class TestVodYearsGenres:
    def test_list_vod_years(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        years = catalog_manager.list_vod_years()
        assert 1999 in years
        assert 2003 in years
        assert 2010 in years
        # Sorted descending
        assert years[0] > years[-1]

    def test_list_vod_genres(self, catalog_setup):
        from aggregator.catalog import catalog_manager
        genres = catalog_manager.list_vod_genres()
        assert "Action" in genres
        assert "Sci-Fi" in genres
        assert "Crime" in genres
        assert "Drama" in genres
        # Sorted
        assert genres == sorted(genres)


# =============================================================================
# Xtream API search_vod / search_series actions
# =============================================================================
class TestXtreamSearchActions:
    async def test_search_vod_action(self, client):
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_vod&search_query=matrix"
        )
        assert r.status_code == 200
        data = r.json()
        assert data["total"] >= 3
        assert len(data["items"]) >= 3
        assert data["limit"] == 50
        assert data["offset"] == 0

    async def test_search_vod_action_pagination(self, client):
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_vod&limit=2&offset=0"
        )
        data = r.json()
        assert data["total"] == 8
        assert len(data["items"]) == 2
        assert data["limit"] == 2

    async def test_search_series_action(self, client):
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_series&search_query=breaking"
        )
        assert r.status_code == 200
        data = r.json()
        assert data["total"] == 1

    async def test_get_vod_years_action(self, client):
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=get_vod_years"
        )
        assert r.status_code == 200
        years = r.json()
        assert 1999 in years
        assert 2003 in years

    async def test_get_vod_genres_action(self, client):
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=get_vod_genres"
        )
        assert r.status_code == 200
        genres = r.json()
        assert "Action" in genres
        assert "Sci-Fi" in genres


# =============================================================================
# Admin VOD browser endpoints
# =============================================================================
class TestAdminVodBrowser:
    async def test_admin_vod_list(self, client):
        r = await client.get("/admin/vod?limit=5")
        assert r.status_code == 200
        data = r.json()
        assert data["total"] == 8
        assert len(data["items"]) == 5
        for item in data["items"]:
            assert "unified_id" in item
            assert "name" in item
            assert "year" in item
            assert "sources" in item
            assert "sources_count" in item

    async def test_admin_vod_search(self, client):
        r = await client.get("/admin/vod?q=matrix")
        data = r.json()
        assert data["total"] >= 3
        for item in data["items"]:
            assert "matrix" in item["name"].lower()

    async def test_admin_vod_filter_by_year(self, client):
        r = await client.get("/admin/vod?year=2003")
        data = r.json()
        assert data["total"] == 2
        for item in data["items"]:
            assert item["year"] == 2003

    async def test_admin_vod_filter_by_genre(self, client):
        r = await client.get("/admin/vod?genre=Crime")
        data = r.json()
        assert data["total"] == 3
        for item in data["items"]:
            assert "Crime" in (item.get("genre") or "")

    async def test_admin_vod_detail(self, client):
        # First get a VOD ID
        r = await client.get("/admin/vod?limit=1")
        vod_id = r.json()["items"][0]["unified_id"]

        r = await client.get(f"/admin/vod/{vod_id}")
        assert r.status_code == 200
        data = r.json()
        assert data["unified_id"] == vod_id
        assert "sources" in data
        assert len(data["sources"]) >= 1
        # Each source should show provider info
        for src in data["sources"]:
            assert "provider_id" in src
            assert "vod_id" in src
            assert "priority" in src
        # Extended info may be present (depends on whether provider supports it)
        if "extended_info" in data:
            assert "plot" in data["extended_info"]

    async def test_admin_vod_detail_not_found(self, client):
        r = await client.get("/admin/vod/nonexistent_id")
        assert r.status_code == 404

    async def test_admin_vod_years(self, client):
        r = await client.get("/admin/vod-years")
        assert r.status_code == 200
        years = r.json()["years"]
        assert 1999 in years
        assert 2003 in years

    async def test_admin_vod_genres(self, client):
        r = await client.get("/admin/vod-genres")
        assert r.status_code == 200
        genres = r.json()["genres"]
        assert "Action" in genres
        assert "Sci-Fi" in genres

    async def test_admin_vod_pagination(self, client):
        r1 = await client.get("/admin/vod?limit=3&offset=0")
        r2 = await client.get("/admin/vod?limit=3&offset=3")
        page1_ids = {item["unified_id"] for item in r1.json()["items"]}
        page2_ids = {item["unified_id"] for item in r2.json()["items"]}
        assert page1_ids.isdisjoint(page2_ids)


# =============================================================================
# Admin series browser endpoints
# =============================================================================
class TestAdminSeriesBrowser:
    async def test_admin_series_list(self, client):
        r = await client.get("/admin/series")
        assert r.status_code == 200
        data = r.json()
        assert data["total"] == 1
        assert len(data["items"]) == 1
        item = data["items"][0]
        assert "unified_id" in item
        assert "name" in item
        assert "sources" in item

    async def test_admin_series_search(self, client):
        r = await client.get("/admin/series?q=breaking")
        data = r.json()
        assert data["total"] == 1
        assert "Breaking" in data["items"][0]["name"]

    async def test_admin_series_detail(self, client):
        r = await client.get("/admin/series")
        series_id = r.json()["items"][0]["unified_id"]

        r = await client.get(f"/admin/series/{series_id}")
        assert r.status_code == 200
        data = r.json()
        assert data["unified_id"] == series_id
        # Should have seasons + episodes from the FakeProvider
        if "seasons" in data:
            assert isinstance(data["seasons"], list)
        if "episode_count" in data:
            assert data["episode_count"] >= 1

    async def test_admin_series_detail_not_found(self, client):
        r = await client.get("/admin/series/nonexistent_id")
        assert r.status_code == 404


# =============================================================================
# VOD source visibility (admin shows all provider sources per title)
# =============================================================================
class TestVodSourceVisibility:
    async def test_admin_vod_shows_all_sources(self, client):
        """The admin VOD browser should show every provider that has each title."""
        r = await client.get("/admin/vod?limit=20")
        for item in r.json()["items"]:
            # Each unified VOD should have at least one source
            assert item["sources_count"] >= 1
            assert len(item["sources"]) == item["sources_count"]
            for src in item["sources"]:
                assert src["provider_id"]  # non-empty
                assert src["vod_id"]  # non-empty

    async def test_admin_vod_source_priority_visible(self, client):
        """Provider priority should be visible per source."""
        r = await client.get("/admin/vod?limit=5")
        for item in r.json()["items"]:
            for src in item["sources"]:
                assert "priority" in src
                assert "weight" in src
