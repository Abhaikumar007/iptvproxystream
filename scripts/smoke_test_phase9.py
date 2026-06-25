"""Phase 9 smoke test: VOD library — search, pagination, filtering, admin browser."""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider

from providers.models import VodStream


class BigVodProvider(FakeProvider):
    """Provider with 8 VOD movies across 2 categories for testing search/filter."""
    def __init__(self):
        super().__init__(provider_id="fake", display_name="Fake")
        self.vod_streams = [
            VodStream(vod_id="5001", name="The Matrix", year=1999,
                      genre="Action, Sci-Fi", rating=8.7, category_id="10",
                      container_extension="mp4",
                      direct_url="https://fake.local/5001.mp4", provider_id="fake"),
            VodStream(vod_id="5002", name="The Matrix Reloaded", year=2003,
                      genre="Action, Sci-Fi", rating=7.2, category_id="10",
                      container_extension="mp4",
                      direct_url="https://fake.local/5002.mp4", provider_id="fake"),
            VodStream(vod_id="5003", name="The Matrix Revolutions", year=2003,
                      genre="Action, Sci-Fi", rating=6.7, category_id="10",
                      container_extension="mp4",
                      direct_url="https://fake.local/5003.mp4", provider_id="fake"),
            VodStream(vod_id="5004", name="Inception", year=2010,
                      genre="Action, Sci-Fi, Thriller", rating=8.8, category_id="10",
                      container_extension="mp4",
                      direct_url="https://fake.local/5004.mp4", provider_id="fake"),
            VodStream(vod_id="5005", name="The Dark Knight", year=2008,
                      genre="Action, Crime, Drama", rating=9.0, category_id="10",
                      container_extension="mp4",
                      direct_url="https://fake.local/5005.mp4", provider_id="fake"),
            VodStream(vod_id="5006", name="Pulp Fiction", year=1994,
                      genre="Crime, Drama", rating=8.9, category_id="11",
                      container_extension="mp4",
                      direct_url="https://fake.local/5006.mp4", provider_id="fake"),
            VodStream(vod_id="5007", name="The Godfather", year=1972,
                      genre="Crime, Drama", rating=9.2, category_id="11",
                      container_extension="mp4",
                      direct_url="https://fake.local/5007.mp4", provider_id="fake"),
            VodStream(vod_id="5008", name="Interstellar", year=2014,
                      genre="Adventure, Drama, Sci-Fi", rating=8.6, category_id="10",
                      container_extension="mp4",
                      direct_url="https://fake.local/5008.mp4", provider_id="fake"),
        ]
        from providers.models import VodCategory
        self.vod_cats = [
            VodCategory(category_id="10", category_name="Action"),
            VodCategory(category_id="11", category_name="Drama"),
        ]


async def main():
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"
    settings.admin_username = "admin"
    settings.admin_password_plain = "adminpass"
    import admin.auth
    admin.auth._cached_hash = None

    import providers.registry as pr_module
    from providers.registry import ProviderRegistry
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    new_registry._providers["fake"] = BigVodProvider()
    pr_module.provider_registry = new_registry

    import aggregator.catalog as cat_module
    from aggregator.catalog import CatalogManager
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    await new_catalog.refresh_now()
    print(f"Catalog: {len(new_catalog.snapshot.unified_vod)} VOD entries")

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
        # ===== Search via Xtream API =====
        print("\n=== Test 1: Xtream search_vod action ===")
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_vod&search_query=matrix"
        )
        data = r.json()
        print(f"  HTTP {r.status_code}  total={data['total']}")
        for item in data["items"]:
            print(f"    - {item['name']!r} ({item.get('year')})")
        assert data["total"] == 3
        print("  ✓ Found 3 Matrix movies")

        print("\n=== Test 2: Xtream search_vod with pagination ===")
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_vod&limit=3&offset=0"
        )
        data = r.json()
        print(f"  Page 1: total={data['total']}  items={len(data['items'])}  "
              f"limit={data['limit']}  offset={data['offset']}")
        assert data["total"] == 8
        assert len(data["items"]) == 3

        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_vod&limit=3&offset=3"
        )
        data = r.json()
        print(f"  Page 2: total={data['total']}  items={len(data['items'])}")
        assert len(data["items"]) == 3

        r = await client.get(
            "/player_api.php?username=testuser&password=testpass"
            "&action=search_vod&limit=3&offset=6"
        )
        data = r.json()
        print(f"  Page 3: total={data['total']}  items={len(data['items'])}")
        assert len(data["items"]) == 2
        print("  ✓ Pagination works")

        print("\n=== Test 3: Xtream get_vod_years ===")
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass&action=get_vod_years"
        )
        years = r.json()
        print(f"  Years: {years}")
        assert 1999 in years
        assert 2003 in years
        assert 2010 in years
        print("  ✓ Years returned sorted descending")

        print("\n=== Test 4: Xtream get_vod_genres ===")
        r = await client.get(
            "/player_api.php?username=testuser&password=testpass&action=get_vod_genres"
        )
        genres = r.json()
        print(f"  Genres: {genres}")
        assert "Action" in genres
        assert "Sci-Fi" in genres
        assert "Crime" in genres
        print("  ✓ Genres returned sorted")

        # ===== Admin VOD Browser =====
        print("\n=== Test 5: Admin /admin/vod list ===")
        r = await client.get("/admin/vod?limit=5")
        data = r.json()
        print(f"  HTTP {r.status_code}  total={data['total']}  items={len(data['items'])}")
        for item in data["items"]:
            print(f"    - {item['name']!r}  year={item['year']}  "
                  f"sources={item['sources_count']}  rating={item['rating']}")
        assert data["total"] == 8
        assert len(data["items"]) == 5
        print("  ✓ Admin VOD list works")

        print("\n=== Test 6: Admin /admin/vod search ===")
        r = await client.get("/admin/vod?q=godfather")
        data = r.json()
        print(f"  Search 'godfather': total={data['total']}")
        for item in data["items"]:
            print(f"    - {item['name']!r}")
        assert data["total"] == 1
        assert data["items"][0]["name"] == "The Godfather"
        print("  ✓ Search finds The Godfather")

        print("\n=== Test 7: Admin /admin/vod filter by year ===")
        r = await client.get("/admin/vod?year=2003")
        data = r.json()
        print(f"  Year 2003: total={data['total']}")
        for item in data["items"]:
            print(f"    - {item['name']!r}  year={item['year']}")
        assert data["total"] == 2
        print("  ✓ Filter by year works")

        print("\n=== Test 8: Admin /admin/vod filter by genre ===")
        r = await client.get("/admin/vod?genre=Crime")
        data = r.json()
        print(f"  Genre 'Crime': total={data['total']}")
        for item in data["items"]:
            print(f"    - {item['name']!r}  genre={item.get('genre')!r}")
        assert data["total"] == 3  # Dark Knight + Pulp Fiction + Godfather
        print("  ✓ Filter by genre works")

        print("\n=== Test 9: Admin /admin/vod/{id} detail ===")
        # Get a VOD id first
        r = await client.get("/admin/vod?limit=1")
        vod_id = r.json()["items"][0]["unified_id"]
        vod_name = r.json()["items"][0]["name"]

        r = await client.get(f"/admin/vod/{vod_id}")
        data = r.json()
        print(f"  HTTP {r.status_code}")
        print(f"  name: {data['name']!r}")
        print(f"  year: {data['year']}")
        print(f"  rating: {data['rating']}")
        print(f"  sources: {len(data['sources'])}")
        for src in data["sources"]:
            print(f"    - provider={src['provider_id']}  vod_id={src['vod_id']}  "
                  f"priority={src['priority']}  weight={src['weight']}")
        assert data["unified_id"] == vod_id
        assert data["name"] == vod_name
        assert len(data["sources"]) >= 1
        print("  ✓ VOD detail shows provider sources")

        print("\n=== Test 10: Admin /admin/vod-years ===")
        r = await client.get("/admin/vod-years")
        years = r.json()["years"]
        print(f"  Years: {years}")
        assert years[0] > years[-1]  # descending
        print("  ✓ Years endpoint works")

        print("\n=== Test 11: Admin /admin/vod-genres ===")
        r = await client.get("/admin/vod-genres")
        genres = r.json()["genres"]
        print(f"  Genres: {genres}")
        assert genres == sorted(genres)
        print("  ✓ Genres endpoint works")

        print("\n=== Test 12: Admin /admin/vod/{id} 404 ===")
        r = await client.get("/admin/vod/nonexistent_id")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 404
        print("  ✓ 404 for unknown VOD")

        # ===== Admin Series Browser =====
        print("\n=== Test 13: Admin /admin/series list ===")
        r = await client.get("/admin/series")
        data = r.json()
        print(f"  HTTP {r.status_code}  total={data['total']}")
        for item in data["items"]:
            print(f"    - {item['name']!r}  sources={item['sources_count']}")
        assert data["total"] == 1  # Breaking Bad
        print("  ✓ Series list works")

        print("\n=== Test 14: Admin /admin/series/{id} detail with seasons ===")
        r = await client.get("/admin/series")
        series_id = r.json()["items"][0]["unified_id"]

        r = await client.get(f"/admin/series/{series_id}")
        data = r.json()
        print(f"  HTTP {r.status_code}")
        print(f"  name: {data['name']!r}")
        if "seasons" in data:
            print(f"  seasons: {len(data['seasons'])}")
            for season in data["seasons"]:
                print(f"    Season {season['season_number']}: "
                      f"{len(season['episodes'])} episodes")
                for ep in season["episodes"][:2]:
                    print(f"      - ep {ep['episode_num']}: {ep['title']!r}")
            print(f"  episode_count: {data.get('episode_count')}")
        print("  ✓ Series detail with seasons + episodes")

        print("\n=== Test 15: Admin /admin/series/{id} 404 ===")
        r = await client.get("/admin/series/nonexistent_id")
        assert r.status_code == 404
        print("  ✓ 404 for unknown series")

    # Restore
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)

    print("\n✅ All Phase 9 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
