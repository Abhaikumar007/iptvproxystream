"""Phase 10 smoke test: Full admin dashboard end-to-end.

Verifies:
  1. Login page renders
  2. Login with correct credentials works
  3. Login with wrong credentials fails
  4. All 6 panels render after login
  5. Dashboard shows correct stats
  6. Channels panel shows unified channels with health scores
  7. Health panel shows failover log + cooldowns
  8. VOD panel shows movies with search/filter
  9. EPG panel shows status
  10. Settings panel shows all thresholds
  11. Logout works
  12. Static CSS is served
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
    settings.admin_username = "admin"
    settings.admin_password_plain = "adminpass"

    # Reset cached hash
    import admin.auth
    admin.auth._cached_hash = None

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

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        print("=== Test 1: Login page renders ===")
        r = await client.get("/admin/login")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "ProxyStream Admin" in r.text
        print("  ✓ Login page renders")

        print("\n=== Test 2: Login with correct credentials ===")
        r = await client.post("/admin/login",
                              data={"username": "admin", "password": "adminpass"},
                              follow_redirects=False)
        print(f"  HTTP {r.status_code}  Location: {r.headers.get('location')}")
        assert r.status_code == 303
        assert r.headers["location"] == "/admin/"
        print("  ✓ Login redirects to /admin/")

        print("\n=== Test 3: Login with wrong credentials ===")
        # Need a fresh client (no session) to test wrong login
        r = await client.get("/admin/login")
        r = await client.post("/admin/logout", follow_redirects=False)
        r = await client.post("/admin/login",
                              data={"username": "admin", "password": "wrong"},
                              follow_redirects=False)
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 401
        assert "Invalid" in r.text
        print("  ✓ Wrong credentials rejected")

        # Log back in for remaining tests
        await client.post("/admin/login",
                          data={"username": "admin", "password": "adminpass"},
                          follow_redirects=False)

        print("\n=== Test 4: Dashboard renders with stats ===")
        r = await client.get("/admin/")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "Dashboard" in r.text
        assert "Providers" in r.text
        assert "Live Channels" in r.text
        assert "VOD Titles" in r.text
        print("  ✓ Dashboard renders with all stat cards")

        print("\n=== Test 5: Providers panel ===")
        r = await client.get("/admin/providers-panel")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "Providers" in r.text
        assert "Reload from YAML" in r.text
        # Should show the fake provider
        assert "fake" in r.text.lower() or "Fake" in r.text
        print("  ✓ Providers panel renders with provider list")

        print("\n=== Test 6: Channels panel ===")
        r = await client.get("/admin/channels-panel")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "Channel Manager" in r.text
        # Should show channels
        assert "beIN" in r.text or "BBC" in r.text
        print("  ✓ Channels panel shows unified channels")

        print("\n=== Test 7: Health panel ===")
        r = await client.get("/admin/health-panel")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "Stream Health" in r.text
        assert "Failover Events" in r.text
        assert "Cooldowns" in r.text
        print("  ✓ Health panel renders")

        print("\n=== Test 8: VOD library panel ===")
        r = await client.get("/admin/vod-panel")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "VOD Library" in r.text
        assert "The Matrix" in r.text
        # Filter bar should have year + genre dropdowns
        assert "Year" in r.text
        assert "Genre" in r.text
        print("  ✓ VOD panel shows movies with filter bar")

        print("\n=== Test 9: VOD search ===")
        r = await client.get("/admin/vod-panel?q=matrix")
        assert r.status_code == 200
        assert "The Matrix" in r.text
        print("  ✓ VOD search works")

        print("\n=== Test 10: EPG panel ===")
        r = await client.get("/admin/epg-panel")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "EPG Manager" in r.text
        assert "Force Refresh" in r.text
        print("  ✓ EPG panel renders")

        print("\n=== Test 11: Settings panel ===")
        r = await client.get("/admin/settings-panel")
        print(f"  HTTP {r.status_code}")
        assert r.status_code == 200
        assert "Settings" in r.text
        assert "Failover Thresholds" in r.text
        assert "Health Scoring" in r.text
        assert "Fuzzy Matching" in r.text
        assert "Proxy Access" in r.text
        print("  ✓ Settings panel shows all config sections")

        print("\n=== Test 12: Static CSS served ===")
        r = await client.get("/admin/static/style.css")
        print(f"  HTTP {r.status_code}  content-type: {r.headers.get('content-type')}")
        assert r.status_code == 200
        assert "text/css" in r.headers.get("content-type", "")
        print("  ✓ CSS served correctly")

        print("\n=== Test 13: Logout ===")
        r = await client.post("/admin/logout", follow_redirects=False)
        print(f"  HTTP {r.status_code}  Location: {r.headers.get('location')}")
        assert r.status_code == 303
        assert r.headers["location"] == "/admin/login"

        # Verify we're logged out
        r = await client.get("/admin/", follow_redirects=False)
        assert r.status_code == 303
        print("  ✓ Logout works, dashboard now requires auth")

        print("\n=== Test 14: Unauthenticated access redirected ===")
        for path in ["/admin/", "/admin/providers-panel", "/admin/channels-panel",
                     "/admin/health-panel", "/admin/vod-panel", "/admin/epg-panel",
                     "/admin/settings-panel"]:
            r = await client.get(path, follow_redirects=False)
            assert r.status_code == 303, f"{path} should redirect, got {r.status_code}"
            assert r.headers["location"] == "/admin/login"
        print("  ✓ All panels redirect to login when unauthenticated")

    # Restore
    admin.auth._cached_hash = None
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    importlib.reload(main_module)

    print("\n✅ All Phase 10 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
