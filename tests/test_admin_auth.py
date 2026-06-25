"""Tests for Phase 10 admin authentication."""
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

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c

    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    admin.auth._cached_hash = None
    importlib.reload(main_module)


# =============================================================================
# Login page
# =============================================================================
async def test_login_page_renders(client):
    r = await client.get("/admin/login")
    assert r.status_code == 200
    assert "ProxyStream Admin" in r.text
    assert "Sign In" in r.text


async def test_login_page_redirects_if_authed(client):
    # First log in
    await client.post("/admin/login", data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    # Then visiting /admin/login should redirect to /admin/
    r = await client.get("/admin/login", follow_redirects=False)
    assert r.status_code == 303
    assert r.headers["location"] == "/admin/"


# =============================================================================
# Login action
# =============================================================================
async def test_login_success(client):
    r = await client.post("/admin/login",
                          data={"username": "admin", "password": "adminpass"},
                          follow_redirects=False)
    assert r.status_code == 303
    assert r.headers["location"] == "/admin/"


async def test_login_wrong_username(client):
    r = await client.post("/admin/login",
                          data={"username": "wrong", "password": "adminpass"})
    assert r.status_code == 401
    assert "Invalid username or password" in r.text


async def test_login_wrong_password(client):
    r = await client.post("/admin/login",
                          data={"username": "admin", "password": "wrong"})
    assert r.status_code == 401
    assert "Invalid username or password" in r.text


# =============================================================================
# Auth required for admin routes
# =============================================================================
async def test_dashboard_requires_auth(client):
    r = await client.get("/admin/", follow_redirects=False)
    assert r.status_code == 303
    assert r.headers["location"] == "/admin/login"


async def test_providers_panel_requires_auth(client):
    r = await client.get("/admin/providers-panel", follow_redirects=False)
    assert r.status_code == 303


async def test_channels_panel_requires_auth(client):
    r = await client.get("/admin/channels-panel", follow_redirects=False)
    assert r.status_code == 303


async def test_health_panel_requires_auth(client):
    r = await client.get("/admin/health-panel", follow_redirects=False)
    assert r.status_code == 303


async def test_vod_panel_requires_auth(client):
    r = await client.get("/admin/vod-panel", follow_redirects=False)
    assert r.status_code == 303


async def test_epg_panel_requires_auth(client):
    r = await client.get("/admin/epg-panel", follow_redirects=False)
    assert r.status_code == 303


async def test_settings_panel_requires_auth(client):
    r = await client.get("/admin/settings-panel", follow_redirects=False)
    assert r.status_code == 303


async def test_json_api_requires_auth(client):
    """JSON API endpoints under /admin/ also require auth.

    Without Accept: application/json header, they redirect to login (303).
    With the header, they return 401.
    """
    # Without JSON accept header — redirects
    r = await client.get("/admin/providers", follow_redirects=False)
    assert r.status_code == 303

    # With JSON accept header — 401
    r = await client.get("/admin/providers", headers={"Accept": "application/json"})
    assert r.status_code == 401


# =============================================================================
# After login, all panels accessible
# =============================================================================
async def test_dashboard_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/")
    assert r.status_code == 200
    assert "Dashboard" in r.text
    assert "ProxyStream" in r.text


async def test_providers_panel_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/providers-panel")
    assert r.status_code == 200
    assert "Providers" in r.text


async def test_channels_panel_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/channels-panel")
    assert r.status_code == 200
    assert "Channel Manager" in r.text


async def test_health_panel_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/health-panel")
    assert r.status_code == 200
    assert "Stream Health" in r.text


async def test_vod_panel_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/vod-panel")
    assert r.status_code == 200
    assert "VOD Library" in r.text


async def test_epg_panel_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/epg-panel")
    assert r.status_code == 200
    assert "EPG Manager" in r.text


async def test_settings_panel_after_login(client):
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    r = await client.get("/admin/settings-panel")
    assert r.status_code == 200
    assert "Settings" in r.text


# =============================================================================
# Logout
# =============================================================================
async def test_logout(client):
    # Log in
    await client.post("/admin/login",
                      data={"username": "admin", "password": "adminpass"},
                      follow_redirects=False)
    # Verify authed
    r = await client.get("/admin/")
    assert r.status_code == 200
    # Log out
    r = await client.post("/admin/logout", follow_redirects=False)
    assert r.status_code == 303
    assert r.headers["location"] == "/admin/login"
    # Verify no longer authed
    r = await client.get("/admin/", follow_redirects=False)
    assert r.status_code == 303


# =============================================================================
# Static files
# =============================================================================
async def test_static_css_served(client):
    r = await client.get("/admin/static/style.css")
    assert r.status_code == 200
    assert "text/css" in r.headers.get("content-type", "")


# =============================================================================
# bcrypt password verification
# =============================================================================
class TestPasswordVerification:
    def test_verify_correct_password(self):
        import admin.auth
        from config import settings
        settings.admin_username = "admin"
        settings.admin_password_plain = "testpass"
        admin.auth._cached_hash = None
        assert admin.auth.verify_password("testpass") is True

    def test_verify_wrong_password(self):
        import admin.auth
        from config import settings
        settings.admin_username = "admin"
        settings.admin_password_plain = "testpass"
        admin.auth._cached_hash = None
        assert admin.auth.verify_password("wrongpass") is False

    def test_verify_with_pre_hashed_password(self):
        import bcrypt

        import admin.auth
        from config import settings
        pw_hash = bcrypt.hashpw(b"mypassword", bcrypt.gensalt(rounds=4))
        settings.admin_password_hash = pw_hash.decode("utf-8")
        settings.admin_password_plain = None
        admin.auth._cached_hash = None
        assert admin.auth.verify_password("mypassword") is True
        assert admin.auth.verify_password("wrong") is False
        # Reset for other tests
        settings.admin_password_hash = None
