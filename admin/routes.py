"""Admin dashboard HTML routes — Jinja2 + HTMX.

All routes under /admin/ require auth (except /admin/login).
The dashboard has 6 panels per the spec:
  1. Providers — add/edit/remove/test providers
  2. Channel manager — view unified channels, see provider sources, health scores
  3. Stream health monitor — active failover log, health scores, cooldowns
  4. VOD library — browse/search unified VOD + series
  5. EPG manager — add/remove EPG sources, force refresh
  6. Settings — failover thresholds, fuzzy match, proxy credentials

The JSON API endpoints (added in prior phases) stay at /admin/providers,
/admin/health, /admin/failover-log, etc. — they're used by HTMX calls.
The HTML pages live at /admin/ (dashboard), /admin/channels, /admin/vod-browser,
etc. to avoid collision.
"""
from __future__ import annotations

from pathlib import Path

import structlog
from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from admin.auth import do_login, do_logout, is_authenticated, require_auth
from config import settings

log = structlog.get_logger("proxystream.admin.routes")

router = APIRouter(prefix="/admin", tags=["admin"])

# Templates live in admin/templates/
_TEMPLATE_DIR = Path(__file__).parent / "templates"
templates = Jinja2Templates(directory=str(_TEMPLATE_DIR))


# =============================================================================
# Login / logout (no auth required)
# =============================================================================
@router.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    """Login form."""
    if is_authenticated(request):
        return RedirectResponse("/admin/", status_code=303)
    return templates.TemplateResponse(request, "login.html", {
        "error": None,
    })


@router.post("/login", response_class=HTMLResponse)
async def login_action(
    request: Request,
    username: str = Form(...),
    password: str = Form(...),
):
    """Process login form submission."""
    success = await do_login(request, username, password)
    if success:
        return RedirectResponse("/admin/", status_code=303)
    return templates.TemplateResponse(request, "login.html", {
        "error": "Invalid username or password",
    }, status_code=401)


@router.post("/logout")
async def logout_action(request: Request):
    """Logout and redirect to login."""
    do_logout(request)
    return RedirectResponse("/admin/login", status_code=303)


# =============================================================================
# Dashboard home (auth required)
# =============================================================================
@router.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    """Dashboard home — overview cards linking to each panel."""
    require_auth(request)
    from aggregator.catalog import catalog_manager
    from aggregator.epg import epg_manager
    from aggregator.failover import failover_log, source_cooldown
    from aggregator.health import health_manager
    from providers.registry import provider_registry

    return templates.TemplateResponse(request, "dashboard.html", {
        "current_page": "dashboard",
        "admin_username": request.session.get("admin_username", ""),
        "providers_count": len(provider_registry),
        "channels_count": len(catalog_manager.snapshot.unified_channels),
        "vod_count": len(catalog_manager.snapshot.unified_vod),
        "series_count": len(catalog_manager.snapshot.unified_series),
        "failover_events": len(failover_log),
        "active_cooldowns": source_cooldown.active_count(),
        "health_snapshot": health_manager.get_health_snapshot(),
        "epg_status": epg_manager.get_status(),
    })


# =============================================================================
# Providers panel
# =============================================================================
@router.get("/providers-panel", response_class=HTMLResponse)
async def providers_panel(request: Request):
    """Providers management panel."""
    require_auth(request)
    from aggregator.health import health_manager
    from providers.registry import provider_registry

    disabled_info = provider_registry.get_disabled_info()
    providers = []
    for p in provider_registry.all():
        health = health_manager.get_provider_health_rating(p.provider_id)
        providers.append({
            "id": p.provider_id,
            "name": p.display_name,
            "type": p.provider_type,
            "priority": p.priority,
            "weight": p.weight,
            "disabled": provider_registry.is_disabled(p.provider_id),
            "disabled_reason": disabled_info.get(p.provider_id, ""),
            "health_verdict": health["verdict"],
            "health_score": health["overall_score"],
            "failure_rate": health["failure_rate"],
            "total_streams": health["total_streams"],
            "failed_streams": health["failed_streams"],
            "auto_disable_safe": health["auto_disable_safe"],
        })
    return templates.TemplateResponse(request, "providers.html", {
        "current_page": "providers",
        "admin_username": request.session.get("admin_username", ""),
        "providers": providers,
        "providers_yaml_path": str(settings.providers_config_path),
    })


# =============================================================================
# Channel manager panel
# =============================================================================
@router.get("/channels-panel", response_class=HTMLResponse)
async def channels_panel(
    request: Request,
    category_id: str | None = None,
    q: str | None = None,
    limit: int = 100,
    offset: int = 0,
):
    """Channel manager — view unified channels with provider sources + health."""
    require_auth(request)
    from aggregator.catalog import catalog_manager
    from aggregator.health import health_manager

    channels = catalog_manager.snapshot.unified_channels
    if category_id:
        channels = [c for c in channels if c.category_id == category_id]
    if q:
        q_lower = q.lower()
        channels = [c for c in channels if q_lower in c.name.lower()]

    total = len(channels)
    page = channels[offset:offset + limit]

    # Enrich with health scores per source
    enriched = []
    for ch in page:
        sources_data = []
        for src in ch.sources:
            score = health_manager.get_score(src.provider_id, src.stream_id)
            sources_data.append({
                "provider_id": src.provider_id,
                "stream_id": src.stream_id,
                "priority": src.priority,
                "health_score": score,
            })
        sources_data.sort(key=lambda s: (-s["health_score"], s["priority"]))
        enriched.append({
            "unified_id": ch.unified_id,
            "name": ch.name,
            "epg_channel_id": ch.epg_channel_id or "",
            "category_id": ch.category_id or "",
            "sources": sources_data,
            "sources_count": len(sources_data),
        })

    return templates.TemplateResponse(request, "channels.html", {
        "current_page": "channels",
        "admin_username": request.session.get("admin_username", ""),
        "channels": enriched,
        "categories": catalog_manager.list_live_categories(),
        "total": total,
        "limit": limit,
        "offset": offset,
        "current_category": category_id or "",
        "current_query": q or "",
    })


# =============================================================================
# Stream health monitor panel
# =============================================================================
@router.get("/health-panel", response_class=HTMLResponse)
async def health_panel(request: Request, limit: int = 50):
    """Stream health monitor — failover log + health scores + cooldowns."""
    require_auth(request)
    import time as _time

    from aggregator.failover import failover_log, source_cooldown
    from aggregator.health import health_manager

    events = [
        {
            "timestamp": ev.timestamp.isoformat(),
            "channel_name": ev.channel_name,
            "from_provider": ev.from_provider or "-",
            "to_provider": ev.to_provider or "-",
            "reason": ev.reason.value,
            "detail": ev.detail,
        }
        for ev in failover_log.recent(limit=limit)
    ]

    # Prune expired cooldowns
    source_cooldown.active_count()
    now = _time.monotonic()
    cooldowns = []
    for (pid, sid), entry in source_cooldown._entries.items():
        cooldowns.append({
            "provider_id": pid,
            "stream_id": sid,
            "reason": entry.reason.value,
            "expires_in_seconds": max(0, int(entry.expires_at - now)),
            "detail": entry.detail,
        })

    return templates.TemplateResponse(request, "health.html", {
        "current_page": "health",
        "admin_username": request.session.get("admin_username", ""),
        "events": events,
        "cooldowns": cooldowns,
        "health_snapshot": health_manager.get_health_snapshot(),
    })


# =============================================================================
# VOD library panel
# =============================================================================
@router.get("/vod-panel", response_class=HTMLResponse)
async def vod_panel(
    request: Request,
    q: str | None = None,
    year: str | None = None,
    genre: str | None = None,
    limit: int = 50,
    offset: int = 0,
):
    """VOD library browser."""
    require_auth(request)
    from aggregator.catalog import catalog_manager
    from aggregator.health import health_manager

    # Normalise year: drop literal "None" / empty strings
    year_int: int | None = None
    if year and year.strip().lower() not in ("none", "null", ""):
        try:
            year_int = int(year)
        except ValueError:
            year_int = None

    result = catalog_manager.search_vod(
        query=q, year=year_int, genre=genre,
        limit=limit, offset=offset,
    )

    # Enrich with health scores
    enriched = []
    for vod in result["items"]:
        sources_data = []
        for src in vod.sources:
            score = health_manager.get_score(src.provider_id, src.vod_id)
            sources_data.append({
                "provider_id": src.provider_id,
                "vod_id": src.vod_id,
                "priority": src.priority,
                "health_score": score,
            })
        enriched.append({
            "unified_id": vod.unified_id,
            "name": vod.name,
            "year": vod.year,
            "genre": vod.genre or "",
            "rating": vod.rating,
            "poster": vod.poster or "",
            "sources": sources_data,
            "sources_count": len(sources_data),
        })

    return templates.TemplateResponse(request, "vod.html", {
        "current_page": "vod",
        "admin_username": request.session.get("admin_username", ""),
        "vods": enriched,
        "years": catalog_manager.list_vod_years(),
        "genres": catalog_manager.list_vod_genres(),
        "total": result["total"],
        "limit": limit,
        "offset": offset,
        "current_query": q or "",
        "current_year": year_int,
        "current_genre": genre or "",
    })


# =============================================================================
# EPG manager panel
# =============================================================================
@router.get("/epg-panel", response_class=HTMLResponse)
async def epg_panel(request: Request):
    """EPG manager — sources, status, force refresh."""
    require_auth(request)
    from aggregator.epg import epg_manager
    return templates.TemplateResponse(request, "epg.html", {
        "current_page": "epg",
        "admin_username": request.session.get("admin_username", ""),
        "epg_status": epg_manager.get_status(),
    })


# =============================================================================
# Settings panel
# =============================================================================
@router.get("/settings-panel", response_class=HTMLResponse)
async def settings_panel(request: Request):
    """Settings — failover thresholds, fuzzy match, proxy creds, etc."""
    require_auth(request)
    return templates.TemplateResponse(request, "settings.html", {
        "current_page": "settings",
        "admin_username": request.session.get("admin_username", ""),
        "settings": settings,
    })
