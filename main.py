"""ProxyStream — FastAPI application entrypoint.

Phase 1 scope:
  - App factory + lifespan (DB init, Redis ping, shutdown cleanup)
  - structlog JSON logging configured
  - Session middleware for admin auth
  - Health/readiness endpoints
  - Stub routers mounted for /player_api.php (Xtream), /get.php (M3U),
    /stalker_portal/ (Stalker), /admin/ — these return 501 Not Implemented
    in Phase 1 and are filled in by later phases.

Run with:
    uv run uvicorn main:app --host 0.0.0.0 --port 8080 --reload
"""
from __future__ import annotations

import logging
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import structlog
from fastapi import Body, Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.middleware.sessions import SessionMiddleware

from config import settings


# --- structlog setup ------------------------------------------------------
def configure_logging(level: str) -> None:
    """Configure structlog to emit JSON logs to stdout.

    Uses contextvars for request-scoped fields (request_id, channel, provider).
    """
    log_level = getattr(logging, level.upper(), logging.INFO)

    timestamper = structlog.processors.TimeStamper(fmt="iso", utc=True)

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.StackInfoRenderer(),
            timestamper,
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )

    # Bridge stdlib logging (uvicorn, sqlalchemy, etc.) into structlog.
    # We replace the root logger's handlers with a ProcessorFormatter that
    # pipes through the same JSON renderer as structlog.
    formatter = structlog.stdlib.ProcessorFormatter(
        processor=structlog.processors.JSONRenderer(),
        foreign_pre_chain=[
            structlog.stdlib.add_log_level,
            timestamper,
        ],
    )
    root_handler = logging.StreamHandler(sys.stdout)
    root_handler.setFormatter(formatter)
    logging.basicConfig(level=log_level, handlers=[root_handler], force=True)
    for noisy in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logging.getLogger(noisy).handlers = [root_handler]


log = structlog.get_logger("proxystream")


# --- Lifespan -------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Startup + shutdown hooks."""
    configure_logging(settings.log_level)
    log.info("proxystream.starting", listen=f"{settings.listen_host}:{settings.listen_port}")

    # --- DB ---
    try:
        from db import init_db
        await init_db()
        log.info("db.ready", url=settings.effective_database_url)
    except Exception as e:
        log.error("db.init_failed", error=str(e), exc_info=True)
        # Don't crash — admin panel can still show diagnostics
        app.state.db_ok = False
    else:
        app.state.db_ok = True

    # --- Redis (optional) ---
    app.state.redis = None
    if settings.redis_enabled and settings.redis_url:
        try:
            import redis.asyncio as aioredis
            r = aioredis.from_url(settings.redis_url, decode_responses=False)
            await r.ping()
            app.state.redis = r
            log.info("redis.ready", url=settings.redis_url)
        except Exception as e:
            log.warning("redis.unavailable", error=str(e),
                        fallback=settings.redis_fallback_to_memory)
            if not settings.redis_fallback_to_memory:
                raise

    # --- Providers (Phase 2) ---
    from providers.registry import provider_registry
    try:
        await provider_registry.load()
        app.state.providers_ok = True
        # Best-effort: authenticate all providers in parallel. Failures are
        # logged but don't block startup — admin panel can retry later.
        if len(provider_registry) > 0:
            auth_results = await provider_registry.authenticate_all()
            log.info("providers.authenticated",
                      ok=sum(1 for v in auth_results.values() if v),
                      failed=sum(1 for v in auth_results.values() if not v),
                      total=len(auth_results))
        else:
            log.info("providers.none_configured",
                      hint="edit config/providers.yaml and restart")
    except Exception as e:
        log.error("providers.load_failed", error=str(e), exc_info=True)
        app.state.providers_ok = False

    # --- Catalog (Phase 3) ---
    from aggregator.catalog import catalog_manager
    try:
        # Initial refresh synchronously so first requests have data
        await catalog_manager.refresh_now()
        # Then periodic background refresh
        await catalog_manager.start_background_refresh()
        app.state.catalog_ok = True
    except Exception as e:
        log.error("catalog.init_failed", error=str(e), exc_info=True)
        app.state.catalog_ok = False

    # --- Health scoring (Phase 6) ---
    from aggregator.health import health_manager
    try:
        health_manager.start_background_recovery()
        app.state.health_ok = True
    except Exception as e:
        log.error("health.init_failed", error=str(e), exc_info=True)
        app.state.health_ok = False

    # --- Provider auto-evaluation (auto-disable unhealthy providers) ---
    from providers.registry import provider_registry as _pr_registry
    try:
        await _pr_registry.start_auto_evaluation()
        app.state.provider_eval_ok = True
    except Exception as e:
        log.error("providers.evaluation_init_failed", error=str(e), exc_info=True)
        app.state.provider_eval_ok = False

    # --- EPG (Phase 8) ---
    from aggregator.epg import epg_manager
    try:
        await epg_manager.start_background_refresh()
        app.state.epg_ok = True
    except Exception as e:
        log.error("epg.init_failed", error=str(e), exc_info=True)
        app.state.epg_ok = False

    log.info("proxystream.ready")
    yield

    # --- Shutdown ---
    await epg_manager.stop_background_refresh()
    log.info("epg.stopped")
    await health_manager.stop_background_recovery()
    log.info("health.stopped")
    await _pr_registry.stop_auto_evaluation()
    log.info("providers.evaluation_stopped")
    await catalog_manager.stop_background_refresh()
    log.info("catalog.stopped")
    from providers.registry import provider_registry as _pr
    await _pr.close()
    log.info("providers.closed")
    if app.state.redis is not None:
        await app.state.redis.close()
        log.info("redis.closed")
    from db import close_db
    await close_db()
    log.info("proxystream.stopped")


# --- App factory ----------------------------------------------------------
def _vod_to_admin_dict(vod) -> dict:
    """Serialize a UnifiedVod for the admin VOD browser."""
    return {
        "unified_id": vod.unified_id,
        "name": vod.name,
        "year": vod.year,
        "genre": vod.genre,
        "rating": vod.rating,
        "poster": vod.poster,
        "category_id": vod.category_id,
        "container_extension": vod.container_extension,
        "sources": [
            {
                "provider_id": s.provider_id,
                "vod_id": s.vod_id,
                "priority": s.priority,
                "weight": s.weight,
                "container_extension": s.container_extension,
                "original_name": s.original_name,
            }
            for s in vod.sources
        ],
        "sources_count": len(vod.sources),
    }


def _series_to_admin_dict(series) -> dict:
    """Serialize a UnifiedSeries for the admin series browser."""
    return {
        "unified_id": series.unified_id,
        "name": series.name,
        "cover": series.cover,
        "plot": series.plot,
        "genre": series.genre,
        "cast": series.cast,
        "director": series.director,
        "rating": series.rating,
        "category_id": series.category_id,
        "sources": [
            {
                "provider_id": s.provider_id,
                "series_id": s.series_id,
                "priority": s.priority,
                "weight": s.weight,
                "cover": s.cover,
                "original_name": s.original_name,
            }
            for s in series.sources
        ],
        "sources_count": len(series.sources),
    }


def create_app() -> FastAPI:
    app = FastAPI(
        title="ProxyStream",
        description="IPTV aggregator proxy — Xtream + M3U + Stalker behind one endpoint.",
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    # --- Middleware ---
    app.add_middleware(
        SessionMiddleware,
        secret_key=settings.session_secret,
        max_age=settings.session_max_age_seconds,
        same_site="lax",
        https_only=False,  # reverse proxy terminates TLS
    )
    # Compress large responses (playlists, channel lists) for slow devices.
    # Anything over 1MB gets gzipped automatically — OTT Navigator, SFVIP,
    # and Android TV benefit hugely (50MB → ~5MB).
    from starlette.middleware.gzip import GZipMiddleware
    app.add_middleware(GZipMiddleware, minimum_size=102400)  # 100KB+
    if settings.behind_proxy:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_methods=["*"],
            allow_headers=["*"],
            allow_credentials=False,
        )

    # --- Request-scoped logging context ---
    @app.middleware("http")
    async def request_context(request: Request, call_next):
        import uuid as _uuid
        request_id = request.headers.get("x-request-id") or str(_uuid.uuid4())[:8]
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(
            request_id=request_id,
            method=request.method,
            path=request.url.path,
        )
        response = await call_next(request)
        structlog.contextvars.bind_contextvars(status_code=response.status_code)
        log.info("http.request")
        response.headers["x-request-id"] = request_id
        return response

    # --- Health endpoints (always available) ---
    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/ready")
    async def ready(request: Request) -> JSONResponse:
        """Readiness probe — checks DB + Redis + providers."""
        checks: dict[str, str] = {}
        ok = True
        if getattr(request.app.state, "db_ok", False):
            checks["db"] = "ok"
        else:
            checks["db"] = "fail"
            ok = False
        if settings.redis_enabled:
            checks["redis"] = "ok" if request.app.state.redis is not None else "degraded"
        # Providers: report loaded count. We don't fail readiness on a single
        # bad provider — the proxy can still serve from healthy ones.
        try:
            from providers.registry import provider_registry
            checks["providers"] = f"{len(provider_registry)} loaded"
        except Exception:
            checks["providers"] = "not_loaded"
        checks["version"] = "0.1.0"
        return JSONResponse(
            status_code=200 if ok else 503,
            content={"ready": ok, "checks": checks},
        )

    @app.get("/")
    async def root() -> dict:
        return {
            "name": "ProxyStream",
            "version": "0.1.0",
            "endpoints": {
                "health": "/health",
                "ready": "/ready",
                "docs": "/docs",
                "admin": "/admin/",
                "xtream_api": "/player_api.php",
                "m3u": "/get.php or /playlist.m3u",
                "stalker": "/stalker_portal/",
            },
        }

    # --- Mount stub routers (filled in by later phases) ---
    _mount_stub_routers(app)

    return app


def _mount_stub_routers(app: FastAPI) -> None:
    """Mount routers. Xtream API (Phase 3) is real; others remain stubs."""
    from fastapi import APIRouter
    from fastapi.responses import JSONResponse

    def stub(name: str) -> JSONResponse:
        return JSONResponse(
            status_code=501,
            content={"error": "not_implemented", "module": name,
                     "phase": "pending"},
        )

    # Xtream Codes API emulation (Phase 3 — REAL)
    from api.xtream_api import router as xtream_router
    app.include_router(xtream_router)
    log.info("router.mounted", name="xtream", routes=[
        "/player_api.php", "/live/{u}/{p}/{id}.{ext}",
        "/movie/{u}/{p}/{id}.{ext}", "/series/{u}/{p}/{id}.{ext}",
    ])

    # M3U playlist output (Phase 7 — REAL)
    from api.m3u_api import router as m3u_router
    app.include_router(m3u_router)
    log.info("router.mounted", name="m3u", routes=["/get.php", "/playlist.m3u"])

    # Stalker Portal emulation (Phase 7 — REAL)
    from api.stalker_api import portal_router
    from api.stalker_api import router as stalker_router
    app.include_router(stalker_router)
    app.include_router(portal_router)
    log.info("router.mounted", name="stalker", routes=[
        "/stalker_portal/server/load.php", "/portal/server/load.php",
    ])

    # EPG (Phase 8 — REAL)
    from api.epg_api import router as epg_router
    app.include_router(epg_router)
    log.info("router.mounted", name="epg", routes=["/epg.xml", "/xmltv"])

    # Admin dashboard (Phase 10 — REAL)
    # Mount static files for CSS/JS
    from pathlib import Path as _Path

    from fastapi.staticfiles import StaticFiles
    admin_static_dir = _Path(__file__).parent / "admin" / "static"
    app.mount("/admin/static", StaticFiles(directory=str(admin_static_dir)), name="admin-static")

    # Include the admin HTML routes (login, dashboard, panels)
    from admin.routes import router as admin_html_router
    app.include_router(admin_html_router)
    log.info("router.mounted", name="admin-html", routes=[
        "/admin/login", "/admin/", "/admin/providers-panel",
        "/admin/channels-panel", "/admin/health-panel",
        "/admin/vod-panel", "/admin/epg-panel", "/admin/settings-panel",
    ])

    # JSON API endpoints used by HTMX calls (same paths as prior phases,
    # now with auth required for Phase 10)
    from admin.auth import require_auth as _require_auth
    admin = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(_require_auth)])

    @admin.get("/providers")
    async def admin_providers():
        from providers.registry import provider_registry
        from aggregator.health import health_manager
        disabled_info = provider_registry.get_disabled_info()
        out = []
        for p in provider_registry.all():
            health = health_manager.get_provider_health_rating(p.provider_id)
            out.append({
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
        return {"providers": out, "count": len(out)}

    @admin.post("/providers/{provider_id}/disable")
    async def admin_provider_disable(provider_id: str):
        """Manually disable a provider."""
        from providers.registry import provider_registry
        if not provider_registry.disable(provider_id, manual=True):
            return JSONResponse(status_code=404, content={"error": "not_found"})
        return {"status": "disabled", "provider_id": provider_id}

    @admin.post("/providers/{provider_id}/enable")
    async def admin_provider_enable(provider_id: str):
        """Re-enable a disabled provider."""
        from providers.registry import provider_registry
        if not provider_registry.enable(provider_id):
            return JSONResponse(status_code=404, content={"error": "not_found"})
        return {"status": "enabled", "provider_id": provider_id}

    @admin.get("/providers/health")
    async def admin_providers_health():
        """Get health ratings for all providers."""
        from providers.registry import provider_registry
        from aggregator.health import health_manager
        out = []
        for p in provider_registry.all():
            health = health_manager.get_provider_health_rating(p.provider_id)
            health["disabled"] = provider_registry.is_disabled(p.provider_id)
            out.append(health)
        return {"provider_health": out}

    @admin.post("/providers/evaluate")
    async def admin_providers_evaluate():
        """Force-run provider health evaluation."""
        from providers.registry import provider_registry
        actions = await provider_registry.evaluate_and_disable()
        return {"actions_taken": actions, "count": len(actions)}

    @admin.post("/providers/reload-scraped")
    async def admin_providers_reload_scraped():
        """Reload scraped providers from providers_scraped.yaml."""
        from providers.registry import provider_registry
        count = await provider_registry.reload_scraped()
        return {"status": f"{count} scraped providers reloaded", "count": count}

    @admin.get("/providers/scraped-status")
    async def admin_providers_scraped_status():
        """Show how many scraped providers are active."""
        from providers.registry import provider_registry
        scraped = [p for p in provider_registry.all() if p.provider_id.startswith("tg_") or p.provider_id.startswith("tgx_")]
        return {
            "count": len(scraped),
            "providers": [{"id": p.provider_id, "name": p.display_name, "type": p.provider_type} for p in scraped],
        }

    @admin.post("/providers/reload")
    async def admin_providers_reload():
        """Reload providers from YAML."""
        from providers.registry import provider_registry
        await provider_registry.reload()
        return {"status": "reloaded", "count": len(provider_registry)}

    @admin.get("/providers/{provider_id}/test")
    async def admin_provider_test(provider_id: str):
        """Test connection to a specific provider."""
        from providers.registry import provider_registry
        p = provider_registry.get(provider_id)
        if p is None:
            return JSONResponse(status_code=404, content={"error": "not_found"})
        status = await p.test_connection()
        return {
            "provider_id": provider_id,
            "online": status.online,
            "auth_ok": status.auth_ok,
            "last_error": status.last_error,
            "last_checked": status.last_checked.isoformat() if status.last_checked else None,
        }

    # ------------------------------------------------------------------
    # Provider CRUD (persist to YAML + reload registry)
    # ------------------------------------------------------------------
    import yaml as _yaml
    import aiofiles as _aiofiles

    async def _read_providers_yaml() -> dict:
        path = settings.providers_config_path
        if not path.exists():
            return {"providers": []}
        async with _aiofiles.open(path, encoding="utf-8") as f:
            content = await f.read()
        return _yaml.safe_load(content) or {"providers": []}

    async def _write_providers_yaml(data: dict) -> None:
        path = settings.providers_config_path
        path.parent.mkdir(parents=True, exist_ok=True)
        async with _aiofiles.open(path, "w", encoding="utf-8") as f:
            await f.write(
                _yaml.safe_dump(data, default_flow_style=False, sort_keys=False, allow_unicode=True)
            )

    @admin.post("/providers")
    async def admin_create_provider(data: dict = Body(...)):
        """Create a new provider, persist to YAML, and reload registry."""
        from providers.config import (
            M3UProviderConfig,
            StalkerProviderConfig,
            XtreamProviderConfig,
        )
        from providers.registry import provider_registry

        ptype = data.get("type")
        try:
            if ptype == "xtream":
                cfg = XtreamProviderConfig.model_validate(data)
            elif ptype == "m3u":
                cfg = M3UProviderConfig.model_validate(data)
            elif ptype == "stalker":
                cfg = StalkerProviderConfig.model_validate(data)
            else:
                return JSONResponse(status_code=400, content={"error": f"invalid provider type: {ptype}"})
        except Exception as e:
            return JSONResponse(status_code=400, content={"error": f"validation failed: {e}"})

        raw = await _read_providers_yaml()
        providers = raw.get("providers") or []

        # Check duplicate id
        if any(p.get("id") == cfg.id for p in providers):
            return JSONResponse(status_code=409, content={"error": f"provider id '{cfg.id}' already exists"})

        providers.append(cfg.model_dump(mode="json", exclude_none=True))
        raw["providers"] = providers
        await _write_providers_yaml(raw)
        await provider_registry.reload()
        return {"status": "created", "provider_id": cfg.id}

    @admin.put("/providers/{provider_id}")
    async def admin_update_provider(provider_id: str, data: dict = Body(...)):
        """Update an existing provider, persist to YAML, and reload registry."""
        from providers.config import (
            M3UProviderConfig,
            StalkerProviderConfig,
            XtreamProviderConfig,
        )
        from providers.registry import provider_registry

        ptype = data.get("type")
        try:
            if ptype == "xtream":
                cfg = XtreamProviderConfig.model_validate(data)
            elif ptype == "m3u":
                cfg = M3UProviderConfig.model_validate(data)
            elif ptype == "stalker":
                cfg = StalkerProviderConfig.model_validate(data)
            else:
                return JSONResponse(status_code=400, content={"error": f"invalid provider type: {ptype}"})
        except Exception as e:
            return JSONResponse(status_code=400, content={"error": f"validation failed: {e}"})

        raw = await _read_providers_yaml()
        providers = raw.get("providers") or []

        idx = next((i for i, p in enumerate(providers) if p.get("id") == provider_id), None)
        if idx is None:
            return JSONResponse(status_code=404, content={"error": "provider not found"})

        # preserve id if user omitted it, but data should contain it
        providers[idx] = cfg.model_dump(mode="json", exclude_none=True)
        raw["providers"] = providers
        await _write_providers_yaml(raw)
        await provider_registry.reload()
        return {"status": "updated", "provider_id": provider_id}

    @admin.delete("/providers/{provider_id}")
    async def admin_delete_provider(provider_id: str):
        """Delete a provider, persist to YAML, and reload registry."""
        from providers.registry import provider_registry

        raw = await _read_providers_yaml()
        providers = raw.get("providers") or []
        new_providers = [p for p in providers if p.get("id") != provider_id]
        if len(new_providers) == len(providers):
            return JSONResponse(status_code=404, content={"error": "provider not found"})
        raw["providers"] = new_providers
        await _write_providers_yaml(raw)
        await provider_registry.reload()
        return {"status": "deleted", "provider_id": provider_id}

    # Phase 5: failover log + cooldown status endpoints
    @admin.get("/failover-log")
    async def admin_failover_log(limit: int = 50):
        from aggregator.failover import failover_log, source_cooldown
        events = [
            {
                "timestamp": ev.timestamp.isoformat(),
                "channel_id": ev.channel_id,
                "channel_name": ev.channel_name,
                "from_provider": ev.from_provider,
                "to_provider": ev.to_provider,
                "reason": ev.reason.value,
                "detail": ev.detail,
            }
            for ev in failover_log.recent(limit=limit)
        ]
        return {
            "events": events,
            "total_logged": len(failover_log),
            "active_cooldowns": source_cooldown.active_count(),
        }

    @admin.get("/cooldowns")
    async def admin_cooldowns():
        import time as _time

        from aggregator.failover import source_cooldown
        # Prune expired entries first so the count is accurate
        source_cooldown.active_count()
        now = _time.monotonic()
        out = []
        for (pid, sid), entry in source_cooldown._entries.items():
            out.append({
                "provider_id": pid,
                "stream_id": sid,
                "reason": entry.reason.value,
                "expires_in_seconds": max(0, int(entry.expires_at - now)),
                "detail": entry.detail,
            })
        return {"cooldowns": out, "count": len(out)}

    @admin.post("/cooldowns/clear")
    async def admin_clear_cooldowns():
        from aggregator.failover import source_cooldown
        cleared = source_cooldown.active_count()
        source_cooldown.clear()
        return {"cleared": cleared}

    # Phase 6: health scoring endpoints
    @admin.get("/health")
    async def admin_health():
        from aggregator.health import health_manager
        return health_manager.get_health_snapshot()

    @admin.get("/health/{provider_id}/{stream_id}")
    async def admin_health_source(provider_id: str, stream_id: str):
        from aggregator.health import health_manager
        source = health_manager.get_source(provider_id, stream_id)
        if source is None:
            return JSONResponse(
                status_code=404,
                content={"error": "no_health_data",
                         "provider_id": provider_id,
                         "stream_id": stream_id},
            )
        return source.to_dict()

    @admin.post("/health/clear")
    async def admin_clear_health():
        from aggregator.health import health_manager
        health_manager.clear()
        return {"status": "cleared"}

    @admin.post("/health/recover")
    async def admin_force_recovery():
        """Manually trigger a recovery pass — applies +5 to clean sources."""
        from aggregator.health import health_manager
        changed = health_manager.apply_recovery()
        return {"sources_changed": changed}

    # Phase 8: EPG admin endpoints
    @admin.get("/epg")
    async def admin_epg_status():
        from aggregator.epg import epg_manager
        return epg_manager.get_status()

    @admin.post("/epg/refresh")
    async def admin_epg_refresh():
        """Force an EPG refresh from all sources."""
        from aggregator.epg import epg_manager
        snap = await epg_manager.refresh_now()
        return {
            "status": "refreshed",
            "channels": snap.total_channels(),
            "programmes": snap.total_programmes(),
            "sources_ok": len(snap.sources_fetched),
            "sources_failed": len(snap.sources_failed),
            "failed_details": snap.sources_failed,
        }

    @admin.post("/epg/sources")
    async def admin_epg_add_source(url: str):
        """Add an EPG source URL at runtime."""
        from config import settings
        if url not in settings.epg_source_urls:
            settings.epg_source_urls.append(url)
        return {"sources": list(settings.epg_source_urls)}

    @admin.delete("/epg/sources")
    async def admin_epg_remove_source(url: str):
        """Remove an EPG source URL."""
        from config import settings
        if url in settings.epg_source_urls:
            settings.epg_source_urls.remove(url)
        return {"sources": list(settings.epg_source_urls)}

    # Phase 9: VOD + Series admin browser endpoints
    @admin.get("/vod")
    async def admin_vod_list(
        q: str | None = None,
        category_id: str | None = None,
        year: int | None = None,
        genre: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ):
        """Browse + search the unified VOD library."""
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_vod(
            query=q,
            category_id=category_id,
            year=year,
            genre=genre,
            limit=limit,
            offset=offset,
        )
        return {
            "items": [_vod_to_admin_dict(v) for v in result["items"]],
            "total": result["total"],
            "limit": result["limit"],
            "offset": result["offset"],
        }

    @admin.get("/vod/{vod_id}")
    async def admin_vod_detail(vod_id: str):
        """Get VOD detail with all provider sources."""
        from aggregator.catalog import catalog_manager
        vod = catalog_manager.find_vod(vod_id)
        if vod is None:
            return JSONResponse(status_code=404, content={"error": "not_found"})
        d = _vod_to_admin_dict(vod)
        # Also fetch extended info from the best provider
        info = await catalog_manager.get_vod_info(vod_id)
        if info:
            d["extended_info"] = {
                "plot": info.plot,
                "cast": info.cast,
                "director": info.director,
                "duration": info.duration,
                "youtube_trailer": info.youtube_trailer,
                "tmdb_id": info.tmdb_id,
                "backdrop_path": info.backdrop_path,
            }
        return d

    @admin.get("/vod-years")
    async def admin_vod_years():
        """List all distinct years in the VOD library (for filter dropdown)."""
        from aggregator.catalog import catalog_manager
        return {"years": catalog_manager.list_vod_years()}

    @admin.get("/vod-genres")
    async def admin_vod_genres():
        """List all distinct genres in the VOD library (for filter dropdown)."""
        from aggregator.catalog import catalog_manager
        return {"genres": catalog_manager.list_vod_genres()}

    @admin.get("/series")
    async def admin_series_list(
        q: str | None = None,
        category_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ):
        """Browse + search the unified series library."""
        from aggregator.catalog import catalog_manager
        result = catalog_manager.search_series(
            query=q,
            category_id=category_id,
            limit=limit,
            offset=offset,
        )
        return {
            "items": [_series_to_admin_dict(s) for s in result["items"]],
            "total": result["total"],
            "limit": result["limit"],
            "offset": result["offset"],
        }

    @admin.get("/series/{series_id}")
    async def admin_series_detail(series_id: str):
        """Get series detail with seasons + episodes."""
        from aggregator.catalog import catalog_manager
        series = catalog_manager.find_series(series_id)
        if series is None:
            return JSONResponse(status_code=404, content={"error": "not_found"})
        d = _series_to_admin_dict(series)
        # Fetch extended info (seasons + episodes)
        info = await catalog_manager.get_series_info(series_id)
        if info:
            d["seasons"] = [
                {
                    "season_number": s.season_number,
                    "episodes": [
                        {
                            "episode_id": e.episode_id,
                            "title": e.title,
                            "episode_num": e.episode_num,
                            "container_extension": e.container_extension,
                            "plot": e.plot,
                        }
                        for e in s.episodes
                    ],
                }
                for s in info.seasons
            ]
            d["episode_count"] = info.episode_count
        return d

    app.include_router(admin)


# --- Module-level app for `uvicorn main:app` ------------------------------
app = create_app()


def run() -> None:
    """CLI entry point: `python main.py` or `uv run python main.py`."""
    import signal
    import uvicorn

    # On Windows, ensure Ctrl+C is handled properly by uvicorn
    def _handle_sigint(sig, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, _handle_sigint)

    try:
        uvicorn.run(
            "main:app",
            host=settings.listen_host,
            port=settings.listen_port,
            workers=settings.workers,
            reload=settings.reload,
            log_level=settings.log_level,
            ssl_certfile=settings.ssl_cert,
            ssl_keyfile=settings.ssl_key,
        )
    except KeyboardInterrupt:
        log.info("proxystream.interrupted")


if __name__ == "__main__":
    run()
