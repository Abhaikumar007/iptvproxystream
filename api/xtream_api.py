"""Xtream Codes API emulation (inbound).

This is what TiviMate, IPTV Smarters, OTT Navigator, VLC, and Kodi connect
to. They expect a server that responds to /player_api.php with Xtream's
JSON format and serves streams at /live/{u}/{p}/{id}.{ext} etc.

Spec compliance notes:
  - Authentication: username + password query params (or POST form).
  - Empty action → returns {user_info, server_info} (auth check).
  - get_live_categories → [{category_id, category_name}, ...]
  - get_live_streams → [{num, name, stream_id, ...}, ...]
  - get_vod_categories, get_vod_streams, get_vod_info
  - get_series_categories, get_series, get_series_info
  - All IDs we expose are "unified" IDs (format: "provider_id:original_id")
    so the proxy can route /live/{u}/{p}/{unified_id}.ts back to the right
    provider. Phase 4 will replace these with true dedup'd unified IDs.

Stream routes (Phase 3 basic implementation — failover lands in Phase 5):
  - /live/{username}/{password}/{stream_id}.{ext}
  - /movie/{username}/{password}/{vod_id}.{ext}
  - /series/{username}/{password}/{episode_id}.{ext}
"""
from __future__ import annotations

from typing import Any

import httpx
import structlog
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from aggregator import catalog as _catalog_module
from api.xtream_auth import (
    get_server_info,
    get_user_info,
    verify_proxy_credentials,
)
from config import settings

log = structlog.get_logger("proxystream.api.xtream")


def _catalog():
    """Look up the current catalog_manager singleton at call time.

    Tests swap aggregator.catalog.catalog_manager; we read it dynamically
    so we always see the latest instance.
    """
    return _catalog_module.catalog_manager

router = APIRouter(tags=["xtream"])


# =============================================================================
# /player_api.php — main JSON API
# =============================================================================
@router.get("/player_api.php")
@router.post("/player_api.php")
async def player_api(
    request: Request,
    username: str | None = Query(None),
    password: str | None = Query(None),
    action: str | None = Query(None),
    category_id: str | None = Query(None),
    vod_id: str | None = Query(None),
    series_id: str | None = Query(None),
    stream_id: str | None = Query(None),
    search_query: str | None = Query(None),  # Phase 9: search action
    limit: int | None = Query(None),         # Phase 9: pagination
    offset: int = Query(0),                  # Phase 9: pagination
    p: str | None = Query(None),  # some clients use ?p= instead of ?password=
    u: str | None = Query(None),  # ditto
):
    """Main Xtream API dispatcher."""
    # Normalize alternate param names
    username = username or u
    password = password or p

    # Also accept POST form fields
    if request.method == "POST":
        try:
            form = await request.form()
            username = username or form.get("username")
            password = password or form.get("password")
            action = action or form.get("action")
            category_id = category_id or form.get("category_id")
            vod_id = vod_id or form.get("vod_id")
            series_id = series_id or form.get("series_id")
            stream_id = stream_id or form.get("stream_id")
        except Exception as e:  # body may not be form-encoded
            log.debug("xtream.post_form_parse_failed", error=str(e))

    # --- Auth check ---
    if not verify_proxy_credentials(username, password):
        log.info("xtream.auth_denied",
                  username=username or "",
                  action=action or "",
                  path=str(request.url.path))
        # Xtream's expected response for bad creds
        return JSONResponse({
            "user_info": {"auth": 0, "status": "Banned", "msg": "Invalid credentials"},
            "server_info": {},
        })

    # Build host string from request for server_info
    host = request.headers.get("host", f"{settings.listen_host}:{settings.listen_port}")

    # --- Dispatch ---
    if action is None or action == "":
        # Auth check / config ping
        return JSONResponse({
            "user_info": get_user_info(username or ""),
            "server_info": get_server_info(host),
        })

    try:
        result = await _dispatch_action(
            action=action,
            category_id=category_id,
            vod_id=vod_id,
            series_id=series_id,
            stream_id=stream_id,
            search_query=search_query,
            limit=limit,
            offset=offset,
        )
        return JSONResponse(result)
    except Exception as e:
        log.error("xtream.action_failed",
                   action=action, error=str(e), exc_info=True)
        # Xtream clients expect a 200 with empty list, not a 500
        return JSONResponse([] if action.startswith("get_") else {})


async def _dispatch_action(
    *,
    action: str,
    category_id: str | None = None,
    vod_id: str | None = None,
    series_id: str | None = None,
    stream_id: str | None = None,
    search_query: str | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> Any:
    """Route action to the appropriate catalog_manager call and serialize
    the canonical models back into Xtream's JSON format."""
    if action == "get_live_categories":
        cats = _catalog().list_live_categories()
        return [_live_category_to_xtream(c) for c in cats]

    if action == "get_live_streams":
        streams = _catalog().list_live_streams(category_id)
        # Slice data for memory safety (if limit sent by player), but always
        # return a flat array — OTT Navigator crashes on wrapped {"items":...} format.
        if limit and limit > 0:
            streams = streams[offset:offset + limit]
        return [_live_stream_to_xtream(s) for s in streams]

    if action == "get_vod_categories":
        cats = _catalog().list_vod_categories()
        return [_vod_category_to_xtream(c) for c in cats]

    if action == "get_vod_streams":
        vods = _catalog().list_vod_streams(category_id)
        if limit and limit > 0:
            vods = vods[offset:offset + limit]
        return [_vod_stream_to_xtream(v) for v in vods]

    if action == "get_vod_info":
        if not vod_id:
            return {}
        info = await _catalog().get_vod_info(vod_id)
        return _vod_info_to_xtream(info) if info else {}

    # Phase 9: search actions (Xtream-style extensions)
    if action == "search_vod":
        result = _catalog().search_vod(
            query=search_query,
            category_id=category_id,
            limit=limit,
            offset=offset,
        )
        return {
            "items": [_vod_stream_to_xtream(v) for v in result["items"]],
            "total": result["total"],
            "limit": result["limit"],
            "offset": result["offset"],
        }

    if action == "search_series":
        result = _catalog().search_series(
            query=search_query,
            category_id=category_id,
            limit=limit,
            offset=offset,
        )
        return {
            "items": [_series_to_xtream(s) for s in result["items"]],
            "total": result["total"],
            "limit": result["limit"],
            "offset": result["offset"],
        }

    if action == "get_vod_years":
        return _catalog().list_vod_years()

    if action == "get_vod_genres":
        return _catalog().list_vod_genres()

    if action == "get_series_categories":
        cats = _catalog().list_series_categories()
        return [_series_category_to_xtream(c) for c in cats]

    if action == "get_series":
        series = _catalog().list_series(category_id)
        return [_series_to_xtream(s) for s in series]

    if action == "get_series_info":
        if not series_id:
            return {}
        info = await _catalog().get_series_info(series_id)
        return _series_info_to_xtream(info) if info else {}

    # Unknown action
    log.warning("xtream.unknown_action", action=action)
    return []


# =============================================================================
# Serialization helpers (unified model → Xtream JSON dict)
# =============================================================================
def _live_category_to_xtream(c) -> dict:
    # UnifiedCategory has unified_id + name + sources dict
    return {
        "category_id": c.unified_id,
        "category_name": c.name,
        "parent_id": 0,
    }


def _live_stream_to_xtream(s) -> dict:
    # s is a UnifiedChannel
    # stream_id must be numeric — Xtream clients (OTT Navigator, TiviMate)
    # expect integer values and silently drop non-numeric entries.
    # However, in JSON, returning it as a string is more compatible with
    # strict clients like SFVIP that expect string IDs.
    return {
        "num": 0,
        "name": s.name,
        "stream_type": "live",
        "stream_id": s.unified_id,
        "stream_icon": s.logo or "",
        "epg_channel_id": s.epg_channel_id or "",
        "category_id": s.category_id or "0",
        "tv_archive": 1 if s.has_archive else 0,
        "tv_archive_duration": s.archive_duration or 0,
        "direct_source": "",
        "custom_sid": "",
        "added": "",
    }


def _vod_category_to_xtream(c) -> dict:
    return {
        "category_id": c.unified_id,
        "category_name": c.name,
        "parent_id": 0,
    }


def _vod_stream_to_xtream(v) -> dict:
    # v is a UnifiedVod
    # SFVIP and some other players expect direct_source to be a string (empty
    # when not a direct source) and custom_sid / tv_archive to be present.
    # stream_id as string is more compatible with strict clients.
    return {
        "num": 0,
        "name": v.name,
        "stream_type": "movie",
        "stream_id": v.unified_id,
        "stream_icon": v.poster or "",
        "rating": str(v.rating) if v.rating is not None else "0",
        "rating_5based": float(v.rating) / 2.0 if v.rating is not None else 0.0,
        "category_id": v.category_id or "0",
        "container_extension": v.container_extension,
        "direct_source": "",
        "custom_sid": "",
        "tv_archive": 0,
        "added": "",
        "year": v.year or "",
    }


def _vod_info_to_xtream(info) -> dict:
    # Build the info block with all available metadata
    info_block = {
        "plot": info.plot or "",
        "genre": info.genre or "",
        "cast": info.cast or "",
        "director": info.director or "",
        "rating": str(info.rating) if info.rating is not None else "0",
        "duration": info.duration or "",
        "releasedate": str(info.year) if info.year else "",
        "youtube_trailer": info.youtube_trailer or "",
        "tmdb_id": info.tmdb_id or "",
    }
    # Add backdrop_path if available (used by some players for background art)
    if hasattr(info, "backdrop_path") and info.backdrop_path:
        info_block["backdrop_path"] = info.backdrop_path
    return {
        "name": info.name,
        "category_id": info.category_id or "0",
        "stream_id": info.vod_id,  # stream_id links back to the VOD listing
        "info": info_block,
        "movie_image": info.poster or "",
        "container_extension": info.container_extension,
        "direct_source": 1 if info.direct_source else 0,
    }


def _series_category_to_xtream(c) -> dict:
    return {
        "category_id": c.unified_id,
        "category_name": c.name,
        "parent_id": 0,
    }


def _series_to_xtream(s) -> dict:
    # s is a UnifiedSeries
    return {
        "num": 0,
        "name": s.name,
        "series_id": s.unified_id,
        "cover": s.cover or "",
        "plot": s.plot or "",
        "genre": s.genre or "",
        "cast": s.cast or "",
        "director": s.director or "",
        "category_id": s.category_id or "0",
        "rating": str(s.rating) if s.rating is not None else "0",
        "release_date": "",
        "last_modified": "",
        "custom_sid": "",
        "direct_source": "",
    }


def _series_info_to_xtream(info) -> dict:
    # Xtream returns seasons as {"1": [episode, ...], "2": [...]}
    seasons_dict: dict[str, list[dict]] = {}
    for season in info.seasons:
        key = str(season.season_number)
        seasons_dict[key] = [_episode_to_xtream(ep) for ep in season.episodes]
    return {
        "name": info.name,
        "category_id": info.category_id or "0",
        "cover": info.cover or "",
        "info": {
            "plot": info.plot or "",
            "genre": info.genre or "",
            "cast": info.cast or "",
            "director": info.director or "",
            "rating": str(info.rating) if info.rating is not None else "0",
            "release_date": info.release_date or "",
        },
        "seasons": seasons_dict,
        "cast": info.cast or "",
    }


def _episode_to_xtream(ep) -> dict:
    return {
        "id": ep.episode_id,
        "title": ep.title,
        "episode_num": ep.episode_num,
        "season": ep.season,
        "container_extension": ep.container_extension,
        "direct_source": 1 if ep.direct_source else 0,
        "info": {
            "plot": ep.plot or "",
            "duration": ep.duration or "",
            "rating": str(ep.rating) if ep.rating is not None else "0",
            "movie_image": ep.movie_image or "",
        },
    }


# =============================================================================
# Stream proxy with failover (Phase 5)
# =============================================================================
def _streaming_response_with_failover(
    channel,
    ext: str,
    content_type: str,
) -> StreamingResponse:
    """Build a StreamingResponse that proxies the channel with failover.

    Uses StreamFailoverManager to try sources in priority order. On failure
    (HTTP 4xx/5xx, timeout, stall), switches to the next source transparently.
    For HLS (.m3u8) streams, injects #EXT-X-DISCONTINUITY on source switch.
    """
    from aggregator.failover import StreamFailoverManager

    mgr = StreamFailoverManager(channel, ext=ext)
    is_hls = mgr.is_hls

    async def _generator():
        previous_provider = None
        async for chunk in mgr.stream():
            # If we've switched providers mid-stream and this is HLS,
            # inject a discontinuity tag before the new provider's bytes.
            current_provider = mgr.attempted_sources[-1] if mgr.attempted_sources else None
            if (
                is_hls
                and settings.inject_hls_discontinuity
                and previous_provider is not None
                and current_provider != previous_provider
            ):
                from aggregator.failover import make_hls_discontinuity_tag
                yield make_hls_discontinuity_tag()
            previous_provider = current_provider
            yield chunk

    return StreamingResponse(
        _generator(),
        media_type=content_type,
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Connection": "keep-alive",
        },
    )


@router.get("/live/{username}/{password}/{stream_id}.{ext}")
async def live_stream(
    request: Request,
    username: str,
    password: str,
    stream_id: str,
    ext: str,
):
    if not verify_proxy_credentials(username, password):
        raise HTTPException(status_code=403, detail="Invalid credentials")

    channel = _catalog().find_live_stream(stream_id)
    if channel is None:
        log.info("stream.live_not_found",
                  stream_id=stream_id, ext=ext)
        raise HTTPException(status_code=404, detail="Stream not found")

    if not channel.sources:
        raise HTTPException(status_code=503, detail="No available source for this channel")

    log.info("stream.live_request",
              unified_id=stream_id,
              name=channel.name,
              sources_count=len(channel.sources),
              ext=ext)

    content_type = {
        "ts": "video/mp2t",
        "m3u8": "application/vnd.apple.mpegurl",
        "mp4": "video/mp4",
        "flv": "video/x-flv",
    }.get(ext.lower(), "video/mp2t")

    return _streaming_response_with_failover(channel, ext, content_type)


@router.get("/movie/{username}/{password}/{vod_id}.{ext}")
async def movie_stream(
    request: Request,
    username: str,
    password: str,
    vod_id: str,
    ext: str,
):
    if not verify_proxy_credentials(username, password):
        raise HTTPException(status_code=403, detail="Invalid credentials")

    vod = _catalog().find_vod(vod_id)
    if vod is None:
        raise HTTPException(status_code=404, detail="VOD not found")

    if not vod.sources:
        raise HTTPException(status_code=503, detail="No available source for this VOD")

    log.info("stream.movie_request",
              unified_id=vod_id,
              name=vod.name,
              sources_count=len(vod.sources),
              ext=ext)

    content_type = {
        "mp4": "video/mp4",
        "mkv": "video/x-matroska",
        "avi": "video/x-msvideo",
        "m3u8": "application/vnd.apple.mpegurl",
    }.get(ext.lower(), "video/mp4")

    return _streaming_response_with_failover(vod, ext, content_type)


@router.get("/series/{username}/{password}/{episode_id}.{ext}")
async def series_stream(
    request: Request,
    username: str,
    password: str,
    episode_id: str,
    ext: str,
):
    if not verify_proxy_credentials(username, password):
        raise HTTPException(status_code=403, detail="Invalid credentials")

    # Episode IDs are "provider_id:original_episode_id" (episodes aren't deduplicated).
    # Series streams don't have multiple sources per episode, so no failover —
    # just proxy directly. Phase 5's failover applies to /live and /movie.
    if ":" not in episode_id:
        raise HTTPException(status_code=404, detail="Episode not found")
    pid, orig_ep_id = episode_id.split(":", 1)

    from providers.registry import provider_registry
    provider = provider_registry.get(pid)
    if provider is None:
        raise HTTPException(status_code=404, detail="Provider not found")

    try:
        url = await provider.resolve_series_episode_url(orig_ep_id, ext=ext)
    except Exception as e:
        log.error("stream.series_resolve_failed",
                   episode_id=episode_id, error=str(e))
        raise HTTPException(status_code=502, detail="Failed to resolve episode") from e

    log.info("stream.series_request",
              episode_id=episode_id,
              provider=pid,
              ext=ext)

    content_type = {
        "mp4": "video/mp4",
        "mkv": "video/x-matroska",
        "avi": "video/x-msvideo",
        "m3u8": "application/vnd.apple.mpegurl",
    }.get(ext.lower(), "video/mp4")

    # Single-source stream — wrap in a simple async generator
    async def _series_generator():
        timeout = httpx.Timeout(
            connect=settings.upstream_connect_timeout_seconds,
            read=settings.upstream_read_timeout_seconds,
            write=10.0,
            pool=settings.upstream_connect_timeout_seconds,
        )
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            try:
                async with client.stream("GET", url, headers={
                    "User-Agent": settings.upstream_user_agent,
                }) as upstream:
                    if upstream.status_code >= 400:
                        log.warning("stream.series_upstream_error",
                                     url=url, status=upstream.status_code)
                        return
                    async for chunk in upstream.aiter_raw(
                        chunk_size=settings.stream_chunk_size_bytes
                    ):
                        if chunk:
                            yield chunk
            except httpx.TimeoutException:
                log.warning("stream.series_timeout", url=url)
            except httpx.HTTPError as e:
                log.warning("stream.series_http_error", url=url, error=str(e))

    return StreamingResponse(
        _series_generator(),
        media_type=content_type,
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Connection": "keep-alive",
        },
    )
