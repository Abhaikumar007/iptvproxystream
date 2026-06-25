"""Stalker Portal inbound emulation.

STB Emulator, OTT Navigator, and similar clients hit /stalker_portal/server/load.php
with various `type` + `action` query params. We emulate the responses so they
can use ProxyStream as their portal.

Protocol summary (inbound):
  - type=stb&action=handshake     → {js: {token: "fake_token"}}
  - type=stb&action=get_profile   → {js: {account_id, mac, status, ...}}
  - type=itv&action=get_genres    → {js: [{id, title, ...}, ...]}
  - type=itv&action=get_ordered_list → {js: {data: [channels], total_items, ...}}
  - type=itv&action=create_link   → {js: {cmd: "ffrt 1 URL"}}
  - type=itv&action=get_short_epg → {js: {data: [programmes]}}
"""
from __future__ import annotations

import time
import uuid
from typing import Any

import structlog
from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from aggregator.catalog import catalog_manager
from config import settings

log = structlog.get_logger("proxystream.api.stalker")

router = APIRouter(prefix="/stalker_portal", tags=["stalker"])

# Also accept /portal/ prefix used by some Ministra installs
portal_router = APIRouter(prefix="/portal", tags=["stalker"])

# Fake token returned by handshake — clients just echo it back
_FAKE_TOKEN = "proxystream_" + uuid.uuid4().hex[:16]


# =============================================================================
# Stalker handshake + profile
# =============================================================================
@router.get("/server/load.php")
@portal_router.get("/server/load.php")
async def stalker_load(
    request: Request,
    type: str | None = Query(None),
    action: str | None = Query(None),
    mac: str | None = Query(None),
    token: str | None = Query(None),
    sn: str | None = Query(None),
    p: int | None = Query(None),
    genre: str | None = Query(None),
    ch_id: str | None = Query(None),
    cmd: str | None = Query(None),
    vod_id: str | None = Query(None),
    id: str | None = Query(None),  # alias for vod_id used by some portals
):
    """Main Stalker portal dispatcher."""
    # Normalize id alias
    if vod_id is None and id is not None:
        vod_id = id
    # Stalker auth is via MAC address — we accept any of:
    #   1. The PROXYSTREAM_PROXY_USERNAME/PASSWORD (Xtream-style)
    #   2. Any MAC if proxy creds aren't enforced (default for Stalker clients)
    # For simplicity, we accept the configured proxy username/password as MAC.
    # Real Stalker clients send ?mac=AA:BB:CC:DD:EE:FF
    # We accept any non-empty MAC.
    if not mac and not _has_proxy_auth(request):
        # Many Stalker clients don't send proxy creds — we don't strictly
        # enforce auth here. The admin can lock this down later via settings.
        pass  # permissive default

    log.info("stalker.request",
              type=type, action=action, mac=mac,
              path=str(request.url.path))

    if type == "stb" and action == "handshake":
        return _ok({"token": _FAKE_TOKEN})

    if type == "stb" and action == "get_profile":
        return _ok(_profile_response(mac or "00:00:00:00:00:00"))

    if type == "itv" and action == "get_genres":
        return _ok(_get_genres())

    if type == "itv" and action == "get_ordered_list":
        return _ok(await _get_ordered_list(genre=genre, p=p or 0, request=request))

    if type == "itv" and action == "create_link":
        return _ok(_create_link(cmd or ""))

    if type == "itv" and action == "get_short_epg":
        return _ok(_get_short_epg(ch_id or ""))

    if type == "vodb" and action == "get_categories":
        return _ok(_get_vod_categories())

    if type == "vodb" and action == "get_ordered_list":
        return _ok(await _get_vod_ordered_list(genre=genre, p=p or 0, request=request))

    if type == "vodb" and action == "get_vod_info":
        return _ok(await _get_vod_info(vod_id or ""))

    # Unknown action — return empty success
    log.warning("stalker.unknown_action", type=type, action=action)
    return _ok({})


def _has_proxy_auth(request: Request) -> bool:
    """Check if the request carries proxy credentials (in any form)."""
    # Stalker clients send ?mac=... — if that's present, consider it authed
    return "mac" in request.url.query or "username" in request.url.query


def _ok(js: Any) -> JSONResponse:
    """Wrap response in Stalker's {js: ...} envelope."""
    return JSONResponse({"js": js})


# =============================================================================
# Response builders
# =============================================================================
def _profile_response(mac: str) -> dict:
    """Build the get_profile response."""
    return {
        "mac": mac,
        "account_id": 1,
        "login": "proxystream",
        "status": 1,
        "pass": "proxystream",
        "fname": "ProxyStream",
        "lname": "User",
        "subscription_id": 1,
        "parent_password": "0000",
        "end_date": "2030-01-01 00:00:00",
        "tel": "",
        "tariff_plan_id": 1,
        "tariff_name": "ProxyStream Plan",
        "tariff_expiration_date": "2030-01-01",
        "now": int(time.time()),
        "locale": "en",
        "city": "",
        "city_id": 1,
        "timezone": settings.epg_refresh_interval_seconds,  # ignored
        "theme": "default",
        "stb_type": "MAG250",
        "image_version": "0",
        "video_out": "hdmi",
        "device_id": mac.replace(":", ""),
        "device_id2": mac.replace(":", ""),
        "params": {},
        "services": ["itv", "vodb"],
        "debug": False,
    }


def _get_genres() -> list[dict]:
    """Translate unified live categories to Stalker genre format."""
    out: list[dict] = []
    # Add an "All" pseudo-genre
    out.append({
        "id": 0,
        "title": "All Channels",
        "alias": "all",
        "modified": "",
        "number": 0,
    })
    for i, cat in enumerate(catalog_manager.snapshot.unified_live_categories, start=1):
        out.append({
            "id": cat.unified_id,
            "title": cat.name,
            "alias": cat.normalized_name.replace(" ", "_"),
            "modified": "",
            "number": i,
        })
    return out


async def _get_ordered_list(genre: str | None, p: int, request: Request) -> dict:
    """Translate unified channels to Stalker channel format."""
    channels = catalog_manager.list_live_streams(
        category_id=None if not genre or genre == "*" else genre
    )
    page_size = 50
    start = p * page_size
    end = start + page_size
    page_channels = channels[start:end]

    host = _build_host(request)
    # Default proxy username/password (Stalker doesn't usually carry them)
    u = settings.proxy_username
    pw = settings.proxy_password

    data = []
    for i, ch in enumerate(page_channels, start=1):
        # Stalker needs an integer "number" and a unique id
        stream_url = f"{host}/live/{u}/{pw}/{ch.unified_id}.ts"
        data.append({
            "id": ch.unified_id,
            "name": ch.name,
            "number": start + i,
            "logo": ch.logo or "",
            "logo_size": 1,
            "cmd": f"ffrt 1 {stream_url}",
            "tv_genre_id": ch.category_id or "",
            "xmltv_id": ch.epg_channel_id or ch.unified_id,
            "use_http_tmp_link": "1",
            "http_tmp_link_key": "",
            "censored": "0",
            "enable_wowza": "0",
            "wowza_dvr": "0",
            "monitoring_status": "1",
            "status": 1,
            "aspect_ratio": "16:9",
            "archive": 1 if ch.has_archive else 0,
            "tv_archive_duration": ch.archive_duration or 0,
            "lock": "0",
            "fav": "0",
            "cur_playing": "",
            "tariff_id": 1,
        })

    return {
        "total_items": len(channels),
        "max_page_items": page_size,
        "cur_page": p,
        "data": data,
    }


def _create_link(cmd: str) -> dict:
    """The Stalker client sends ?cmd=ffrt 1 <url> and we just echo it back.

    In a real portal this generates a one-time URL with a token. For the
    proxy, the URL is already the proxy's own /live/... endpoint, so we
    just return it as-is.
    """
    return {"cmd": cmd, "stream_url": _extract_url_from_cmd(cmd)}


def _get_short_epg(ch_id: str) -> dict:
    """Stalker EPG endpoint — returns EPG for a channel.

    The ch_id from Stalker is the channel's unified_id. We look up the
    channel in the catalog, find its tvg-id (epg_channel_id), and fetch
    EPG for that tvg-id from the EpgManager.
    """
    from aggregator.epg import epg_manager

    # ch_id is the unified channel ID. Find the channel to get its tvg-id.
    channel = catalog_manager.find_live_stream(ch_id)
    if channel is None or not channel.epg_channel_id:
        return {"data": [], "cur_epg": [], "mark_must_end": 0}

    tvg_id = channel.epg_channel_id
    programmes = epg_manager.get_programmes(tvg_id, limit=100)
    if not programmes:
        return {"data": [], "cur_epg": [], "mark_must_end": 0}

    data = []
    for p in programmes:
        data.append({
            "id": f"{tvg_id}_{int(p.start.timestamp())}",
            "ch_id": ch_id,
            "name": p.title,
            "descr": p.desc or "",
            "start_timestamp": int(p.start.timestamp()),
            "stop_timestamp": int(p.end.timestamp()),
            "duration": int((p.end - p.start).total_seconds()),
            "category": p.category or "",
            "mark_must_end": 0,
        })
    return {"data": data, "cur_epg": [], "mark_must_end": 0}


def _get_vod_categories() -> list[dict]:
    out: list[dict] = []
    for cat in catalog_manager.snapshot.unified_vod_categories:
        out.append({
            "id": cat.unified_id,
            "title": cat.name,
            "alias": cat.normalized_name.replace(" ", "_"),
            "category": "movie",
        })
    return out


async def _get_vod_ordered_list(genre: str | None, p: int, request: Request) -> dict:
    vods = catalog_manager.list_vod_streams(
        category_id=None if not genre or genre == "*" else genre
    )
    page_size = 50
    start = p * page_size
    end = start + page_size
    page_vods = vods[start:end]

    host = _build_host(request)
    u = settings.proxy_username
    pw = settings.proxy_password

    data = []
    for v in page_vods:
        ext = v.container_extension or "mp4"
        stream_url = f"{host}/movie/{u}/{pw}/{v.unified_id}.{ext}"
        data.append({
            "id": v.unified_id,
            "name": v.name,
            "cmd": f"ffrt 1 {stream_url}",
            "category_id": v.category_id or "",
            "screenshot": v.poster or "",
            "rating_imdb": str(v.rating) if v.rating else "0",
            "year": v.year or "",
            "status": 1,
            "censored": "0",
            "mark_must_end": 0,
        })

    return {
        "total_items": len(vods),
        "max_page_items": page_size,
        "cur_page": p,
        "data": data,
    }


async def _get_vod_info(vod_id: str) -> dict:
    info = await catalog_manager.get_vod_info(vod_id)
    if info is None:
        return {}
    return {
        "id": vod_id,
        "name": info.name,
        "screenshot": info.poster or "",
        "info": {
            "description": info.plot or "",
            "genre": info.genre or "",
            "director": info.director or "",
            "actors": info.cast or "",
            "rating_imdb": str(info.rating) if info.rating else "0",
            "year": str(info.year) if info.year else "",
        },
    }


# =============================================================================
# Helpers
# =============================================================================
def _build_host(request: Request) -> str:
    """Build the proxy's own base URL from the request."""
    proto = request.headers.get("x-forwarded-proto", "http")
    host = request.headers.get("x-forwarded-host") or request.headers.get("host", "localhost")
    return f"{proto}://{host}"


def _extract_url_from_cmd(cmd: str) -> str:
    """Extract a URL from a Stalker stream command."""
    if not cmd:
        return ""
    for scheme in ("https://", "http://", "rtsp://", "udp://", "rtp://"):
        idx = cmd.find(scheme)
        if idx >= 0:
            return cmd[idx:].strip()
    return ""
