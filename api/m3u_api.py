"""M3U playlist output (inbound).

Serves the merged unified catalog as an M3U playlist at /get.php and
/playlist.m3u. Works for VLC, Kodi, and any client that consumes M3U URLs.

The playlist URL format clients use:
  http://proxy:8080/get.php?username=USER&password=PASS
  http://proxy:8080/playlist.m3u?username=USER&password=PASS

Stream URLs in the playlist point back at our own /live/{u}/{p}/{id}.ts
endpoint so the failover + health scoring from Phase 5/6 apply transparently.
"""
from __future__ import annotations

import structlog
from fastapi import APIRouter, Query, Request
from fastapi.responses import PlainTextResponse

from aggregator.catalog import catalog_manager
from aggregator.merger import UnifiedChannel, UnifiedVod
from api.xtream_auth import verify_proxy_credentials

log = structlog.get_logger("proxystream.api.m3u")

router = APIRouter(tags=["m3u"])


# =============================================================================
# /get.php + /playlist.m3u
# =============================================================================
@router.get("/get.php")
@router.get("/playlist.m3u")
async def get_m3u_playlist(
    request: Request,
    username: str | None = Query(None),
    password: str | None = Query(None),
):
    """Serve the merged catalog as an M3U playlist."""
    if not verify_proxy_credentials(username, password):
        log.info("m3u.auth_denied", username=username or "")
        return PlainTextResponse(
            "#EXTM3U\n# Auth failed\n",
            status_code=403,
            media_type="audio/x-mpegurl",
        )

    host = _build_host(request)
    log.info("m3u.serving",
              username=username,
              host=host,
              channels=len(catalog_manager.snapshot.unified_channels),
              vod=len(catalog_manager.snapshot.unified_vod))

    lines: list[str] = ["#EXTM3U"]
    # Live channels
    for ch in catalog_manager.snapshot.unified_channels:
        lines.extend(_channel_to_m3u_lines(ch, host, username, password, kind="live"))
    # VOD
    for vod in catalog_manager.snapshot.unified_vod:
        lines.extend(_channel_to_m3u_lines(vod, host, username, password, kind="vod"))

    text = "\n".join(lines) + "\n"
    return PlainTextResponse(
        text,
        media_type="audio/x-mpegurl",
        headers={
            "Content-Disposition": 'attachment; filename="proxystream.m3u"',
            "Cache-Control": "no-cache, no-store, must-revalidate",
        },
    )


# =============================================================================
# Helpers
# =============================================================================
def _build_host(request: Request) -> str:
    """Build the proxy's own base URL from the request.

    Honors X-Forwarded-Proto / X-Forwarded-Host for reverse-proxy setups.
    """
    proto = request.headers.get("x-forwarded-proto", "http")
    host = request.headers.get("x-forwarded-host") or request.headers.get("host", "localhost")
    return f"{proto}://{host}"


def _channel_to_m3u_lines(
    item: UnifiedChannel | UnifiedVod,
    host: str,
    username: str | None,
    password: str | None,
    *,
    kind: str,
) -> list[str]:
    """Build the two M3U lines for one entry: #EXTINF and the stream URL."""
    if kind == "live":
        stream_url = (
            f"{host}/live/{username}/{password}/{item.unified_id}.ts"
        )
        group = _group_name_for_channel(item) or "Live"
        tvg_id = getattr(item, "epg_channel_id", "") or ""
        logo = getattr(item, "logo", "") or ""
    else:
        ext = getattr(item, "container_extension", "mp4") or "mp4"
        stream_url = (
            f"{host}/movie/{username}/{password}/{item.unified_id}.{ext}"
        )
        group = _group_name_for_vod(item) or "VOD"
        tvg_id = ""
        logo = getattr(item, "poster", "") or ""

    # EXTINF format with attributes
    attrs = []
    if tvg_id:
        attrs.append(f'tvg-id="{tvg_id}"')
    attrs.append(f'tvg-name="{_escape_attr(item.name)}"')
    if logo:
        attrs.append(f'tvg-logo="{_escape_attr(logo)}"')
    attrs.append(f'group-title="{_escape_attr(group)}"')
    # Some clients use this to pick a player.
    # Include type for both live and VOD so players correctly categorize
    # VOD entries in their movie/VOD section rather than mixing them with live TV.
    if kind == "live":
        attrs.append('type="live"')
    else:
        attrs.append('type="movie"')

    extinf = f"#EXTINF:-1 {' '.join(attrs)},{item.name}"
    return [extinf, stream_url]


def _group_name_for_channel(channel: UnifiedChannel) -> str:
    """Look up the channel's category name from the unified catalog."""
    if not channel.category_id:
        return "Live"
    for cat in catalog_manager.snapshot.unified_live_categories:
        if cat.unified_id == channel.category_id:
            return cat.name
    return "Live"


def _group_name_for_vod(vod: UnifiedVod) -> str:
    if not vod.category_id:
        return "VOD"
    for cat in catalog_manager.snapshot.unified_vod_categories:
        if cat.unified_id == vod.category_id:
            return cat.name
    return "VOD"


def _escape_attr(value: str) -> str:
    """Escape double-quotes in attribute values."""
    return (value or "").replace('"', '\\"')
