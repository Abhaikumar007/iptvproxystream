"""EPG (Electronic Programme Guide) inbound routes.

Serves the merged XMLTV EPG at /epg.xml and /xmltv. Clients like TiviMate,
IPTV Smarters, and VLC fetch this file to display programme info.

The EPG is fetched from multiple configurable XMLTV URLs (settings.epg_source_urls
or providers.yaml epg_sources), merged by tvg-id, and refreshed every 12 hours
by the EpgManager background task.
"""
from __future__ import annotations

import structlog
from fastapi import APIRouter, Query, Request
from fastapi.responses import Response

from aggregator.epg import epg_manager

log = structlog.get_logger("proxystream.api.epg")

router = APIRouter(tags=["epg"])


# =============================================================================
# /epg.xml + /xmltv
# =============================================================================
@router.get("/epg.xml")
@router.get("/xmltv")
async def get_epg_xml(
    request: Request,
    username: str | None = Query(None),
    password: str | None = Query(None),
):
    """Serve the merged XMLTV EPG file."""
    # EPG is typically public (no auth required) — many clients fetch it
    # without credentials. We serve it openly; the admin can lock this down
    # later via settings if needed.
    log.info("epg.serving",
              path=str(request.url.path),
              ready=epg_manager.snapshot.is_ready(),
              channels=epg_manager.snapshot.total_channels(),
              programmes=epg_manager.snapshot.total_programmes())

    xml_bytes = epg_manager.get_xmltv_bytes()
    return Response(
        content=xml_bytes,
        media_type="application/xml; charset=utf-8",
        headers={
            "Cache-Control": "public, max-age=3600",  # 1h client cache
            "Content-Disposition": 'attachment; filename="epg.xml"',
        },
    )
