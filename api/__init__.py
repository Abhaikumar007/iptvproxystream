"""API package — inbound protocol emulations."""
from api.epg_api import router as epg_router
from api.m3u_api import router as m3u_router
from api.stalker_api import portal_router
from api.stalker_api import router as stalker_router
from api.xtream_api import router as xtream_router

__all__ = ["epg_router", "m3u_router", "portal_router", "stalker_router", "xtream_router"]
