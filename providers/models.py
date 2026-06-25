"""Common data models shared across all provider implementations.

These are the canonical Pydantic models the rest of ProxyStream works with.
Each provider backend (Xtream, M3U, Stalker) translates its native response
format into these models so the aggregator/merger sees one consistent shape.

Field naming follows Xtream conventions where they overlap (stream_id,
vod_id, series_id, epg_channel_id, container_extension) because Xtream is
the richest format; M3U and Stalker backends just leave fields None when
they have no equivalent.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


# =============================================================================
# Live (TV channels)
# =============================================================================
class LiveCategory(BaseModel):
    category_id: str
    category_name: str
    parent_id: int | str | None = None


class LiveStream(BaseModel):
    """A single live TV channel from one provider."""
    stream_id: str                 # provider-specific ID, used in /live/{u}/{p}/{id}.{ext}
    name: str
    category_id: str | None = None
    epg_channel_id: str | None = None   # tvg-id, used by merger to dedupe across providers
    logo: str | None = None             # stream_icon / tvg-logo
    has_archive: bool = False           # catch-up / DVR support
    archive_duration: int | None = None # hours
    direct_source: bool = False
    # Full playable URL via this provider — pre-resolved so the proxy can
    # hand it to httpx without another round-trip.
    direct_url: str = ""
    # Which provider this stream came from (filled by registry/aggregator).
    provider_id: str = ""

    def __hash__(self) -> int:
        return hash((self.provider_id, self.stream_id))


# =============================================================================
# VOD (movies)
# =============================================================================
class VodCategory(BaseModel):
    category_id: str
    category_name: str
    parent_id: int | str | None = None


class VodStream(BaseModel):
    """A single VOD movie from one provider."""
    vod_id: str
    name: str
    category_id: str | None = None
    year: int | None = None
    genre: str | None = None
    plot: str | None = None
    cast: str | None = None
    director: str | None = None
    rating: float | None = None
    duration: str | None = None        # "1h 32min" or seconds — provider-dependent
    poster: str | None = None          # stream_icon
    backdrop: str | None = None
    container_extension: str = "mp4"
    direct_source: bool = False
    direct_url: str = ""
    provider_id: str = ""


class VodInfo(VodStream):
    """Extended VOD info returned by get_vod_info."""
    backdrop_path: list[str] = Field(default_factory=list)
    youtube_trailer: str | None = None
    tmdb_id: str | None = None


# =============================================================================
# Series
# =============================================================================
class SeriesCategory(BaseModel):
    category_id: str
    category_name: str
    parent_id: int | str | None = None


class Series(BaseModel):
    series_id: str
    name: str
    category_id: str | None = None
    cover: str | None = None
    plot: str | None = None
    genre: str | None = None
    cast: str | None = None
    director: str | None = None
    release_date: str | None = None
    release_date_iso: str | None = None
    last_modified: str | None = None
    rating: float | None = None
    provider_id: str = ""


class Episode(BaseModel):
    episode_id: str
    title: str
    episode_num: int
    season: int
    container_extension: str = "mp4"
    direct_source: bool = False
    direct_url: str = ""
    info: dict | None = None
    plot: str | None = None
    duration: str | None = None
    rating: float | None = None
    movie_image: str | None = None


class Season(BaseModel):
    season_number: int
    episodes: list[Episode] = Field(default_factory=list)


class SeriesInfo(Series):
    """Extended series info returned by get_series_info."""
    seasons: list[Season] = Field(default_factory=list)
    episode_count: int = 0


# =============================================================================
# EPG (optional per-provider)
# =============================================================================
class EpgProgramme(BaseModel):
    """One EPG entry. Provider backends that ship their own EPG (Stalker)
    translate into this; XMLTV EPG is handled separately in aggregator/epg.py.
    """
    start: datetime
    end: datetime
    title: str
    description: str | None = None
    category: str | None = None
    epg_channel_id: str | None = None


# =============================================================================
# Provider status (for admin dashboard)
# =============================================================================
class ProviderStatus(BaseModel):
    """Runtime health snapshot of a provider instance."""
    provider_id: str
    online: bool
    last_checked: datetime | None = None
    last_error: str | None = None
    auth_ok: bool = False
    auth_info: dict | None = None    # e.g. Xtream user_info {username, exp_date, ...}
    server_info: dict | None = None  # e.g. Xtream server_info {url, port, ...}
    categories_count: int | None = None
    streams_count: int | None = None


# =============================================================================
# Provider type literal (used by discriminated union in config)
# =============================================================================
ProviderType = Literal["xtream", "m3u", "stalker"]
