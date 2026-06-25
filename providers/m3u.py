"""M3U URL provider backend.

Fetches a remote M3U/M3U8 playlist, parses the EXTINF metadata, and exposes
the channels as LiveStream objects (and optionally VOD if the playlist mixes
them — many M3U URLs do).

M3U parsing is permissive: we accept both #EXTINF:-1 tvg-id="..." tvg-name="..."
tvg-logo="..." group-title="...",Channel Name and the simpler
#EXTINF:-1,Channel Name forms.

Some M3U URLs are short-lived tokens that need refreshing. The optional
token_refresh_url + token_refresh_interval_seconds config lets the provider
re-fetch the M3U URL periodically.
"""
from __future__ import annotations

import hashlib
import re
import time
from datetime import UTC
from urllib.parse import urlparse

import httpx
import structlog
from cachetools import TTLCache

from config import settings
from providers.base import (
    Provider,
    ProviderConnectionError,
    ProviderError,
    ProviderParseError,
)
from providers.config import M3UProviderConfig
from providers.models import (
    LiveCategory,
    LiveStream,
    ProviderStatus,
    Series,
    SeriesCategory,
    SeriesInfo,
    VodCategory,
    VodInfo,
    VodStream,
)

log = structlog.get_logger("proxystream.provider.m3u")


# Regex to parse EXTINF attributes: tvg-id="..." tvg-name="..." tvg-logo="..."
# group-title="..." etc., followed by a comma and the channel name.
_EXTINF_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')
# Catches the channel name after the last comma on the EXTINF line.
_EXTINF_NAME_RE = re.compile(r",([^,]+)\s*$")
# Extract duration from #EXTINF:-1 or #EXTINF:3600 (also handles optional spaces)
_EXTINF_DURATION_RE = re.compile(r'^#EXTINF:\s*(-?\d+)')


class M3UProvider(Provider):
    """M3U URL provider — fetches and parses a remote M3U playlist."""

    def __init__(self, cfg: M3UProviderConfig):
        super().__init__(
            provider_id=cfg.id,
            display_name=cfg.name,
            priority=cfg.priority,
            weight=cfg.weight,
        )
        self._cfg = cfg
        self._client: httpx.AsyncClient | None = None
        self._playlist_cache: TTLCache[str, list[_ParsedEntry]] = TTLCache(
            maxsize=4,
            ttl=settings.cache_ttl_channels_seconds,
        )
        self._last_refresh: float = 0.0
        self._authed = False

    @property
    def provider_type(self) -> str:
        return "m3u"

    # --- HTTP client lifecycle -------------------------------------------
    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            headers = {"User-Agent": settings.upstream_user_agent, "Accept": "*/*"}
            headers.update(self._cfg.headers or {})
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(
                    connect=settings.upstream_connect_timeout_seconds,
                    read=settings.upstream_read_timeout_seconds,
                    write=10.0,
                    pool=settings.upstream_connect_timeout_seconds,
                ),
                headers=headers,
                follow_redirects=True,
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # --- Playlist fetch + parse ------------------------------------------
    async def _fetch_playlist(self) -> list[_ParsedEntry]:
        """Fetch the M3U URL and parse it into structured entries."""
        url = self._cfg.url
        if url in self._playlist_cache:
            return self._playlist_cache[url]

        client = self._get_client()
        try:
            resp = await client.get(url)
        except httpx.TimeoutException as e:
            raise ProviderConnectionError(self._id, f"timeout fetching playlist: {e}") from e
        except httpx.ConnectError as e:
            raise ProviderConnectionError(self._id, f"connect error: {e}") from e
        except httpx.HTTPError as e:
            raise ProviderConnectionError(self._id, f"http error: {e}") from e

        if resp.status_code >= 500:
            raise ProviderConnectionError(self._id, f"HTTP {resp.status_code} from playlist URL")
        if resp.status_code >= 400:
            raise ProviderError(
                self._id,
                f"HTTP {resp.status_code} from playlist URL",
                permanent=True,
            )

        text = resp.text
        try:
            entries = _parse_m3u_text(text)
        except Exception as e:
            raise ProviderParseError(self._id, f"failed to parse M3U: {e}") from e

        self._playlist_cache[url] = entries
        self._last_refresh = time.monotonic()
        log.info("m3u.playlist_fetched",
                  provider=self._id,
                  url=url,
                  entries=len(entries))
        return entries

    # --- Auth (no-op for M3U) --------------------------------------------
    async def authenticate(self) -> None:
        """For M3U, 'auth' is just fetching the playlist successfully."""
        try:
            await self._fetch_playlist()
            self._authed = True
        except ProviderError:
            raise
        except Exception as e:
            raise ProviderConnectionError(self._id, f"playlist fetch failed: {e}") from e

    async def test_connection(self) -> ProviderStatus:
        from datetime import datetime
        now = datetime.now(UTC)
        try:
            entries = await self._fetch_playlist()
            return ProviderStatus(
                provider_id=self._id,
                online=True,
                last_checked=now,
                auth_ok=True,
                auth_info={"entries": len(entries)},
                streams_count=len(entries),
            )
        except ProviderError as e:
            return ProviderStatus(
                provider_id=self._id,
                online=False,
                last_checked=now,
                auth_ok=False,
                last_error=str(e),
            )

    # --- Live -------------------------------------------------------------
    async def list_live_categories(self) -> list[LiveCategory]:
        entries = await self._fetch_playlist()
        seen: dict[str, LiveCategory] = {}
        for e in entries:
            if e.kind != "live":
                continue
            if not e.group:
                continue
            if e.group not in seen:
                seen[e.group] = LiveCategory(
                    category_id=e.group,
                    category_name=e.group,
                )
        return list(seen.values())

    async def list_live_streams(self, category_id: str | None = None) -> list[LiveStream]:
        entries = await self._fetch_playlist()
        out: list[LiveStream] = []
        for e in entries:
            if e.kind != "live":
                continue
            if category_id is not None and e.group != category_id:
                continue
            out.append(LiveStream(
                stream_id=e.id,
                name=e.name,
                category_id=e.group,
                epg_channel_id=e.tvg_id,
                logo=e.tvg_logo,
                direct_url=e.url,
                provider_id=self._id,
            ))
        return out

    # --- VOD --------------------------------------------------------------
    async def list_vod_categories(self) -> list[VodCategory]:
        entries = await self._fetch_playlist()
        seen: dict[str, VodCategory] = {}
        for e in entries:
            if e.kind != "vod":
                continue
            if not e.group:
                continue
            if e.group not in seen:
                seen[e.group] = VodCategory(
                    category_id=e.group,
                    category_name=e.group,
                )
        return list(seen.values())

    async def list_vod_streams(self, category_id: str | None = None) -> list[VodStream]:
        entries = await self._fetch_playlist()
        out: list[VodStream] = []
        for e in entries:
            if e.kind != "vod":
                continue
            if category_id is not None and e.group != category_id:
                continue
            # Pick extension from URL
            ext = _ext_from_url(e.url)
            out.append(VodStream(
                vod_id=e.id,
                name=e.name,
                category_id=e.group,
                poster=e.tvg_logo,
                container_extension=ext,
                direct_url=e.url,
                provider_id=self._id,
            ))
        return out

    async def get_vod_info(self, vod_id: str) -> VodInfo | None:
        # M3U doesn't ship extended VOD info
        entries = await self._fetch_playlist()
        for e in entries:
            if e.kind == "vod" and e.id == vod_id:
                ext = _ext_from_url(e.url)
                return VodInfo(
                    vod_id=vod_id,
                    name=e.name,
                    poster=e.tvg_logo,
                    container_extension=ext,
                    direct_url=e.url,
                    provider_id=self._id,
                )
        return None

    # --- Series -----------------------------------------------------------
    async def list_series_categories(self) -> list[SeriesCategory]:
        # M3U rarely has series — return empty
        return []

    async def list_series(self, category_id: str | None = None) -> list[Series]:
        return []

    async def get_series_info(self, series_id: str) -> SeriesInfo | None:
        return None

    # --- URL resolution --------------------------------------------------
    async def resolve_live_stream_url(self, stream_id: str, ext: str = "ts") -> str:
        entries = await self._fetch_playlist()
        for e in entries:
            if e.kind == "live" and e.id == stream_id:
                return e.url
        raise ProviderError(self._id, f"stream_id {stream_id} not found", permanent=True)

    async def resolve_vod_stream_url(self, vod_id: str, ext: str | None = None) -> str:
        entries = await self._fetch_playlist()
        for e in entries:
            if e.kind == "vod" and e.id == vod_id:
                return e.url
        raise ProviderError(self._id, f"vod_id {vod_id} not found", permanent=True)

    async def resolve_series_episode_url(self, episode_id: str, ext: str | None = None) -> str:
        raise ProviderError(self._id, "series not supported for M3U provider", permanent=True)


# =============================================================================
# M3U parsing
# =============================================================================
class _ParsedEntry:
    """One parsed entry from an M3U playlist."""

    def __init__(
        self,
        *,
        url: str,
        name: str,
        tvg_id: str = "",
        tvg_name: str = "",
        tvg_logo: str = "",
        group: str = "",
        kind: str = "live",   # "live" | "vod" — inferred from URL/attributes
    ):
        self.url = url
        self.name = name
        self.tvg_id = tvg_id
        self.tvg_name = tvg_name
        self.tvg_logo = tvg_logo
        self.group = group
        self.kind = kind
        # Generate a stable ID from the URL — same URL → same ID.
        # SHA1 is fine here (not a security context — just a uniqueness hash).
        self.id = hashlib.sha1(url.encode("utf-8")).hexdigest()[:12]  # noqa: S324

    def __repr__(self) -> str:
        return f"<_ParsedEntry {self.kind} {self.name!r} group={self.group!r}>"


def _parse_m3u_text(text: str) -> list[_ParsedEntry]:
    """Parse M3U/M3U8 playlist text into _ParsedEntry objects.

    Accepts:
      #EXTM3U header (optional)
      #EXTINF:-1 tvg-id="..." tvg-name="..." tvg-logo="..." group-title="...",Channel Name
      http://stream.url/...
    """
    if not text:
        return []
    lines = text.splitlines()
    entries: list[_ParsedEntry] = []
    pending_extinf: dict[str, str] | None = None
    pending_name: str = ""
    pending_duration: int | None = None

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#EXTM3U"):
            continue
        if line.startswith("#EXTINF"):
            attrs = dict(_EXTINF_ATTR_RE.findall(line))
            name_match = _EXTINF_NAME_RE.search(line)
            pending_name = name_match.group(1).strip() if name_match else ""
            pending_extinf = attrs
            # Extract duration (e.g. #EXTINF:-1 or #EXTINF:3600)
            duration_match = _EXTINF_DURATION_RE.match(line)
            pending_duration = int(duration_match.group(1)) if duration_match else None
            continue
        if line.startswith("#EXTGRP:"):
            # Override group from #EXTGRP:Group Name
            if pending_extinf is not None:
                pending_extinf["group-title"] = line[len("#EXTGRP:"):].strip()
            continue
        if line.startswith("#"):
            # Other directives (#EXTVLCOPT, #EXT-X-...) — ignore
            continue
        # It's a URL line — pair with pending EXTINF
        url = line
        if pending_extinf is None:
            # URL with no preceding EXTINF — synthesize a minimal entry
            name = _ext_from_url(url).title() or "Untitled"
            entries.append(_ParsedEntry(url=url, name=name, kind=_infer_kind(url)))
        else:
            attrs = pending_extinf
            name = pending_name or attrs.get("tvg-name", "") or "Untitled"
            kind = _infer_kind(url, attrs, pending_duration)
            entries.append(_ParsedEntry(
                url=url,
                name=name,
                tvg_id=attrs.get("tvg-id", ""),
                tvg_name=attrs.get("tvg-name", ""),
                tvg_logo=attrs.get("tvg-logo", ""),
                group=attrs.get("group-title", "") or "Uncategorized",
                kind=kind,
            ))
        pending_extinf = None
        pending_name = ""
        pending_duration = None

    return entries


def _infer_kind(url: str, attrs: dict[str, str] | None = None, duration: int | None = None) -> str:
    """Heuristically determine if a stream is live or VOD.

    VOD hints:
      - #EXTINF duration > 0 (live uses -1 or 0)
      - attrs has type="movie" / type="vod"
      - group-title contains VOD keywords (VOD, Movie, Film, Cinema)
      - URL contains /movie/ /vod/ /series/
      - URL ends with .mp4 .mkv .avi .mov .flv

    Live hints:
      - #EXTINF duration is -1 or 0
      - attrs has type="live"
      - URL contains /live/

    Default: live.
    """
    # Duration is the strongest signal
    if duration is not None and duration > 0:
        return "vod"
    if duration is not None and duration in (-1, 0):
        return "live"

    if attrs:
        t = attrs.get("type", "").lower()
        if t in ("movie", "vod"):
            return "vod"
        if t == "live":
            return "live"
        # group-title often labels VOD explicitly
        group = attrs.get("group-title", "").lower()
        vod_keywords = ("vod", "movie", "film", "cinema", "box office",
                        "latest movies", "series")
        if any(kw in group for kw in vod_keywords):
            return "vod"

    url_lower = url.lower()
    if "/movie/" in url_lower or "/vod/" in url_lower or "/series/" in url_lower:
        return "vod"
    if url_lower.endswith((".mp4", ".mkv", ".avi", ".mov", ".flv")):
        return "vod"
    if "/live/" in url_lower:
        return "live"
    return "live"


def _ext_from_url(url: str) -> str:
    """Extract a sensible file extension from a URL."""
    path = urlparse(url).path.lower()
    if "." in path.rsplit("/", 1)[-1]:
        return path.rsplit(".", 1)[-1][:5]
    return "mp4"
