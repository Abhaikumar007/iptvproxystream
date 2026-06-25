"""Xtream Codes provider backend.

Implements the upstream Xtream Codes API. ProxyStream's *inbound* Xtream
emulation (Phase 3) reuses these data shapes — the inbound side just
serializes the canonical models back into Xtream's JSON format for clients
like TiviMate.

Xtream API summary (all GET /player_api.php?username=X&password=Y):
  - (no action)               → {user_info, server_info}    (auth check)
  - action=get_live_categories
  - action=get_live_streams&category_id=...
  - action=get_vod_categories
  - action=get_vod_streams&category_id=...
  - action=get_vod_info&vod_id=...
  - action=get_series_categories
  - action=get_series&category_id=...
  - action=get_series_info&series_id=...

Stream URLs:
  - /live/{username}/{password}/{stream_id}.{ext}
  - /movie/{username}/{password}/{vod_id}.{ext}
  - /series/{username}/{password}/{episode_id}.{ext}
"""
from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx
import structlog
from cachetools import TTLCache

from config import settings
from providers.base import (
    Provider,
    ProviderAuthError,
    ProviderConnectionError,
    ProviderError,
    ProviderParseError,
    ProviderRateLimitError,
)
from providers.config import XtreamProviderConfig
from providers.models import (
    Episode,
    LiveCategory,
    LiveStream,
    ProviderStatus,
    Season,
    Series,
    SeriesCategory,
    SeriesInfo,
    VodCategory,
    VodInfo,
    VodStream,
)

log = structlog.get_logger("proxystream.provider.xtream")


class XtreamProvider(Provider):
    """Concrete Xtream Codes provider."""

    def __init__(self, cfg: XtreamProviderConfig):
        super().__init__(
            provider_id=cfg.id,
            display_name=cfg.name,
            priority=cfg.priority,
            weight=cfg.weight,
        )
        self._cfg = cfg
        self._client: httpx.AsyncClient | None = None
        self._user_info: dict[str, Any] | None = None
        self._server_info: dict[str, Any] | None = None
        self._auth_ok = False

        # Per-instance caches. Catalog responses can be large (thousands of
        # channels) so we cache aggressively; the proxy invalidates on
        # provider status change.
        self._cache: TTLCache[str, Any] = TTLCache(
            maxsize=128,
            ttl=settings.cache_ttl_channels_seconds,
        )

    # --- Provider type ----------------------------------------------------
    @property
    def provider_type(self) -> str:
        return "xtream"

    # --- HTTP client lifecycle -------------------------------------------
    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._cfg.server,
                timeout=httpx.Timeout(
                    connect=settings.upstream_connect_timeout_seconds,
                    read=settings.upstream_read_timeout_seconds,
                    write=10.0,
                    pool=settings.upstream_connect_timeout_seconds,
                ),
                headers={
                    "User-Agent": settings.upstream_user_agent,
                    "Accept": "application/json",
                },
                http2=True,
                follow_redirects=True,
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # --- Low-level API call ----------------------------------------------
    async def _api_call(self, params: dict[str, Any], *, cache_key: str | None = None) -> Any:
        """Call /player_api.php with given params. Returns parsed JSON.

        Always sends username+password. Handles common error patterns:
          - httpx.TimeoutException → ProviderConnectionError
          - httpx.ConnectError     → ProviderConnectionError
          - 401/403                → ProviderAuthError
          - 429 / 5xx              → ProviderRateLimitError or ProviderConnectionError
          - malformed JSON         → ProviderParseError
          - Xtream auth_failed=true in user_info → ProviderAuthError
        """
        if cache_key and cache_key in self._cache:
            return self._cache[cache_key]

        full_params = {
            "username": self._cfg.username,
            "password": self._cfg.password,
            **params,
        }
        client = self._get_client()

        try:
            resp = await client.get("/player_api.php", params=full_params)
        except httpx.TimeoutException as e:
            raise ProviderConnectionError(self._id, f"timeout: {e}") from e
        except httpx.ConnectError as e:
            raise ProviderConnectionError(self._id, f"connect error: {e}") from e
        except httpx.HTTPError as e:
            raise ProviderConnectionError(self._id, f"http error: {e}") from e

        # Rate limit / connection limit exceeded
        if resp.status_code == 429 or "connection limit" in resp.text.lower():
            raise ProviderRateLimitError(
                self._id,
                f"rate limited (HTTP {resp.status_code})",
            )

        # Auth errors
        if resp.status_code in (401, 403):
            raise ProviderAuthError(
                self._id,
                f"auth failed (HTTP {resp.status_code})",
                permanent=True,
            )

        # Server errors
        if resp.status_code >= 500:
            raise ProviderConnectionError(
                self._id,
                f"upstream server error (HTTP {resp.status_code})",
            )

        if resp.status_code >= 400:
            raise ProviderError(
                self._id,
                f"HTTP {resp.status_code}: {resp.text[:200]}",
                permanent=True,
            )

        # Parse JSON
        try:
            data = resp.json()
        except Exception as e:
            # Some providers return HTML error pages with 200 status
            raise ProviderParseError(
                self._id,
                f"invalid JSON: {resp.text[:200]}",
            ) from e

        # Xtream wraps auth failures inside user_info
        if isinstance(data, dict) and data.get("user_info", {}).get("auth", 1) == 0:
            raise ProviderAuthError(self._id, "auth failed (user_info.auth=0)", permanent=True)

        if cache_key:
            self._cache[cache_key] = data
        return data

    # --- Auth -------------------------------------------------------------
    async def authenticate(self) -> None:
        """Call /player_api.php with no action to validate credentials
        and capture user_info + server_info."""
        data = await self._api_call({})
        if not isinstance(data, dict) or "user_info" not in data:
            raise ProviderParseError(self._id, f"unexpected auth response: {data!r}")
        self._user_info = data["user_info"]
        self._server_info = data.get("server_info", {})
        self._auth_ok = True
        log.info(
            "xtream.authenticated",
            provider=self._id,
            username=self._user_info.get("username"),
            status=self._user_info.get("status"),
            exp_date=self._user_info.get("exp_date"),
        )

    # --- Test connection --------------------------------------------------
    async def test_connection(self) -> ProviderStatus:
        """Lightweight check: authenticate + report status."""
        now = datetime.now(UTC)
        try:
            await self.authenticate()
            return ProviderStatus(
                provider_id=self._id,
                online=True,
                last_checked=now,
                auth_ok=True,
                auth_info=self._user_info,
                server_info=self._server_info,
            )
        except ProviderError as e:
            return ProviderStatus(
                provider_id=self._id,
                online=False,
                last_checked=now,
                auth_ok=False,
                last_error=str(e),
                auth_info=self._user_info,
                server_info=self._server_info,
            )

    # --- Live TV ----------------------------------------------------------
    async def list_live_categories(self) -> list[LiveCategory]:
        data = await self._api_call({"action": "get_live_categories"},
                                     cache_key="live_categories")
        if not isinstance(data, list):
            return []
        cats = [
            LiveCategory(
                category_id=str(c.get("category_id", "")),
                category_name=c.get("category_name", ""),
                parent_id=str(c["parent_id"]) if c.get("parent_id") is not None else None,
            )
            for c in data
            if c.get("category_id") is not None
        ]
        return self._filter_categories(cats)

    async def list_live_streams(self, category_id: str | None = None) -> list[LiveStream]:
        cache_key = f"live_streams:{category_id or '_all'}"
        params = {"action": "get_live_streams"}
        if category_id:
            params["category_id"] = category_id
        data = await self._api_call(params, cache_key=cache_key)
        if not isinstance(data, list):
            return []
        streams = []
        for s in data:
            sid = str(s.get("stream_id", ""))
            if not sid:
                continue
            ext = "ts"  # default; clients can request m3u8 etc.
            streams.append(LiveStream(
                stream_id=sid,
                name=s.get("name", "").strip(),
                category_id=str(s.get("category_id")) if s.get("category_id") else None,
                epg_channel_id=s.get("epg_channel_id") or None,
                logo=s.get("stream_icon") or None,
                has_archive=bool(s.get("tv_archive", 0)),
                archive_duration=int(s["tv_archive_duration"]) if s.get("tv_archive_duration") else None,
                direct_source=bool(s.get("direct_source", 0)),
                direct_url=self._build_live_url(sid, ext),
                provider_id=self._id,
            ))
        return streams

    # --- VOD (movies) ----------------------------------------------------
    async def list_vod_categories(self) -> list[VodCategory]:
        data = await self._api_call({"action": "get_vod_categories"},
                                     cache_key="vod_categories")
        if not isinstance(data, list):
            return []
        cats = [
            VodCategory(
                category_id=str(c.get("category_id", "")),
                category_name=c.get("category_name", ""),
                parent_id=c.get("parent_id"),
            )
            for c in data
            if c.get("category_id") is not None
        ]
        return self._filter_categories(cats)

    async def list_vod_streams(self, category_id: str | None = None) -> list[VodStream]:
        cache_key = f"vod_streams:{category_id or '_all'}"
        params = {"action": "get_vod_streams"}
        if category_id:
            params["category_id"] = category_id
        data = await self._api_call(params, cache_key=cache_key)
        if not isinstance(data, list):
            return []
        out = []
        for v in data:
            vid = str(v.get("stream_id", ""))
            if not vid:
                continue
            ext = v.get("container_extension") or "mp4"
            out.append(VodStream(
                vod_id=vid,
                name=v.get("name", "").strip(),
                category_id=str(v.get("category_id")) if v.get("category_id") else None,
                year=_safe_int(v.get("year")),
                rating=_safe_float(v.get("rating")),
                poster=v.get("stream_icon") or None,
                container_extension=ext,
                direct_source=bool(v.get("direct_source", 0)),
                direct_url=self._build_vod_url(vid, ext),
                provider_id=self._id,
            ))
        return out

    async def get_vod_info(self, vod_id: str) -> VodInfo | None:
        data = await self._api_call({"action": "get_vod_info", "vod_id": vod_id})
        if not isinstance(data, dict) or not data:
            return None
        info = data.get("info", {}) or {}
        ext = data.get("container_extension") or "mp4"
        return VodInfo(
            vod_id=vod_id,
            name=data.get("name", info.get("name", "")).strip(),
            category_id=str(data.get("category_id")) if data.get("category_id") else None,
            year=_safe_int(info.get("releasedate") or data.get("year")),
            genre=info.get("genre"),
            plot=info.get("plot"),
            cast=info.get("cast"),
            director=info.get("director"),
            rating=_safe_float(info.get("rating")),
            duration=info.get("duration"),
            poster=data.get("movie_image") or info.get("movie_image"),
            backdrop=info.get("backdrop_path") if isinstance(info.get("backdrop_path"), str) else None,
            backdrop_path=info.get("backdrop_path") if isinstance(info.get("backdrop_path"), list) else [],
            container_extension=ext,
            direct_source=bool(data.get("direct_source", 0)),
            direct_url=self._build_vod_url(vod_id, ext),
            youtube_trailer=info.get("youtube_trailer"),
            tmdb_id=info.get("tmdb_id"),
            provider_id=self._id,
        )

    # --- Series -----------------------------------------------------------
    async def list_series_categories(self) -> list[SeriesCategory]:
        data = await self._api_call({"action": "get_series_categories"},
                                     cache_key="series_categories")
        if not isinstance(data, list):
            return []
        cats = [
            SeriesCategory(
                category_id=str(c.get("category_id", "")),
                category_name=c.get("category_name", ""),
                parent_id=c.get("parent_id"),
            )
            for c in data
            if c.get("category_id") is not None
        ]
        # Series categories share the same filter list as VOD in Xtream
        return self._filter_categories(cats)

    async def list_series(self, category_id: str | None = None) -> list[Series]:
        cache_key = f"series:{category_id or '_all'}"
        params = {"action": "get_series"}
        if category_id:
            params["category_id"] = category_id
        data = await self._api_call(params, cache_key=cache_key)
        if not isinstance(data, list):
            return []
        out = []
        for s in data:
            sid = str(s.get("series_id", ""))
            if not sid:
                continue
            out.append(Series(
                series_id=sid,
                name=s.get("name", "").strip(),
                category_id=str(s.get("category_id")) if s.get("category_id") else None,
                cover=s.get("cover") or None,
                plot=s.get("plot") or None,
                genre=s.get("genre") or None,
                cast=s.get("cast") or None,
                director=s.get("director") or None,
                release_date=s.get("release_date") or s.get("releaseDate") or None,
                release_date_iso=s.get("release_date_iso") or None,
                last_modified=s.get("last_modified") or None,
                rating=_safe_float(s.get("rating")),
                provider_id=self._id,
            ))
        return out

    async def get_series_info(self, series_id: str) -> SeriesInfo | None:
        data = await self._api_call({"action": "get_series_info", "series_id": series_id})
        if not isinstance(data, dict) or not data:
            return None
        info = data.get("info", {}) or {}
        seasons_data = data.get("seasons", []) or []
        # Xtream returns seasons as {"1": [episode, ...], "2": [...]}
        seasons: list[Season] = []
        ep_count = 0
        if isinstance(seasons_data, list):
            # Some providers return a list of {season, episodes}
            for sblock in seasons_data:
                if isinstance(sblock, dict):
                    for snum, eps in sblock.items():
                        if not isinstance(eps, list):
                            continue
                        season_eps = self._parse_episodes(eps, _safe_int(snum) or 1)
                        seasons.append(Season(season_number=_safe_int(snum) or 1, episodes=season_eps))
                        ep_count += len(season_eps)
        elif isinstance(seasons_data, dict):
            for snum, eps in seasons_data.items():
                if not isinstance(eps, list):
                    continue
                season_eps = self._parse_episodes(eps, _safe_int(snum) or 1)
                seasons.append(Season(season_number=_safe_int(snum) or 1, episodes=season_eps))
                ep_count += len(season_eps)
        seasons.sort(key=lambda s: s.season_number)

        return SeriesInfo(
            series_id=series_id,
            name=data.get("name", info.get("name", "")).strip(),
            category_id=str(data.get("category_id")) if data.get("category_id") else None,
            cover=data.get("cover") or info.get("cover"),
            plot=info.get("plot") or data.get("plot"),
            genre=info.get("genre") or data.get("genre"),
            cast=info.get("cast") or data.get("cast"),
            director=info.get("director") or data.get("director"),
            release_date=info.get("release_date") or data.get("release_date"),
            release_date_iso=info.get("release_date_iso") or data.get("release_date_iso"),
            last_modified=data.get("last_modified") or info.get("last_modified"),
            rating=_safe_float(info.get("rating") or data.get("rating")),
            seasons=seasons,
            episode_count=ep_count,
            provider_id=self._id,
        )

    def _parse_episodes(self, eps: list[dict], season: int) -> list[Episode]:
        out = []
        for ep in eps:
            eid = str(ep.get("id", ""))
            if not eid:
                continue
            ext = ep.get("container_extension") or "mp4"
            out.append(Episode(
                episode_id=eid,
                title=ep.get("title", "").strip() or f"Episode {ep.get('episode_num', '?')}",
                episode_num=_safe_int(ep.get("episode_num")) or 0,
                season=_safe_int(ep.get("season")) or season,
                container_extension=ext,
                direct_source=bool(ep.get("direct_source", 0)),
                direct_url=self._build_series_url(eid, ext),
                info=ep.get("info") if isinstance(ep.get("info"), dict) else None,
                plot=(ep.get("info", {}) or {}).get("plot"),
                duration=(ep.get("info", {}) or {}).get("duration"),
                rating=_safe_float((ep.get("info", {}) or {}).get("rating")),
                movie_image=(
                    ep.get("info", {}).get("movie_image")
                    if isinstance(ep.get("info"), dict)
                    else None
                ),
            ))
        out.sort(key=lambda e: e.episode_num)
        return out

    # --- URL builders ----------------------------------------------------
    def _build_live_url(self, stream_id: str, ext: str) -> str:
        return f"{self._cfg.server}/live/{self._cfg.username}/{self._cfg.password}/{stream_id}.{ext}"

    def _build_vod_url(self, vod_id: str, ext: str) -> str:
        return f"{self._cfg.server}/movie/{self._cfg.username}/{self._cfg.password}/{vod_id}.{ext}"

    def _build_series_url(self, episode_id: str, ext: str) -> str:
        return f"{self._cfg.server}/series/{self._cfg.username}/{self._cfg.password}/{episode_id}.{ext}"

    async def resolve_live_stream_url(self, stream_id: str, ext: str = "ts") -> str:
        return self._build_live_url(stream_id, ext)

    async def resolve_vod_stream_url(self, vod_id: str, ext: str | None = None) -> str:
        return self._build_vod_url(vod_id, ext or "mp4")

    async def resolve_series_episode_url(self, episode_id: str, ext: str | None = None) -> str:
        return self._build_series_url(episode_id, ext or "mp4")

    # --- Helpers ---------------------------------------------------------
    def _filter_categories(self, cats: list) -> list:
        """Apply only_categories / exclude_categories filters."""
        if self._cfg.only_categories:
            allow = set(self._cfg.only_categories)
            cats = [c for c in cats if c.category_id in allow]
        if self._cfg.exclude_categories:
            block = set(self._cfg.exclude_categories)
            cats = [c for c in cats if c.category_id not in block]
        return cats

    def invalidate_cache(self, key: str | None = None) -> None:
        """Drop one cache entry, or clear all if key is None."""
        if key is None:
            self._cache.clear()
        else:
            self._cache.pop(key, None)


# =============================================================================
# Helpers
# =============================================================================
def _safe_int(v: Any) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _safe_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None
