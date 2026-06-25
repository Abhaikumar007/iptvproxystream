"""Stalker Portal provider backend (MAC-based).

Implements the Ministra / Stalker Portal protocol used by IPTV providers
that authenticate via MAC address. STB Emulator, OTT Navigator, and similar
clients use this protocol natively.

Protocol overview:
  - Handshake: GET /portal/server/load.php?type=stb&action=handshake
                with sn=...&mac=...&token=... → returns JS-style {js: {token: "..."}}
  - Profile: GET /portal/server/load.php?type=stb&action=get_profile
              → returns {js: {...user data...}}
  - Genres: GET /portal/server/load.php?type=itv&action=get_genres
             → returns {js: [{id, title, ...}, ...]}
  - Channels: GET /portal/server/load.php?type=itv&action=get_ordered_list
                          &genre=...&p=0&orderby=name&sortby=asc
                → returns {js: {data: [{id, name, number, logo, ...}, ...],
                                total_items, ...}}
  - Stream link: GET /portal/server/load.php?type=itv&action=create_link
                  &cmd=... → returns {js: {cmd: "ffrt URL"}}
  - EPG: GET /portal/server/load.php?type=itv&action=get_short_epg
          &ch_id=... → returns {js: {data: [...]}}
"""
from __future__ import annotations

import time
from datetime import UTC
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
)
from providers.config import StalkerProviderConfig
from providers.models import (
    EpgProgramme,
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

log = structlog.get_logger("proxystream.provider.stalker")


class StalkerProvider(Provider):
    """Stalker Portal provider — MAC-address based."""

    def __init__(self, cfg: StalkerProviderConfig):
        super().__init__(
            provider_id=cfg.id,
            display_name=cfg.name,
            priority=cfg.priority,
            weight=cfg.weight,
        )
        self._cfg = cfg
        self._client: httpx.AsyncClient | None = None
        self._token: str | None = None
        self._handshake_at: float = 0.0
        self._authed = False
        self._cache: TTLCache[str, Any] = TTLCache(
            maxsize=64,
            ttl=settings.cache_ttl_channels_seconds,
        )

    @property
    def provider_type(self) -> str:
        return "stalker"

    # --- HTTP client lifecycle -------------------------------------------
    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            ua = (
                "Mozilla/5.0 (QtEmbedded; U; Linux; C) AppleWebKit/533.3 "
                "(KHTML, like Gecko) MAG200 stbapp ver: 4"
            )
            self._client = httpx.AsyncClient(
                base_url=self._cfg.portal_url,
                timeout=httpx.Timeout(
                    connect=settings.upstream_connect_timeout_seconds,
                    read=settings.upstream_read_timeout_seconds,
                    write=10.0,
                    pool=settings.upstream_connect_timeout_seconds,
                ),
                headers={
                    "User-Agent": ua,
                    "Accept": "*/*",
                    "Cookie": f"mac={self._cfg.mac}; stb_lang=en; timezone={self._cfg.timezone}",
                    "X-User-Agent": "Model: MAG250; Link: WiFi",
                },
                follow_redirects=True,
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # --- Low-level API call ----------------------------------------------
    async def _api_call(
        self,
        action: str,
        type_: str = "itv",
        extra_params: dict[str, Any] | None = None,
        *,
        require_token: bool = True,
        cache_key: str | None = None,
    ) -> dict[str, Any]:
        """Call /stalker_portal/server/load.php (or /portal/server/load.php).

        Some portals use /stalker_portal/, others use /portal/. We try
        /stalker_portal/ first, fall back to /portal/.
        """
        if require_token and not self._token:
            await self._handshake()

        if cache_key and cache_key in self._cache:
            return self._cache[cache_key]

        params: dict[str, Any] = {
            "type": type_,
            "action": action,
            "JsHttpRequest": "1-xml",
        }
        if require_token and self._token:
            params["token"] = self._token
        if extra_params:
            params.update(extra_params)

        client = self._get_client()
        # Try /stalker_portal/server/load.php first
        for path in ("/stalker_portal/server/load.php", "/portal/server/load.php"):
            try:
                resp = await client.get(path, params=params)
            except httpx.TimeoutException as e:
                raise ProviderConnectionError(self._id, f"timeout: {e}") from e
            except httpx.ConnectError as e:
                raise ProviderConnectionError(self._id, f"connect error: {e}") from e
            except httpx.HTTPError as e:
                raise ProviderConnectionError(self._id, f"http error: {e}") from e

            if resp.status_code == 404 and path == "/stalker_portal/server/load.php":
                continue  # try /portal/ next
            if resp.status_code in (401, 403):
                raise ProviderAuthError(
                    self._id,
                    f"HTTP {resp.status_code} — bad MAC or expired token",
                    permanent=False,  # may just need re-handshake
                )
            if resp.status_code >= 500:
                raise ProviderConnectionError(
                    self._id, f"HTTP {resp.status_code} server error"
                )
            if resp.status_code >= 400:
                raise ProviderError(
                    self._id,
                    f"HTTP {resp.status_code}: {resp.text[:200]}",
                )

            # Parse JSON. Stalker wraps everything in {js: ...} — unwrap.
            try:
                data = resp.json()
            except Exception as e:
                raise ProviderParseError(
                    self._id, f"invalid JSON: {resp.text[:200]}"
                ) from e

            # Some portals return {"js": {...}, "ram": ...}
            js = data.get("js", data) if isinstance(data, dict) else data

            if cache_key:
                self._cache[cache_key] = js
            return js

        raise ProviderConnectionError(self._id, "no /stalker_portal/ or /portal/ path found")

    # --- Handshake --------------------------------------------------------
    async def _handshake(self) -> None:
        """Perform the Stalker handshake to get a token. Cached for
        settings.cache_ttl_provider_handshake_seconds (default 1h)."""
        if (self._token
            and (time.monotonic() - self._handshake_at) < settings.cache_ttl_provider_handshake_seconds):
            return

        params = {
            "type": "stb",
            "action": "handshake",
            "token": "",
            "JsHttpRequest": "1-xml",
            "prehash": "",
            "mac": self._cfg.mac,
            "sn": self._cfg.serial_number or self._generate_default_sn(),
            "stb_type": "MAG250",
            "image_version": "216",
            "video_out": "hdmi",
            "device_id": self._cfg.mac.replace(":", ""),
            "device_id2": self._cfg.mac.replace(":", ""),
            "signature": "",
            "auth_second_step": "1",
            "hdmi_event": "0",
            "timestamp": str(int(time.time())),
            "api_signature": "262",
        }

        client = self._get_client()
        for path in ("/stalker_portal/server/load.php", "/portal/server/load.php"):
            try:
                resp = await client.get(path, params=params)
            except httpx.HTTPError as e:
                raise ProviderConnectionError(self._id, f"handshake network error: {e}") from e

            if resp.status_code == 404 and path == "/stalker_portal/server/load.php":
                continue

            if resp.status_code in (401, 403):
                raise ProviderAuthError(
                    self._id,
                    f"handshake HTTP {resp.status_code} — bad MAC or refused",
                    permanent=False,
                )
            if resp.status_code >= 500:
                raise ProviderConnectionError(
                    self._id, f"handshake HTTP {resp.status_code} server error"
                )

            try:
                data = resp.json()
            except Exception as e:
                raise ProviderParseError(
                    self._id, f"handshake invalid JSON: {resp.text[:200]}"
                ) from e

            js = data.get("js", data) if isinstance(data, dict) else {}
            token = js.get("token") if isinstance(js, dict) else None
            if not token:
                raise ProviderAuthError(self._id, "handshake returned no token")

            self._token = token
            self._handshake_at = time.monotonic()
            log.info("stalker.handshake_ok",
                      provider=self._id, token=token[:8] + "...")
            return

        raise ProviderConnectionError(self._id, "handshake: no portal path found")

    def _generate_default_sn(self) -> str:
        """Generate a synthetic serial number from the MAC if none provided.
        Most portals accept any string here."""
        return self._cfg.mac.replace(":", "").upper()[:14]

    # --- Auth -------------------------------------------------------------
    async def authenticate(self) -> None:
        await self._handshake()
        # Also call get_profile to validate the token
        await self._api_call("get_profile", type_="stb", require_token=True)
        self._authed = True
        log.info("stalker.authenticated", provider=self._id, mac=self._cfg.mac)

    async def test_connection(self) -> ProviderStatus:
        from datetime import datetime
        now = datetime.now(UTC)
        try:
            await self.authenticate()
            return ProviderStatus(
                provider_id=self._id,
                online=True,
                last_checked=now,
                auth_ok=True,
                auth_info={"mac": self._cfg.mac, "token": self._token[:8] + "..."},
            )
        except ProviderError as e:
            return ProviderStatus(
                provider_id=self._id,
                online=False,
                last_checked=now,
                auth_ok=False,
                last_error=str(e),
            )

    # --- Live categories + streams ---------------------------------------
    async def list_live_categories(self) -> list[LiveCategory]:
        js = await self._api_call("get_genres", type_="itv", cache_key="live_genres")
        data = js.get("data", []) if isinstance(js, dict) else []
        out: list[LiveCategory] = []
        for g in data:
            if isinstance(g, dict):
                out.append(LiveCategory(
                    category_id=str(g.get("id", "")),
                    category_name=g.get("title", "") or g.get("name", ""),
                ))
        return out

    async def list_live_streams(self, category_id: str | None = None) -> list[LiveStream]:
        # Stalker's get_ordered_list returns ALL channels if no genre specified,
        # or channels for a specific genre. It paginates — we fetch all pages.
        all_channels: list[dict] = []
        page = 0
        page_size = 50  # Stalker default
        while True:
            extra = {
                "p": page,
                "genre": category_id if category_id else "*",
                "orderby": "name",
                "sortby": "asc",
                "hd": "0",
                "num_pages": 0,
            }
            cache_key = f"live_streams:{category_id or '_all'}:p{page}"
            js = await self._api_call(
                "get_ordered_list", type_="itv",
                extra_params=extra, cache_key=cache_key,
            )
            data = js.get("data", []) if isinstance(js, dict) else []
            if not data:
                break
            all_channels.extend(data)
            total_items = int(js.get("total_items", 0)) if isinstance(js, dict) else 0
            if (page + 1) * page_size >= total_items or len(data) < page_size:
                break
            page += 1

        out: list[LiveStream] = []
        for ch in all_channels:
            if not isinstance(ch, dict):
                continue
            cid = str(ch.get("id", ""))
            if not cid:
                continue
            # The "cmd" field contains the actual stream command, e.g. "ffrt 1 URL"
            cmd = ch.get("cmd", "") or ""
            direct_url = _extract_url_from_cmd(cmd)
            out.append(LiveStream(
                stream_id=cid,
                name=ch.get("name", "").strip(),
                category_id=str(ch.get("tv_genre_id", "")) if ch.get("tv_genre_id") else None,
                epg_channel_id=ch.get("xmltv_id") or cid,
                logo=ch.get("logo", "") or None,
                has_archive=bool(int(ch.get("archive", 0))) if ch.get("archive") else False,
                direct_url=direct_url,
                provider_id=self._id,
            ))
        return out

    # --- VOD (Stalker's "vodb") ------------------------------------------
    async def list_vod_categories(self) -> list[VodCategory]:
        js = await self._api_call("get_categories", type_="vodb", cache_key="vod_categories")
        data = js.get("data", []) if isinstance(js, dict) else []
        out: list[VodCategory] = []
        for c in data:
            if isinstance(c, dict):
                out.append(VodCategory(
                    category_id=str(c.get("id", "")),
                    category_name=c.get("title", "") or c.get("name", ""),
                ))
        return out

    async def list_vod_streams(self, category_id: str | None = None) -> list[VodStream]:
        # Some Stalker portals don't support VOD — return empty on error
        try:
            extra = {
                "p": 0,
                "genre": category_id if category_id else "*",
                "orderby": "name",
                "sortby": "asc",
            }
            cache_key = f"vod_streams:{category_id or '_all'}"
            js = await self._api_call(
                "get_ordered_list", type_="vodb",
                extra_params=extra, cache_key=cache_key,
            )
            data = js.get("data", []) if isinstance(js, dict) else []
        except ProviderError as e:
            log.info("stalker.vod_not_supported", provider=self._id, error=str(e))
            return []

        out: list[VodStream] = []
        for v in data:
            if not isinstance(v, dict):
                continue
            vid = str(v.get("id", ""))
            if not vid:
                continue
            cmd = v.get("cmd", "") or ""
            direct_url = _extract_url_from_cmd(cmd)
            ext = "mp4"
            out.append(VodStream(
                vod_id=vid,
                name=v.get("name", "").strip(),
                category_id=str(v.get("category_id", "")) if v.get("category_id") else None,
                poster=v.get("screenshot", "") or None,
                container_extension=ext,
                direct_url=direct_url,
                provider_id=self._id,
            ))
        return out

    async def get_vod_info(self, vod_id: str) -> VodInfo | None:
        try:
            js = await self._api_call(
                "get_vod_info", type_="vodb",
                extra_params={"id": vod_id},
            )
        except ProviderError:
            return None
        if not isinstance(js, dict) or not js:
            return None
        info = js.get("info", {}) if isinstance(js, dict) else {}
        cmd = js.get("cmd", "") or ""
        direct_url = _extract_url_from_cmd(cmd)
        return VodInfo(
            vod_id=vod_id,
            name=js.get("name", "").strip(),
            plot=info.get("description") if isinstance(info, dict) else None,
            genre=info.get("genre") if isinstance(info, dict) else None,
            rating=_safe_float(info.get("rating_imdb") if isinstance(info, dict) else None),
            poster=js.get("screenshot", "") or None,
            container_extension="mp4",
            direct_url=direct_url,
            provider_id=self._id,
        )

    # --- Series -----------------------------------------------------------
    async def list_series_categories(self) -> list[SeriesCategory]:
        return []

    async def list_series(self, category_id: str | None = None) -> list[Series]:
        return []

    async def get_series_info(self, series_id: str) -> SeriesInfo | None:
        return None

    # --- URL resolution --------------------------------------------------
    async def resolve_live_stream_url(self, stream_id: str, ext: str = "ts") -> str:
        # For Stalker, create_link generates a one-time URL
        # cmd format: "ffrt 1 rtsp://..." or "ffmpeg ... URL"
        try:
            js = await self._api_call(
                "create_link", type_="itv",
                extra_params={"cmd": f"ffrt 1 {stream_id}"},
            )
            cmd = js.get("cmd", "") if isinstance(js, dict) else ""
            url = _extract_url_from_cmd(cmd)
            if url:
                return url
        except ProviderError as e:
            log.warning("stalker.create_link_failed",
                         provider=self._id, stream_id=stream_id, error=str(e))
        # Fall back: look up the channel's stored direct_url from list_live_streams
        streams = await self.list_live_streams()
        for s in streams:
            if s.stream_id == stream_id:
                return s.direct_url
        raise ProviderError(self._id, f"stream_id {stream_id} not found", permanent=True)

    async def resolve_vod_stream_url(self, vod_id: str, ext: str | None = None) -> str:
        info = await self.get_vod_info(vod_id)
        if info and info.direct_url:
            return info.direct_url
        raise ProviderError(self._id, f"vod_id {vod_id} not found", permanent=True)

    async def resolve_series_episode_url(self, episode_id: str, ext: str | None = None) -> str:
        raise ProviderError(self._id, "series not supported for Stalker provider", permanent=True)

    # --- EPG (Stalker has its own EPG endpoint) --------------------------
    async def get_epg(self, channel_id: str | None = None) -> list[EpgProgramme]:
        from datetime import datetime
        if not channel_id:
            return []
        try:
            js = await self._api_call(
                "get_short_epg", type_="itv",
                extra_params={"ch_id": channel_id, "size": 100},
                cache_key=f"epg:{channel_id}",
            )
            data = js.get("data", []) if isinstance(js, dict) else []
        except ProviderError:
            return []
        out: list[EpgProgramme] = []
        for p in data:
            if not isinstance(p, dict):
                continue
            try:
                start = datetime.fromtimestamp(int(p.get("start_timestamp", 0)), tz=UTC)
                end = datetime.fromtimestamp(int(p.get("stop_timestamp", 0)), tz=UTC)
                out.append(EpgProgramme(
                    start=start,
                    end=end,
                    title=p.get("name", ""),
                    description=p.get("descr", "") or None,
                    category=p.get("category", "") or None,
                    epg_channel_id=channel_id,
                ))
            except (ValueError, TypeError):
                continue
        return out


# =============================================================================
# Helpers
# =============================================================================
def _extract_url_from_cmd(cmd: str) -> str:
    """Extract a URL from a Stalker stream command.

    Stalker commands look like:
      "ffrt 1 http://stream.example.com/path"
      "ffmpeg ... http://stream.example.com/path"
      "rtsp://stream.example.com/path"

    We just look for the http:// or https:// or rtsp:// token.
    """
    if not cmd:
        return ""
    for scheme in ("https://", "http://", "rtsp://", "udp://", "rtp://"):
        idx = cmd.find(scheme)
        if idx >= 0:
            return cmd[idx:].strip()
    return ""


def _safe_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None
