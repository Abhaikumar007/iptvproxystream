"""EPG aggregation — fetch, merge, and serve XMLTV EPG data.

Fetches XMLTV files from multiple configurable URLs (settings.epg_source_urls),
parses them, merges programmes by channel tvg-id, and serves the merged result
at /epg.xml and /xmltv.

Caching strategy:
  - In-memory: programmes indexed by tvg-id for fast lookup
  - On-disk: full merged XMLTV written to settings.epg_cache_path
  - Background task refreshes every settings.epg_refresh_interval_seconds (12h)
  - On startup: load from disk cache if available (fast boot), then refresh

The Stalker portal's get_short_epg action also reads from here to serve
per-channel EPG to STB Emulator / OTT Navigator clients.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import httpx
import structlog
from lxml import etree

from config import settings

log = structlog.get_logger("proxystream.epg")


# =============================================================================
# Data models
# =============================================================================
class EpgProgramme:
    """One EPG programme entry."""
    __slots__ = ("category", "desc", "end", "icon", "start", "title", "tvg_id")

    def __init__(
        self,
        *,
        start: datetime,
        end: datetime,
        title: str,
        desc: str = "",
        category: str = "",
        tvg_id: str = "",
        icon: str = "",
    ):
        self.start = start
        self.end = end
        self.title = title
        self.desc = desc
        self.category = category
        self.tvg_id = tvg_id
        self.icon = icon

    def to_xmltv(self, parent: etree._Element) -> etree._Element:
        """Append this programme as an XMLTV <programme> element."""
        el = etree.SubElement(parent, "programme")
        el.set("start", _format_xmltv_time(self.start))
        el.set("stop", _format_xmltv_time(self.end))
        el.set("channel", self.tvg_id)
        title_el = etree.SubElement(el, "title")
        title_el.text = self.title
        title_el.set("lang", "en")
        if self.desc:
            desc_el = etree.SubElement(el, "desc")
            desc_el.text = self.desc
            desc_el.set("lang", "en")
        if self.category:
            cat_el = etree.SubElement(el, "category")
            cat_el.text = self.category
            cat_el.set("lang", "en")
        if self.icon:
            icon_el = etree.SubElement(el, "icon")
            icon_el.set("src", self.icon)
        return el


class EpgChannel:
    """One channel entry from the <channel> elements in XMLTV."""
    __slots__ = ("display_names", "icons", "tvg_id")

    def __init__(self, tvg_id: str):
        self.tvg_id = tvg_id
        self.display_names: list[str] = []
        self.icons: list[str] = []

    def to_xmltv(self, parent: etree._Element) -> etree._Element:
        el = etree.SubElement(parent, "channel")
        el.set("id", self.tvg_id)
        for name in self.display_names:
            n = etree.SubElement(el, "display-name")
            n.text = name
            n.set("lang", "en")
        for icon in self.icons:
            i = etree.SubElement(el, "icon")
            i.set("src", icon)
        return el


# =============================================================================
# EPG snapshot
# =============================================================================
class EpgSnapshot:
    """Frozen point-in-time view of the merged EPG."""
    def __init__(self) -> None:
        # tvg_id -> list of programmes (sorted by start time)
        self.programmes: dict[str, list[EpgProgramme]] = defaultdict(list)
        # tvg_id -> EpgChannel
        self.channels: dict[str, EpgChannel] = {}
        # Source URLs we successfully fetched from
        self.sources_fetched: list[str] = []
        # Source URLs that failed
        self.sources_failed: dict[str, str] = {}  # url -> error
        self.fetched_at: datetime | None = None

    def is_ready(self) -> bool:
        return self.fetched_at is not None

    def age_seconds(self) -> float:
        if self.fetched_at is None:
            return float("inf")
        return (datetime.now(tz=UTC) - self.fetched_at).total_seconds()

    def total_programmes(self) -> int:
        return sum(len(v) for v in self.programmes.values())

    def total_channels(self) -> int:
        return len(self.channels)

    def get_programmes_for_channel(self, tvg_id: str, *, limit: int | None = None) -> list[EpgProgramme]:
        """Return programmes for a channel, sorted by start time. Empty if no EPG."""
        progs = self.programmes.get(tvg_id, [])
        if not progs:
            return []
        # Already sorted on insert, but just in case
        out = sorted(progs, key=lambda p: p.start)
        if limit is not None:
            return out[:limit]
        return out

    def get_now_playing(self, tvg_id: str) -> EpgProgramme | None:
        """Return the programme currently airing on the given channel, or None."""
        now = datetime.now(tz=UTC)
        for p in self.programmes.get(tvg_id, []):
            if p.start <= now <= p.end:
                return p
        return None


# =============================================================================
# EPG manager
# =============================================================================
class EpgManager:
    """Fetches, merges, caches, and serves EPG data."""

    def __init__(self) -> None:
        self._snapshot: EpgSnapshot = EpgSnapshot()
        self._lock = asyncio.Lock()
        self._refresh_task: asyncio.Task | None = None

    @property
    def snapshot(self) -> EpgSnapshot:
        return self._snapshot

    # --- Fetch + merge ----------------------------------------------------
    async def refresh_now(self) -> EpgSnapshot:
        """Force a refresh from all configured EPG sources. Concurrent-safe."""
        async with self._lock:
            log.info("epg.refreshing",
                      sources=settings.epg_source_urls,
                      cache_path=str(settings.epg_cache_path))

            new = EpgSnapshot()
            sources = list(settings.epg_source_urls)

            for url in sources:
                try:
                    xml_bytes = await self._fetch_one(url)
                    self._parse_xmltv(xml_bytes, new)
                    new.sources_fetched.append(url)
                    log.info("epg.source_fetched",
                              url=url,
                              channels=len(new.channels),
                              programmes=new.total_programmes())
                except Exception as e:
                    new.sources_failed[url] = str(e)
                    log.warning("epg.source_failed",
                                 url=url, error=str(e))

            # Sort programmes per channel by start time
            for tvg_id in list(new.programmes.keys()):
                new.programmes[tvg_id].sort(key=lambda p: p.start)

            new.fetched_at = datetime.now(tz=UTC)
            self._snapshot = new

            # Persist to disk for fast boot
            await self._save_to_disk()

            log.info("epg.refreshed",
                      sources_ok=len(new.sources_fetched),
                      sources_failed=len(new.sources_failed),
                      total_channels=new.total_channels(),
                      total_programmes=new.total_programmes(),
                      age_seconds=int(new.age_seconds()))
            return new

    async def _fetch_one(self, url: str) -> bytes:
        """Fetch one XMLTV URL. Returns raw bytes."""
        timeout = httpx.Timeout(
            connect=settings.upstream_connect_timeout_seconds,
            read=60.0,  # EPG files can be large
            write=10.0,
            pool=settings.upstream_connect_timeout_seconds,
        )
        async with httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=True,
            headers={"User-Agent": settings.upstream_user_agent},
        ) as client:
            resp = await client.get(url)
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code}")
            return resp.content

    def _parse_xmltv(self, xml_bytes: bytes, snapshot: EpgSnapshot) -> None:
        """Parse XMLTV bytes and merge into the snapshot.

        XMLTV format:
          <tv>
            <channel id="bbc1">
              <display-name>BBC One</display-name>
              <icon src="http://..."/>
            </channel>
            <programme start="20210101000000 +0000" stop="20210101003000 +0000" channel="bbc1">
              <title>News</title>
              <desc>...</desc>
              <category>News</category>
            </programme>
          </tv>
        """
        # lxml is forgiving with encoding declarations etc.
        parser = etree.XMLParser(recover=True, resolve_entities=False)
        try:
            tree = etree.fromstring(xml_bytes, parser=parser)
        except Exception as e:
            raise RuntimeError(f"XML parse error: {e}") from e

        if tree is None:
            raise RuntimeError("XML parse returned None")

        # Parse <channel> elements
        for ch_el in tree.iterfind("channel"):
            tvg_id = ch_el.get("id", "").strip()
            if not tvg_id:
                continue
            if tvg_id not in snapshot.channels:
                snapshot.channels[tvg_id] = EpgChannel(tvg_id=tvg_id)
            ch = snapshot.channels[tvg_id]
            for dn in ch_el.iterfind("display-name"):
                if dn.text:
                    ch.display_names.append(dn.text.strip())
            for icon in ch_el.iterfind("icon"):
                src = icon.get("src", "").strip()
                if src:
                    ch.icons.append(src)

        # Parse <programme> elements
        for prog_el in tree.iterfind("programme"):
            tvg_id = prog_el.get("channel", "").strip()
            if not tvg_id:
                continue
            start = _parse_xmltv_time(prog_el.get("start", ""))
            stop = _parse_xmltv_time(prog_el.get("stop", ""))
            if start is None or stop is None:
                continue
            title_el = prog_el.find("title")
            title = (title_el.text or "").strip() if title_el is not None else ""
            if not title:
                continue
            desc_el = prog_el.find("desc")
            desc = (desc_el.text or "").strip() if desc_el is not None else ""
            cat_el = prog_el.find("category")
            category = (cat_el.text or "").strip() if cat_el is not None else ""
            icon_el = prog_el.find("icon")
            icon = icon_el.get("src", "").strip() if icon_el is not None else ""

            snapshot.programmes[tvg_id].append(EpgProgramme(
                start=start,
                end=stop,
                title=title,
                desc=desc,
                category=category,
                tvg_id=tvg_id,
                icon=icon,
            ))

    # --- Disk cache -------------------------------------------------------
    async def _save_to_disk(self) -> None:
        """Write the merged EPG to settings.epg_cache_path as XMLTV."""
        try:
            xml_bytes = self._serialize_xmltv()
            path = Path(settings.epg_cache_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            # aiofiles for async write
            import aiofiles
            async with aiofiles.open(path, "wb") as f:
                await f.write(xml_bytes)
            log.debug("epg.cache_saved",
                       path=str(path), bytes=len(xml_bytes))
        except Exception as e:
            log.warning("epg.cache_save_failed", error=str(e))

    async def _load_from_disk(self) -> bool:
        """Load EPG from disk cache if available. Returns True if loaded."""
        path = Path(settings.epg_cache_path)
        if not path.exists():  # noqa: ASYNC240
            return False
        try:
            import aiofiles
            async with aiofiles.open(path, "rb") as f:
                xml_bytes = await f.read()
            new = EpgSnapshot()
            self._parse_xmltv(xml_bytes, new)
            for tvg_id in list(new.programmes.keys()):
                new.programmes[tvg_id].sort(key=lambda p: p.start)
            new.fetched_at = datetime.now(tz=UTC)  # mark as loaded
            self._snapshot = new
            log.info("epg.cache_loaded",
                      path=str(path),
                      channels=new.total_channels(),
                      programmes=new.total_programmes())
            return True
        except Exception as e:
            log.warning("epg.cache_load_failed", error=str(e))
            return False

    # --- Serialization ----------------------------------------------------
    def _serialize_xmltv(self) -> bytes:
        """Serialize the snapshot back to XMLTV bytes."""
        root = etree.Element("tv")
        root.set("generator-info-name", "ProxyStream")
        root.set("generator-info-url", "https://github.com/proxystream")
        # Channels first
        for tvg_id in sorted(self._snapshot.channels.keys()):
            self._snapshot.channels[tvg_id].to_xmltv(root)
        # Programmes
        for tvg_id in sorted(self._snapshot.programmes.keys()):
            for prog in self._snapshot.programmes[tvg_id]:
                prog.to_xmltv(root)
        return etree.tostring(root, xml_declaration=True, encoding="utf-8", pretty_print=False)

    def get_xmltv_bytes(self) -> bytes:
        """Return the current snapshot as XMLTV bytes (for /epg.xml endpoint)."""
        return self._serialize_xmltv()

    # --- Background task --------------------------------------------------
    async def start_background_refresh(self, *, skip_initial: bool = False) -> None:
        """Spawn the periodic refresh task. Idempotent.

        On startup: try to load from disk cache first (fast), then refresh
        from sources in the background.
        """
        if self._refresh_task is not None and not self._refresh_task.done():
            return

        # Try disk cache first
        if not skip_initial:
            loaded = await self._load_from_disk()
            if not loaded:
                # No cache — refresh immediately
                try:
                    await self.refresh_now()
                except Exception as e:
                    log.error("epg.initial_refresh_failed", error=str(e))

        async def _loop():
            while True:
                try:
                    await asyncio.sleep(settings.epg_refresh_interval_seconds)
                    await self.refresh_now()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.error("epg.refresh_failed", error=str(e), exc_info=True)

        self._refresh_task = asyncio.create_task(_loop(), name="epg-refresh")
        log.info("epg.background_started",
                  interval=settings.epg_refresh_interval_seconds)

    async def stop_background_refresh(self) -> None:
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
            self._refresh_task = None

    # --- Lookups used by inbound APIs ------------------------------------
    def get_programmes(self, tvg_id: str, *, limit: int | None = None) -> list[EpgProgramme]:
        """Return programmes for a channel, sorted by start time."""
        return self._snapshot.get_programmes_for_channel(tvg_id, limit=limit)

    def get_now_playing(self, tvg_id: str) -> EpgProgramme | None:
        return self._snapshot.get_now_playing(tvg_id)

    def get_status(self) -> dict:
        """Return a status dict for the admin dashboard."""
        return {
            "ready": self._snapshot.is_ready(),
            "fetched_at": (
                self._snapshot.fetched_at.isoformat() if self._snapshot.fetched_at else None
            ),
            "age_seconds": int(self._snapshot.age_seconds()) if self._snapshot.is_ready() else None,
            "total_channels": self._snapshot.total_channels(),
            "total_programmes": self._snapshot.total_programmes(),
            "sources": {
                "configured": list(settings.epg_source_urls),
                "fetched": self._snapshot.sources_fetched,
                "failed": self._snapshot.sources_failed,
            },
        }


# =============================================================================
# Helpers
# =============================================================================
def _parse_xmltv_time(s: str) -> datetime | None:
    """Parse an XMLTV time string like '20210101000000 +0000' or '20210101000000Z'.

    Returns a timezone-aware datetime, or None if parsing fails.
    """
    if not s:
        return None
    s = s.strip()
    # Common formats:
    #   20210101000000 +0000
    #   20210101000000Z
    #   20210101000000
    for fmt in ("%Y%m%d%H%M%S %z", "%Y%m%d%H%M%S%z", "%Y%m%d%H%M%S"):
        try:
            dt = datetime.strptime(s, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt
        except ValueError:
            continue
    # Try with Z suffix
    if s.endswith("Z"):
        try:
            dt = datetime.strptime(s[:-1], "%Y%m%d%H%M%S")
            return dt.replace(tzinfo=UTC)
        except ValueError:
            pass
    return None


def _format_xmltv_time(dt: datetime) -> str:
    """Format a datetime as an XMLTV time string: '20210101000000 +0000'."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    # XMLTV uses +0000 format (not +00:00)
    offset = dt.strftime("%z") or "+0000"
    return dt.strftime("%Y%m%d%H%M%S ") + offset


# --- Module-level singleton -----------------------------------------------
epg_manager = EpgManager()
