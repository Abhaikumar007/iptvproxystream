"""Catalog snapshot — in-memory aggregated view of all providers' content.

This is the bridge between the Provider abstraction (Phase 2) and the
inbound API emulations (Phase 3+) and merger (Phase 4).

Phase 4 update: the catalog now runs the merger after fetching from providers,
producing UnifiedChannel / UnifiedVod / UnifiedSeries objects with stable
unified IDs. Inbound APIs (Xtream, M3U, Stalker) see only unified content.

The snapshot is refreshed on a configurable interval
(`catalog_refresh_interval_seconds`, default 1h) by a background task, and
on-demand via refresh_now() (used by the admin "Refresh catalog" button).

Phase 5+: Provider fetching is fully parallelized — all providers are
fetched concurrently via asyncio.gather, and within each provider the
categories, streams, VOD, and series calls are also parallelized. This
reduces startup time from (N_providers x 6 x avg_latency) to roughly
(max latency across all providers). For 11 providers with 500ms avg API
latency, this is ~2-5s instead of ~33s.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime

import structlog

import providers.registry as pr_module
from aggregator.merger import (
    CategoryMerger,
    ChannelMerger,
    SeriesMerger,
    UnifiedCategory,
    UnifiedChannel,
    UnifiedSeries,
    UnifiedVod,
    VodMerger,
)
from config import settings
from providers.models import (
    LiveStream,
    Series,
    SeriesInfo,
    VodInfo,
    VodStream,
)


# At module load time, _pr_singleton and pr_module.provider_registry point to
# the same object. Tests can swap pr_module.provider_registry; we use the
# module-attribute lookup at runtime so we always see the current singleton.
def _get_registry():
    return pr_module.provider_registry


log = structlog.get_logger("proxystream.aggregator.catalog")


# =============================================================================
# Provider data container for parallel fetching
# =============================================================================
@dataclass
class _ProviderData:
    """Data fetched from one provider, returned by the parallel fetch helper."""
    pid: str
    priority: int
    weight: int
    live_cats: list[tuple[str, str, str]]  # (pid, orig_cat_id, name)
    live_streams: list[LiveStream]
    vod_cats: list[tuple[str, str, str]]
    vod_streams: list[VodStream]
    series_cats: list[tuple[str, str, str]]
    series: list[Series]


# =============================================================================
# Snapshot dataclass
# =============================================================================
@dataclass
class CatalogSnapshot:
    """Frozen point-in-time view of the aggregated + merged catalog."""
    # Unified content (what inbound APIs serve)
    unified_channels: list[UnifiedChannel] = field(default_factory=list)
    unified_vod: list[UnifiedVod] = field(default_factory=list)
    unified_series: list[UnifiedSeries] = field(default_factory=list)
    unified_live_categories: list[UnifiedCategory] = field(default_factory=list)
    unified_vod_categories: list[UnifiedCategory] = field(default_factory=list)
    unified_series_categories: list[UnifiedCategory] = field(default_factory=list)

    # Lazy-populated caches: (provider_id, original_id) -> extended info
    vod_info_cache: dict[tuple[str, str], VodInfo] = field(default_factory=dict)
    series_info_cache: dict[tuple[str, str], SeriesInfo] = field(default_factory=dict)

    fetched_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def age_seconds(self) -> float:
        return (datetime.now(UTC) - self.fetched_at).total_seconds()


# =============================================================================
# Parallel provider data fetcher
# =============================================================================
async def _fetch_provider_data(provider) -> _ProviderData | None:
    """Fetch all data from one provider. All internal API calls are
    parallelized via asyncio.gather for maximum speed.

    Returns a _ProviderData object, or None if the provider failed entirely.
    """
    pid = provider.provider_id
    try:
        live_cats_task = provider.list_live_categories()
        live_streams_task = provider.list_live_streams()
        vod_cats_task = provider.list_vod_categories()
        vod_streams_task = provider.list_vod_streams()
        series_cats_task = provider.list_series_categories()
        series_task = provider.list_series()

        # Run all 6 API calls in parallel
        (live_cats, live_streams, vod_cats, vod_streams,
         series_cats, series_list) = await asyncio.gather(
            live_cats_task, live_streams_task,
            vod_cats_task, vod_streams_task,
            series_cats_task, series_task,
            return_exceptions=True,
        )

        # Handle individual failures gracefully
        if isinstance(live_cats, BaseException):
            log.warning("catalog.section_failed", provider=pid, section="live_categories", error=str(live_cats))
            live_cats = []
        if isinstance(live_streams, BaseException):
            log.warning("catalog.section_failed", provider=pid, section="live_streams", error=str(live_streams))
            live_streams = []
        if isinstance(vod_cats, BaseException):
            log.warning("catalog.section_failed", provider=pid, section="vod_categories", error=str(vod_cats))
            vod_cats = []
        if isinstance(vod_streams, BaseException):
            log.warning("catalog.section_failed", provider=pid, section="vod_streams", error=str(vod_streams))
            vod_streams = []
        if isinstance(series_cats, BaseException):
            log.warning("catalog.section_failed", provider=pid, section="series_categories", error=str(series_cats))
            series_cats = []
        if isinstance(series_list, BaseException):
            log.warning("catalog.section_failed", provider=pid, section="series", error=str(series_list))
            series_list = []

        return _ProviderData(
            pid=pid,
            priority=provider.priority,
            weight=provider.weight,
            live_cats=[(pid, c.category_id, c.category_name) for c in live_cats],
            live_streams=list(live_streams),
            vod_cats=[(pid, c.category_id, c.category_name) for c in vod_cats],
            vod_streams=list(vod_streams),
            series_cats=[(pid, c.category_id, c.category_name) for c in series_cats],
            series=list(series_list),
        )
    except Exception as e:
        log.warning("catalog.provider_failed",
                     provider=pid, error=str(e), exc_info=True)
        return None


# =============================================================================
# Manager
# =============================================================================
class CatalogManager:
    """Fetches + caches the aggregated catalog from all providers."""

    def __init__(self) -> None:
        self._snapshot: CatalogSnapshot | None = None
        self._lock = asyncio.Lock()
        self._refresh_task: asyncio.Task | None = None

    # --- Snapshot access --------------------------------------------------
    @property
    def snapshot(self) -> CatalogSnapshot:
        if self._snapshot is None:
            return CatalogSnapshot()
        return self._snapshot

    def is_ready(self) -> bool:
        return self._snapshot is not None

    # --- Refresh ----------------------------------------------------------
    async def refresh_now(self) -> CatalogSnapshot:
        """Force a refresh. Returns the new snapshot. Concurrent refreshes
        are coalesced via a lock."""
        async with self._lock:
            log.info("catalog.refreshing")

            new = CatalogSnapshot()

            # Fetch ALL providers in parallel using asyncio.gather.
            # Each provider's internal calls (categories, streams, VOD, series)
            # are also parallelized via asyncio.gather.
            provider_data_list: list[_ProviderData | None] = await asyncio.gather(
                *[_fetch_provider_data(p) for p in _get_registry().active()],
                return_exceptions=True,
            )

            all_live_cats: list[tuple[str, str, str]] = []
            all_live_streams: list[LiveStream] = []
            all_vod_cats: list[tuple[str, str, str]] = []
            all_vod_streams: list[VodStream] = []
            all_series_cats: list[tuple[str, str, str]] = []
            all_series: list[Series] = []
            provider_priorities: dict[str, tuple[int, int]] = {}

            for result in provider_data_list:
                if result is None:
                    continue
                if isinstance(result, BaseException):
                    log.warning("catalog.provider_fetch_error", error=str(result))
                    continue
                pd: _ProviderData = result
                provider_priorities[pd.pid] = (pd.priority, pd.weight)
                all_live_cats.extend(pd.live_cats)
                all_live_streams.extend(pd.live_streams)
                all_vod_cats.extend(pd.vod_cats)
                all_vod_streams.extend(pd.vod_streams)
                all_series_cats.extend(pd.series_cats)
                all_series.extend(pd.series)
                log.info("catalog.provider_fetched",
                          provider=pd.pid,
                          live_categories=len(pd.live_cats),
                          live_streams=len(pd.live_streams),
                          vod_categories=len(pd.vod_cats),
                          vod_streams=len(pd.vod_streams),
                          series=len(pd.series))

            # --- Merge categories first (channels/VOD/series need unified category IDs) ---
            cat_merger = CategoryMerger()
            new.unified_live_categories = cat_merger.merge(all_live_cats)
            new.unified_vod_categories = cat_merger.merge(all_vod_cats)
            new.unified_series_categories = cat_merger.merge(all_series_cats)

            # Build lookup maps: (provider_id, original_cat_id) -> unified_cat_id
            live_cat_map: dict[tuple[str, str], str] = {}
            for uc in new.unified_live_categories:
                for pid, orig_id in uc.sources.items():
                    live_cat_map[(pid, orig_id)] = uc.unified_id

            vod_cat_map: dict[tuple[str, str], str] = {}
            for uc in new.unified_vod_categories:
                for pid, orig_id in uc.sources.items():
                    vod_cat_map[(pid, orig_id)] = uc.unified_id

            series_cat_map: dict[tuple[str, str], str] = {}
            for uc in new.unified_series_categories:
                for pid, orig_id in uc.sources.items():
                    series_cat_map[(pid, orig_id)] = uc.unified_id

            # --- Merge channels ---
            ch_merger = ChannelMerger()
            new.unified_channels = ch_merger.merge(all_live_streams)
            # Pre-build (provider_id, stream_id) → category_id index for O(1) lookup
            live_cat_by_source: dict[tuple[str, str], str | None] = {
                (s.provider_id, s.stream_id): s.category_id for s in all_live_streams
            }
            # Stamp each source with provider priority + rewrite category_id to unified form
            for uc in new.unified_channels:
                for src in uc.sources:
                    prio, w = provider_priorities.get(src.provider_id, (100, 1))
                    src.priority = prio
                    src.weight = w
                # Pick best source's category for the unified channel
                best = uc.best_source()
                if best is not None:
                    orig_cat = live_cat_by_source.get((best.provider_id, best.stream_id))
                    if orig_cat:
                        uc.category_id = live_cat_map.get((best.provider_id, orig_cat))

            # --- Merge VOD ---
            vod_merger = VodMerger()
            new.unified_vod = vod_merger.merge(all_vod_streams)
            # Pre-build (provider_id, vod_id) → category_id index
            vod_cat_by_source: dict[tuple[str, str], str | None] = {
                (v.provider_id, v.vod_id): v.category_id for v in all_vod_streams
            }
            for uv in new.unified_vod:
                for src in uv.sources:
                    prio, w = provider_priorities.get(src.provider_id, (100, 1))
                    src.priority = prio
                    src.weight = w
                best = uv.best_source()
                if best is not None:
                    orig_cat = vod_cat_by_source.get((best.provider_id, best.vod_id))
                    if orig_cat:
                        uv.category_id = vod_cat_map.get((best.provider_id, orig_cat))

            # --- Merge series ---
            series_merger = SeriesMerger()
            new.unified_series = series_merger.merge(all_series)
            # Pre-build (provider_id, series_id) → category_id index
            series_cat_by_source: dict[tuple[str, str], str | None] = {
                (s.provider_id, s.series_id): s.category_id for s in all_series
            }
            for us in new.unified_series:
                for src in us.sources:
                    prio, w = provider_priorities.get(src.provider_id, (100, 1))
                    src.priority = prio
                    src.weight = w
                best = us.best_source()
                if best is not None:
                    orig_cat = series_cat_by_source.get((best.provider_id, best.series_id))
                    if orig_cat:
                        us.category_id = series_cat_map.get((best.provider_id, orig_cat))

            self._snapshot = new
            log.info("catalog.refreshed",
                      live_categories=len(new.unified_live_categories),
                      live_channels=len(new.unified_channels),
                      vod_categories=len(new.unified_vod_categories),
                      vod_titles=len(new.unified_vod),
                      series_categories=len(new.unified_series_categories),
                      series=len(new.unified_series),
                      age=int(new.age_seconds()))
            return new

    # --- Background task --------------------------------------------------
    async def start_background_refresh(self) -> None:
        """Spawn the periodic refresh task. Idempotent."""
        if self._refresh_task is not None and not self._refresh_task.done():
            return

        async def _loop():
            while True:
                try:
                    await asyncio.sleep(settings.catalog_refresh_interval_seconds)
                    await self.refresh_now()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.error("catalog.refresh_failed", error=str(e), exc_info=True)

        self._refresh_task = asyncio.create_task(_loop(), name="catalog-refresh")
        log.info("catalog.background_started",
                  interval=settings.catalog_refresh_interval_seconds)

    async def stop_background_refresh(self) -> None:
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
            self._refresh_task = None

    # --- Lookups used by inbound APIs ------------------------------------
    # Categories
    def list_live_categories(self) -> list[UnifiedCategory]:
        return self.snapshot.unified_live_categories

    def list_vod_categories(self) -> list[UnifiedCategory]:
        return self.snapshot.unified_vod_categories

    def list_series_categories(self) -> list[UnifiedCategory]:
        return self.snapshot.unified_series_categories

    # Channels
    def list_live_streams(self, category_id: str | None = None) -> list[UnifiedChannel]:
        channels = self.snapshot.unified_channels
        if category_id is None:
            return channels
        return [c for c in channels if c.category_id == category_id]

    def find_live_stream(self, unified_id: str) -> UnifiedChannel | None:
        for c in self.snapshot.unified_channels:
            if c.unified_id == unified_id:
                return c
        return None

    # VOD
    def list_vod_streams(self, category_id: str | None = None) -> list[UnifiedVod]:
        vods = self.snapshot.unified_vod
        if category_id is None:
            return vods
        return [v for v in vods if v.category_id == category_id]

    def find_vod(self, unified_id: str) -> UnifiedVod | None:
        for v in self.snapshot.unified_vod:
            if v.unified_id == unified_id:
                return v
        return None

    # Series
    def list_series(self, category_id: str | None = None) -> list[UnifiedSeries]:
        series = self.snapshot.unified_series
        if category_id is None:
            return series
        return [s for s in series if s.category_id == category_id]

    def find_series(self, unified_id: str) -> UnifiedSeries | None:
        for s in self.snapshot.unified_series:
            if s.unified_id == unified_id:
                return s
        return None

    # --- VOD search + pagination + filtering (Phase 9) -------------------
    def search_vod(
        self,
        query: str | None = None,
        *,
        category_id: str | None = None,
        year: int | None = None,
        genre: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        """Search VOD by title (fuzzy), filter by category/year/genre, paginate.

        Returns {"items": [...], "total": N, "limit": L, "offset": O}.
        """
        from rapidfuzz import fuzz

        vods = self.snapshot.unified_vod

        # Apply filters
        if category_id is not None:
            vods = [v for v in vods if v.category_id == category_id]
        if year is not None:
            vods = [v for v in vods if v.year == year]
        if genre is not None:
            genre_lower = genre.lower()
            vods = [v for v in vods if v.genre and genre_lower in v.genre.lower()]

        # Fuzzy search by title
        if query:
            query_norm = query.lower().strip()
            scored = []
            for v in vods:
                score = fuzz.token_set_ratio(query_norm, v.normalized_name)
                if score >= 60:  # minimum relevance threshold
                    scored.append((score, v))
            scored.sort(key=lambda x: -x[0])
            vods = [v for _, v in scored]

        total = len(vods)
        # Paginate
        page = vods[offset:offset + limit]
        return {
            "items": page,
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    def search_series(
        self,
        query: str | None = None,
        *,
        category_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        """Search series by title (fuzzy), filter by category, paginate."""
        from rapidfuzz import fuzz

        series = self.snapshot.unified_series

        if category_id is not None:
            series = [s for s in series if s.category_id == category_id]

        if query:
            query_norm = query.lower().strip()
            scored = []
            for s in series:
                score = fuzz.token_set_ratio(query_norm, s.normalized_name)
                if score >= 60:
                    scored.append((score, s))
            scored.sort(key=lambda x: -x[0])
            series = [s for _, s in scored]

        total = len(series)
        page = series[offset:offset + limit]
        return {
            "items": page,
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    def list_vod_years(self) -> list[int]:
        """Return distinct years present in the VOD library, sorted desc."""
        years = {v.year for v in self.snapshot.unified_vod if v.year}
        return sorted(years, reverse=True)

    def list_vod_genres(self) -> list[str]:
        """Return distinct genres present in the VOD library, sorted."""
        genres: set[str] = set()
        for v in self.snapshot.unified_vod:
            if v.genre:
                # Genres can be comma-separated
                for g in v.genre.split(","):
                    g = g.strip()
                    if g:
                        genres.add(g)
        return sorted(genres)

    # Extended info — fetched on demand from the underlying provider
    async def get_vod_info(self, unified_id: str) -> VodInfo | None:
        uv = self.find_vod(unified_id)
        if uv is None:
            return None
        best = uv.best_source()
        if best is None:
            return None
        cache_key = (best.provider_id, best.vod_id)

        if cache_key in self.snapshot.vod_info_cache:
            return self.snapshot.vod_info_cache[cache_key]

        provider = _get_registry().get(best.provider_id)
        if provider is None:
            return None

        try:
            info = await provider.get_vod_info(best.vod_id)
        except Exception as e:
            log.warning("catalog.vod_info_failed",
                         provider=best.provider_id, vod_id=best.vod_id, error=str(e))
            return None

        if info is not None:
            # Stamp unified_id so the inbound API can echo it
            info = info.model_copy(update={"vod_id": unified_id, "provider_id": best.provider_id})
            self.snapshot.vod_info_cache[cache_key] = info
        return info

    async def get_series_info(self, unified_id: str) -> SeriesInfo | None:
        us = self.find_series(unified_id)
        if us is None:
            return None
        best = us.best_source()
        if best is None:
            return None
        cache_key = (best.provider_id, best.series_id)

        if cache_key in self.snapshot.series_info_cache:
            return self.snapshot.series_info_cache[cache_key]

        provider = _get_registry().get(best.provider_id)
        if provider is None:
            return None

        try:
            info = await provider.get_series_info(best.series_id)
        except Exception as e:
            log.warning("catalog.series_info_failed",
                         provider=best.provider_id, series_id=best.series_id, error=str(e))
            return None

        if info is not None:
            info = self._rewrite_series_info_ids(info, best.provider_id, unified_id)
            self.snapshot.series_info_cache[cache_key] = info
        return info

    def _rewrite_series_info_ids(
        self, info: SeriesInfo, pid: str, unified_series_id: str
    ) -> SeriesInfo:
        """Rewrite episode IDs to unified form so /series/{u}/{p}/{episode_id}.{ext}
        can route back to the right provider."""
        new_seasons: list = []
        for season in info.seasons:
            new_eps = []
            for ep in season.episodes:
                unified_ep_id = f"{pid}:{ep.episode_id}"
                new_ep = ep.model_copy(update={
                    "episode_id": unified_ep_id,
                })
                new_eps.append(new_ep)
            new_seasons.append(season.model_copy(update={"episodes": new_eps}))
        return info.model_copy(update={
            "series_id": unified_series_id,
            "provider_id": pid,
            "seasons": new_seasons,
        })


# --- Module-level singleton -----------------------------------------------
catalog_manager = CatalogManager()
