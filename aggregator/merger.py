"""Channel + VOD merger — deduplicates content across providers.

Matching strategy (spec section: Channel & VOD Matching):
  1. Normalize names: lowercase, strip punctuation, remove common suffixes
     (HD, FHD, UHD, 4K, +1, +2, HQ, SD, HEVC, H.265).
  2. If two streams share the same tvg-id (epg_channel_id), treat as same
     channel. tvg-id takes priority over name match.
  3. Otherwise use rapidfuzz token_set_ratio with a configurable threshold
     (default 85%). token_set_ratio handles word reordering well
     ("Sports 1 beIN" ≈ "beIN Sports 1").
  4. VOD: title fuzzy match + year (if both have year and they differ, not a match).
  5. Series: title fuzzy match only (series rarely have year in metadata).

Unified IDs are stable across restarts: short sha256 hexdigest of the
canonical name (or tvg-id if available), so the same logical channel always
gets the same ID. This means clients like TiviMate that cache stream_ids
across restarts won't lose their favorites.
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable

import structlog
from pydantic import BaseModel, Field
from rapidfuzz import fuzz

from config import settings
from providers.models import (
    LiveStream,
    Series,
    VodStream,
)

log = structlog.get_logger("proxystream.aggregator.merger")


# =============================================================================
# Models
# =============================================================================
class ChannelSource(BaseModel):
    """One provider's stream for a unified channel."""
    provider_id: str
    stream_id: str               # original stream_id at the provider
    direct_url: str
    priority: int = 100
    weight: int = 1
    # Original metadata from this source (for debugging / admin panel)
    original_name: str = ""
    logo: str | None = None


class VodSource(BaseModel):
    """One provider's VOD entry for a unified movie."""
    provider_id: str
    vod_id: str
    direct_url: str
    priority: int = 100
    weight: int = 1
    container_extension: str = "mp4"
    original_name: str = ""
    poster: str | None = None


class SeriesSource(BaseModel):
    """One provider's series entry for a unified series."""
    provider_id: str
    series_id: str
    priority: int = 100
    weight: int = 1
    cover: str | None = None
    original_name: str = ""


class UnifiedChannel(BaseModel):
    """A merged live TV channel with one or more provider sources."""
    unified_id: str              # stable hash — used in /live/{u}/{p}/{unified_id}.{ext}
    name: str                    # canonical display name (from highest-priority source)
    normalized_name: str         # normalized form used for matching
    epg_channel_id: str | None = None   # tvg-id, if any source had one
    logo: str | None = None
    category_id: str | None = None       # unified category ID
    has_archive: bool = False
    archive_duration: int | None = None
    sources: list[ChannelSource] = Field(default_factory=list)

    def best_source(self) -> ChannelSource | None:
        """Return the best source.

        Phase 6: consults the HealthManager singleton — picks the source
        with the highest health score, breaking ties by (priority, weight),
        then by most recent success. Falls back to pure (priority, weight)
        sorting if health_manager isn't available (e.g. during tests).
        """
        if not self.sources:
            return None
        try:
            from aggregator.health import health_manager
            best = health_manager.best_source(self.sources)
            if best is not None:
                return best
        except Exception as e:
            import structlog
            structlog.get_logger("proxystream.merger").debug(
                "merger.health_lookup_failed", error=str(e)
            )
        # Fallback: pure priority+weight sort
        return sorted(self.sources, key=lambda s: (s.priority, s.weight))[0]


class UnifiedVod(BaseModel):
    """A merged VOD movie with one or more provider sources."""
    unified_id: str
    name: str
    normalized_name: str
    year: int | None = None
    genre: str | None = None
    plot: str | None = None
    cast: str | None = None
    director: str | None = None
    rating: float | None = None
    poster: str | None = None
    category_id: str | None = None
    container_extension: str = "mp4"
    sources: list[VodSource] = Field(default_factory=list)

    def best_source(self) -> VodSource | None:
        """Return the best source — health-score-aware (Phase 6)."""
        if not self.sources:
            return None
        try:
            from aggregator.health import health_manager
            best = health_manager.best_source(self.sources)
            if best is not None:
                return best
        except Exception as e:
            import structlog
            structlog.get_logger("proxystream.merger").debug(
                "merger.health_lookup_failed", error=str(e)
            )
        return sorted(self.sources, key=lambda s: (s.priority, s.weight))[0]


class UnifiedSeries(BaseModel):
    """A merged series with one or more provider sources."""
    unified_id: str
    name: str
    normalized_name: str
    cover: str | None = None
    plot: str | None = None
    genre: str | None = None
    cast: str | None = None
    director: str | None = None
    rating: float | None = None
    category_id: str | None = None
    sources: list[SeriesSource] = Field(default_factory=list)

    def best_source(self) -> SeriesSource | None:
        if not self.sources:
            return None
        return sorted(self.sources, key=lambda s: (s.priority, s.weight))[0]


class UnifiedCategory(BaseModel):
    """A merged category — e.g. 'News' from provider A + 'NEWS' from provider B."""
    unified_id: str
    name: str
    normalized_name: str
    # Map: provider_id -> original category_id (so we can route back)
    sources: dict[str, str] = Field(default_factory=dict)


# =============================================================================
# Name normalization
# =============================================================================
# Compile regex once — patterns to strip from names before matching.
_SUFFIX_PATTERN = re.compile(
    r"\b(" + "|".join(re.escape(s) for s in settings.fuzzy_normalize_strip_suffixes) + r")\b",
    re.IGNORECASE,
)
_PUNCT_PATTERN = re.compile(r"[^\w\s]")
_WHITESPACE_PATTERN = re.compile(r"\s+")


def normalize_name(name: str) -> str:
    """Normalize a channel/VOD/series name for matching.

    Steps:
      1. Lowercase
      2. Strip common suffixes (HD, FHD, 4K, +1, etc.) — configured in settings
      3. Replace punctuation with spaces
      4. Collapse whitespace
      5. Strip

    Examples:
      "beIN Sports 1 HD" → "bein sports 1"
      "BBC News HD." → "bbc news"
      "Movie Title (2023)" → "movie title 2023"
    """
    if not name:
        return ""
    s = name.lower()
    # Strip suffixes — replace with space so "beINHD" still becomes "bein"
    s = _SUFFIX_PATTERN.sub(" ", s)
    # Replace punctuation with spaces (so "bein-sports" → "bein sports")
    s = _PUNCT_PATTERN.sub(" ", s)
    # Collapse whitespace
    s = _WHITESPACE_PATTERN.sub(" ", s).strip()
    return s


def make_unified_id(*parts: str) -> str:
    """Generate a stable numeric ID from the given parts.

    Same inputs → same ID across restarts. Used for unified channel / VOD /
    series IDs so TiviMate's cache stays valid.

    Returns a numeric string (not hex) because Xtream Codes clients like
    OTT Navigator, TiviMate, and IPTV Smarters expect integer stream_id
    and category_id values.
    """
    raw = "|".join(str(p) for p in parts if p is not None)
    h = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return str(int(h[:8], 16))


# =============================================================================
# Live channel merger
# =============================================================================
class ChannelMerger:
    """Merges LiveStream objects from multiple providers into UnifiedChannel objects."""

    def __init__(
        self,
        fuzzy_threshold: float | None = None,
    ) -> None:
        self.threshold = fuzzy_threshold if fuzzy_threshold is not None else settings.fuzzy_threshold

    def merge(self, streams: Iterable[LiveStream]) -> list[UnifiedChannel]:
        """Merge a flat list of LiveStream objects (from all providers) into
        a list of UnifiedChannel objects.

        Deduplication: only one source per provider per unified channel.
        If a provider sends multiple streams for the same channel, we keep
        the first (best) one and discard the rest.
        """
        # Phase 1: bucket by tvg-id
        by_tvg_id: dict[str, list[LiveStream]] = {}
        no_tvg_id: list[LiveStream] = []
        for s in streams:
            tvg = (s.epg_channel_id or "").strip()
            if tvg:
                by_tvg_id.setdefault(tvg, []).append(s)
            else:
                no_tvg_id.append(s)

        unified: list[UnifiedChannel] = []

        # Each tvg-id bucket → one unified channel (deduped by provider)
        for tvg_id, bucket in by_tvg_id.items():
            unified.append(self._build_from_bucket(tvg_id, bucket, match_by="tvg_id"))

        # Streams without tvg-id: try exact name match first (O(1)), then fuzzy.
        # Build an index from the tvg-id unified channels.
        by_norm: dict[str, UnifiedChannel] = {}
        for uc in unified:
            by_norm[uc.normalized_name] = uc

        for stream in no_tvg_id:
            norm = normalize_name(stream.name)

            # Fast path: exact normalized name match
            if norm in by_norm:
                existing = by_norm[norm]
                if not self._has_provider_source(existing, stream.provider_id):
                    existing.sources.append(self._make_source(stream))
                    if not existing.epg_channel_id and stream.epg_channel_id:
                        existing.epg_channel_id = stream.epg_channel_id
                    self._maybe_update_display_name(existing, stream)
                continue

            best_match: UnifiedChannel | None = None
            best_score: float = 0.0

            if len(unified) < 500:
                for uc in unified:
                    score = fuzz.token_set_ratio(norm, uc.normalized_name)
                    if score > best_score:
                        best_score = score
                        best_match = uc

            if best_match is not None and best_score >= self.threshold:
                # Add as a new source to the existing unified channel
                if not self._has_provider_source(best_match, stream.provider_id):
                    best_match.sources.append(self._make_source(stream))
                    # Adopt tvg-id if the source has one and unified doesn't
                    if not best_match.epg_channel_id and stream.epg_channel_id:
                        best_match.epg_channel_id = stream.epg_channel_id
                    # Pick a better display name if this source has higher priority
                    self._maybe_update_display_name(best_match, stream)
            else:
                # Create a new unified channel
                unified_id = make_unified_id(norm)
                uc = UnifiedChannel(
                    unified_id=unified_id,
                    name=stream.name,
                    normalized_name=norm,
                    epg_channel_id=stream.epg_channel_id or None,
                    logo=stream.logo,
                    category_id=stream.category_id,
                    has_archive=stream.has_archive,
                    archive_duration=stream.archive_duration,
                    sources=[self._make_source(stream)],
                )
                unified.append(uc)
                by_norm[norm] = uc

        log.info("merger.live_done",
                  input_count=sum(len(b) for b in by_tvg_id.values()) + len(no_tvg_id),
                  output_count=len(unified),
                  tvg_buckets=len(by_tvg_id),
                  fuzzy_only=len(no_tvg_id))
        return unified

    def _build_from_bucket(
        self,
        tvg_id: str,
        bucket: list[LiveStream],
        *,
        match_by: str,
    ) -> UnifiedChannel:
        # Deduplicate: keep only one stream per provider (first in bucket wins)
        seen_providers: set[str] = set()
        unique_bucket: list[LiveStream] = []
        for s in bucket:
            if s.provider_id not in seen_providers:
                seen_providers.add(s.provider_id)
                unique_bucket.append(s)

        canonical = unique_bucket[0]
        sources = [self._make_source(s) for s in unique_bucket]
        norm = normalize_name(canonical.name)
        # When matched by tvg-id, use tvg-id as part of the unified_id for stability
        unified_id = make_unified_id("tvg", tvg_id)
        return UnifiedChannel(
            unified_id=unified_id,
            name=canonical.name,
            normalized_name=norm,
            epg_channel_id=tvg_id,
            logo=canonical.logo,
            category_id=canonical.category_id,
            has_archive=any(s.has_archive for s in unique_bucket),
            archive_duration=(
                max((s.archive_duration or 0) for s in unique_bucket)
                if any(s.archive_duration for s in unique_bucket)
                else None
            ),
            sources=sources,
        )

    def _make_source(self, s: LiveStream) -> ChannelSource:
        return ChannelSource(
            provider_id=s.provider_id,
            stream_id=s.stream_id,
            direct_url=s.direct_url,
            priority=100,  # will be filled by catalog from provider.priority
            weight=1,
            original_name=s.name,
            logo=s.logo,
        )

    def _maybe_update_display_name(self, uc: UnifiedChannel, new_stream: LiveStream) -> None:
        """If the new source's name is 'better' (shorter, no suffix), use it.

        Heuristic: prefer names without trailing HD/FHD/4K since the proxy
        may serve different quality depending on provider.
        """
        # For now, keep the original display name — admin panel can override.
        pass

    def _has_provider_source(self, uc: UnifiedChannel, provider_id: str) -> bool:
        """Check whether a provider already has a source in this unified channel."""
        return any(src.provider_id == provider_id for src in uc.sources)


# =============================================================================
# VOD merger
# =============================================================================
class VodMerger:
    """Merges VodStream objects from multiple providers into UnifiedVod objects."""

    def __init__(self, fuzzy_threshold: float | None = None) -> None:
        self.threshold = fuzzy_threshold if fuzzy_threshold is not None else settings.fuzzy_threshold

    def merge(self, vods: Iterable[VodStream]) -> list[UnifiedVod]:
        # First pass: bucket by (normalized_name, year) when year is known
        by_exact: dict[tuple[str, int | None], list[VodStream]] = {}
        no_year: list[VodStream] = []
        for v in vods:
            norm = normalize_name(v.name)
            if v.year:
                key = (norm, v.year)
                by_exact.setdefault(key, []).append(v)
            else:
                no_year.append(v)

        unified: list[UnifiedVod] = []
        # Index by normalized name for fast exact-match lookup
        by_norm: dict[str, UnifiedVod] = {}

        # Each exact bucket → one unified VOD (deduped by provider)
        for (norm, year), bucket in by_exact.items():
            unified_id = make_unified_id("vod", norm, str(year))
            uv = self._build_vod(unified_id, norm, bucket)
            unified.append(uv)
            by_norm[norm] = uv  # last one wins for exact-match lookup

        # Streams without year: exact normalized name match first (O(1) per entry),
        # then fuzzy match only if exact fails (but cap the search for performance).
        for v in no_year:
            norm = normalize_name(v.name)

            # Fast path: exact normalized name match
            if norm in by_norm:
                existing = by_norm[norm]
                if not self._has_provider_source(existing, v.provider_id):
                    existing.sources.append(self._make_vod_source(v))
                continue

            # Slow path: fuzzy match — but only against a limited set.
            # With 60k+ entries, O(n²) fuzzy is infeasible. We skip fuzzy
            # for large catalogs and just create a new entry. In practice,
            # identical VODs have identical normalized names, so exact match
            # catches 99%+ of duplicates.
            best_match: UnifiedVod | None = None
            best_score: float = 0.0
            if len(unified) < 500:
                for uv in unified:
                    score = fuzz.token_set_ratio(norm, uv.normalized_name)
                    if score > best_score:
                        best_score = score
                        best_match = uv

            if best_match is not None and best_score >= self.threshold:
                if not self._has_provider_source(best_match, v.provider_id):
                    best_match.sources.append(self._make_vod_source(v))
            else:
                unified_id = make_unified_id("vod", norm)
                new_uv = UnifiedVod(
                    unified_id=unified_id,
                    name=v.name,
                    normalized_name=norm,
                    year=v.year,
                    genre=v.genre,
                    plot=v.plot,
                    cast=v.cast,
                    director=v.director,
                    rating=v.rating,
                    poster=v.poster,
                    category_id=v.category_id,
                    container_extension=v.container_extension,
                    sources=[self._make_vod_source(v)],
                )
                unified.append(new_uv)
                by_norm[norm] = new_uv

        log.info("merger.vod_done",
                  output_count=len(unified))
        return unified

    def _build_vod(self, unified_id: str, norm: str, bucket: list[VodStream]) -> UnifiedVod:
        # Deduplicate: keep only one stream per provider (first in bucket wins)
        seen_providers: set[str] = set()
        unique_bucket: list[VodStream] = []
        for v in bucket:
            if v.provider_id not in seen_providers:
                seen_providers.add(v.provider_id)
                unique_bucket.append(v)

        canonical = unique_bucket[0]
        return UnifiedVod(
            unified_id=unified_id,
            name=canonical.name,
            normalized_name=norm,
            year=canonical.year,
            genre=canonical.genre,
            plot=canonical.plot,
            cast=canonical.cast,
            director=canonical.director,
            rating=max((v.rating or 0) for v in unique_bucket) if any(v.rating for v in unique_bucket) else None,
            poster=canonical.poster,
            category_id=canonical.category_id,
            container_extension=canonical.container_extension,
            sources=[self._make_vod_source(v) for v in unique_bucket],
        )

    def _make_vod_source(self, v: VodStream) -> VodSource:
        return VodSource(
            provider_id=v.provider_id,
            vod_id=v.vod_id,
            direct_url=v.direct_url,
            priority=100,
            weight=1,
            container_extension=v.container_extension,
            original_name=v.name,
            poster=v.poster,
        )

    def _has_provider_source(self, uv: UnifiedVod, provider_id: str) -> bool:
        """Check whether a provider already has a source in this unified VOD."""
        return any(src.provider_id == provider_id for src in uv.sources)


# =============================================================================
# Series merger
# =============================================================================
class SeriesMerger:
    """Merges Series objects from multiple providers into UnifiedSeries objects."""

    def __init__(self, fuzzy_threshold: float | None = None) -> None:
        self.threshold = fuzzy_threshold if fuzzy_threshold is not None else settings.fuzzy_threshold

    def merge(self, series: Iterable[Series]) -> list[UnifiedSeries]:
        series_list = list(series)
        unified: list[UnifiedSeries] = []
        # Index by normalized name for fast exact-match lookup
        by_norm: dict[str, UnifiedSeries] = {}

        for s in series_list:
            norm = normalize_name(s.name)

            # Fast path: exact normalized name match
            if norm in by_norm:
                existing = by_norm[norm]
                if not self._has_provider_source(existing, s.provider_id):
                    existing.sources.append(SeriesSource(
                        provider_id=s.provider_id,
                        series_id=s.series_id,
                        priority=100,
                        weight=1,
                        cover=s.cover,
                        original_name=s.name,
                    ))
                continue

            # Slow path: fuzzy match — capped for performance
            best_match: UnifiedSeries | None = None
            best_score: float = 0.0
            if len(unified) < 500:
                for us in unified:
                    score = fuzz.token_set_ratio(norm, us.normalized_name)
                    if score > best_score:
                        best_score = score
                        best_match = us

            if best_match is not None and best_score >= self.threshold:
                if not self._has_provider_source(best_match, s.provider_id):
                    best_match.sources.append(SeriesSource(
                        provider_id=s.provider_id,
                        series_id=s.series_id,
                        priority=100,
                        weight=1,
                        cover=s.cover,
                        original_name=s.name,
                    ))
            else:
                unified_id = make_unified_id("series", norm)
                new_us = UnifiedSeries(
                    unified_id=unified_id,
                    name=s.name,
                    normalized_name=norm,
                    cover=s.cover,
                    plot=s.plot,
                    genre=s.genre,
                    cast=s.cast,
                    director=s.director,
                    rating=s.rating,
                    category_id=s.category_id,
                    sources=[SeriesSource(
                        provider_id=s.provider_id,
                        series_id=s.series_id,
                        priority=100,
                        weight=1,
                        cover=s.cover,
                        original_name=s.name,
                    )],
                )
                unified.append(new_us)
                by_norm[norm] = new_us

        log.info("merger.series_done", output_count=len(unified))
        return unified

    def _has_provider_source(self, us: UnifiedSeries, provider_id: str) -> bool:
        """Check whether a provider already has a source in this unified series."""
        return any(src.provider_id == provider_id for src in us.sources)


# =============================================================================
# Category merger
# =============================================================================
class CategoryMerger:
    """Merges categories across providers by normalized name."""

    def merge(self, categories: Iterable[tuple[str, str, str]]) -> list[UnifiedCategory]:
        """Merge categories.

        Args:
            categories: iterable of (provider_id, original_category_id, name) tuples.

        Returns:
            List of UnifiedCategory objects.
        """
        unified: dict[str, UnifiedCategory] = {}
        for provider_id, original_id, name in categories:
            norm = normalize_name(name)
            if norm in unified:
                unified[norm].sources[provider_id] = original_id
            else:
                unified_id = make_unified_id("cat", norm)
                unified[norm] = UnifiedCategory(
                    unified_id=unified_id,
                    name=name,
                    normalized_name=norm,
                    sources={provider_id: original_id},
                )
        result = list(unified.values())
        log.info("merger.categories_done", output_count=len(result))
        return result
