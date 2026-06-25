"""Stream health scoring system — Phase 6.

Each (provider_id, stream_id) pair has a dynamic health score 0-100. The
failover system consults these scores when picking a source: the source with
the highest health score wins (ties broken by priority+weight).

Scoring rules (spec: Stream Health Scoring System):
  - Base score: 100
  - Deductions (applied immediately on event):
      Recent failover triggered: -30
      HTTP error in last 15 min: -20 per occurrence
      Stall detected in last 15 min: -15 per occurrence
      High latency to provider (>3s to first byte): -10
  - Recovery:
      +5 per successful 5-minute window without issues
      Full reset to 100 after 1 hour of clean operation

The HealthManager is a singleton. It tracks events in memory (a deque with
configurable lookback) and exposes:
  - record_event(provider_id, stream_id, reason, ...) — called by failover
  - record_success(provider_id, stream_id) — called when a source completes cleanly
  - get_score(provider_id, stream_id) -> int
  - get_health_snapshot() -> dict (for admin dashboard)
  - best_source(sources) -> source — picks the highest-scoring source

A background asyncio task runs every settings.health_clean_window_seconds
(default 5 min) and applies the +5 recovery to sources that have been clean
for that window. Sources that have been clean for settings.health_full_reset_after_seconds
(default 1 hour) get reset to 100.
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime

import structlog

from aggregator.failover import FailoverReason
from aggregator.merger import ChannelSource, VodSource
from config import settings

log = structlog.get_logger("proxystream.health")


# =============================================================================
# Data structures
# =============================================================================
@dataclass
class HealthEvent:
    """One health-affecting event for a (provider, stream_id) source."""
    timestamp: float           # time.monotonic() for cheap comparisons
    iso_timestamp: datetime    # for display / admin
    reason: FailoverReason
    detail: str = ""
    # Score impact applied (negative for deductions, positive for recovery)
    impact: int = 0


@dataclass
class SourceHealth:
    """All health state for one (provider_id, stream_id) source."""
    provider_id: str
    stream_id: str
    score: int = 100           # current score (clamped 0-100)
    events: deque[HealthEvent] = field(default_factory=lambda: deque(maxlen=100))
    last_event_at: float | None = None     # monotonic
    last_success_at: float | None = None   # monotonic — set on clean stream end
    last_deduction_at: float | None = None  # monotonic — for full-reset calculation
    clean_since: float | None = None       # monotonic — when issues stopped
    total_events: int = 0
    total_failovers: int = 0
    # Bitrate tracking (for bandwidth-aware source selection)
    avg_bitrate: float = 0.0   # rolling average bytes/sec
    peak_bitrate: float = 0.0  # highest recorded bytes/sec
    last_bitrate: float = 0.0  # most recent measurement
    sample_count: int = 0

    def to_dict(self) -> dict:
        """Compact dict for admin endpoints."""
        return {
            "provider_id": self.provider_id,
            "stream_id": self.stream_id,
            "score": self.score,
            "last_event_at": (
                datetime.fromtimestamp(self.last_event_at, tz=UTC).isoformat()
                if self.last_event_at else None
            ),
            "last_success_at": (
                datetime.fromtimestamp(self.last_success_at, tz=UTC).isoformat()
                if self.last_success_at else None
            ),
            "clean_since": (
                datetime.fromtimestamp(self.clean_since, tz=UTC).isoformat()
                if self.clean_since else None
            ),
            "total_events": self.total_events,
            "total_failovers": self.total_failovers,
            "avg_bitrate": round(self.avg_bitrate, 1),
            "peak_bitrate": round(self.peak_bitrate, 1),
            "sample_count": self.sample_count,
            "recent_events": [
                {
                    "timestamp": ev.iso_timestamp.isoformat(),
                    "reason": ev.reason.value,
                    "detail": ev.detail,
                    "impact": ev.impact,
                }
                for ev in list(self.events)[-10:]  # last 10
            ],
        }


# =============================================================================
# Health manager
# =============================================================================
class HealthManager:
    """Tracks per-source health scores and applies deductions + recovery."""

    def __init__(self) -> None:
        # Map: (provider_id, stream_id) -> SourceHealth
        self._sources: dict[tuple[str, str], SourceHealth] = {}
        self._recovery_task: asyncio.Task | None = None

    # --- Lookup -----------------------------------------------------------
    def _get_or_create(self, provider_id: str, stream_id: str) -> SourceHealth:
        key = (provider_id, stream_id)
        if key not in self._sources:
            self._sources[key] = SourceHealth(provider_id=provider_id, stream_id=stream_id)
        return self._sources[key]

    def get_score(self, provider_id: str, stream_id: str) -> int:
        """Return the current health score (0-100) for a source.

        Sources we've never seen default to 100 (healthy until proven otherwise).
        """
        key = (provider_id, stream_id)
        if key not in self._sources:
            return settings.health_base_score
        return self._sources[key].score

    def get_source(self, provider_id: str, stream_id: str) -> SourceHealth | None:
        return self._sources.get((provider_id, stream_id))

    # --- Event recording --------------------------------------------------
    def record_event(
        self,
        provider_id: str,
        stream_id: str,
        reason: FailoverReason,
        detail: str = "",
    ) -> None:
        """Record a health-affecting event. Applies the appropriate deduction.

        Called by the failover manager whenever a source fails.
        """
        source = self._get_or_create(provider_id, stream_id)
        now = time.monotonic()

        # Compute deduction based on reason
        impact = self._impact_for_reason(reason)

        # Apply lookback cap: only count events within settings.health_error_lookback_seconds
        # for the per-occurrence deductions. The cap is naturally enforced because
        # we only keep recent events in the deque (maxlen=100), but we also
        # explicitly prune by time here.
        self._prune_old_events(source, now)

        event = HealthEvent(
            timestamp=now,
            iso_timestamp=datetime.now(tz=UTC),
            reason=reason,
            detail=detail,
            impact=impact,
        )
        source.events.append(event)
        source.last_event_at = now
        source.last_deduction_at = now
        source.clean_since = None  # reset clean streak
        source.total_events += 1

        # Apply impact to score (clamped 0-100)
        if impact != 0:
            new_score = max(0, min(100, source.score + impact))
            source.score = new_score

        # Track failover count (any event that triggered a failover)
        source.total_failovers += 1

        log.info("health.event_recorded",
                  provider=provider_id,
                  stream_id=stream_id,
                  reason=reason.value,
                  impact=impact,
                  new_score=source.score,
                  detail=detail)

    def record_success(self, provider_id: str, stream_id: str) -> None:
        """Record a successful clean stream from this source.

        Called by the failover manager when a source completes streaming
        without issues. Sets last_success_at and clean_since (if not already set).
        The background recovery task uses these to award +5 per clean window.
        """
        source = self._get_or_create(provider_id, stream_id)
        now = time.monotonic()
        source.last_success_at = now
        if source.clean_since is None:
            source.clean_since = now
            log.debug("health.clean_streak_started",
                       provider=provider_id, stream_id=stream_id)

    def record_bitrate(self, provider_id: str, stream_id: str, bytes_per_second: float) -> None:
        """Record a bitrate measurement for a source.

        Updates rolling average and peak. Used by the parallel probe
        to pick the fastest source.
        """
        source = self._get_or_create(provider_id, stream_id)
        source.last_bitrate = bytes_per_second
        source.sample_count += 1
        # Rolling average: weight new samples at 20%
        if source.sample_count == 1:
            source.avg_bitrate = bytes_per_second
        else:
            source.avg_bitrate = (source.avg_bitrate * 0.8) + (bytes_per_second * 0.2)
        if bytes_per_second > source.peak_bitrate:
            source.peak_bitrate = bytes_per_second

    # --- Recovery (background task) --------------------------------------
    def apply_recovery(self) -> int:
        """Apply +5 recovery to sources that have been clean for one window.

        Also reset to 100 sources that have been clean for the full-reset window.

        Returns the number of sources whose score changed.
        """
        now = time.monotonic()
        changed = 0

        for source in self._sources.values():
            if source.clean_since is None:
                continue  # never had a clean streak

            clean_duration = now - source.clean_since

            # Full reset after 1 hour of clean operation
            if (source.last_deduction_at is None
                or (now - source.last_deduction_at) >= settings.health_full_reset_after_seconds):
                if source.score < settings.health_base_score:
                    old = source.score
                    source.score = settings.health_base_score
                    changed += 1
                    log.info("health.full_reset",
                              provider=source.provider_id,
                              stream_id=source.stream_id,
                              old_score=old,
                              new_score=source.score,
                              clean_duration_seconds=int(clean_duration))
                continue

            # +5 per clean window (5 min default)
            # We apply one +5 per call (the task runs every 5 min)
            if clean_duration >= settings.health_clean_window_seconds:
                if source.score < settings.health_base_score:
                    old = source.score
                    new_score = (
                        source.score + settings.health_recovery_per_clean_window
                    )
                    source.score = min(settings.health_base_score, new_score)
                    if source.score != old:
                        changed += 1
                        log.info("health.recovery",
                                  provider=source.provider_id,
                                  stream_id=source.stream_id,
                                  old_score=old,
                                  new_score=source.score,
                                  recovery_amount=settings.health_recovery_per_clean_window,
                                  clean_duration_seconds=int(clean_duration))

        return changed

    def start_background_recovery(self) -> None:
        """Spawn the periodic recovery task. Idempotent."""
        if self._recovery_task is not None and not self._recovery_task.done():
            return

        async def _loop():
            while True:
                try:
                    await asyncio.sleep(settings.health_clean_window_seconds)
                    changed = self.apply_recovery()
                    if changed:
                        log.info("health.recovery_pass", sources_changed=changed)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.error("health.recovery_failed", error=str(e), exc_info=True)

        self._recovery_task = asyncio.create_task(_loop(), name="health-recovery")
        log.info("health.background_started",
                  interval=settings.health_clean_window_seconds)

    async def stop_background_recovery(self) -> None:
        if self._recovery_task is not None:
            self._recovery_task.cancel()
            try:
                await self._recovery_task
            except asyncio.CancelledError:
                pass
            self._recovery_task = None

    # --- Best source selection -------------------------------------------
    def best_source(
        self,
        sources: Iterable[ChannelSource | VodSource],
    ) -> ChannelSource | VodSource | None:
        """Pick the best source from a list, using health score (then priority).

        Selection order:
          1. Highest health score wins
          2. Ties broken by highest avg_bitrate
          3. Ties broken by lowest (priority, weight)
          4. Ties broken by most recent success (clean streak)
        """
        candidates = list(sources)
        if not candidates:
            return None

        def sort_key(s: ChannelSource | VodSource):
            score = self.get_score(s.provider_id, _get_stream_id(s))
            last_success = 0.0
            avg_bitrate = 0.0
            sh = self._sources.get((s.provider_id, _get_stream_id(s)))
            if sh is not None:
                if sh.last_success_at is not None:
                    last_success = sh.last_success_at
                avg_bitrate = sh.avg_bitrate
            # Higher score = better (negate for ascending)
            # Higher bitrate = better (negate for ascending)
            # Lower priority = better
            # Lower weight = better
            # More recent success = better (negate)
            return (-score, -avg_bitrate, s.priority, s.weight, -last_success)

        candidates.sort(key=sort_key)
        return candidates[0]

    # --- Admin / dashboard ------------------------------------------------
    def get_health_snapshot(self) -> dict:
        """Return a snapshot of all source health for the admin dashboard."""
        return {
            "sources": [
                s.to_dict() for s in self._sources.values()
            ],
            "total_sources": len(self._sources),
            "healthy_sources": sum(1 for s in self._sources.values() if s.score >= 80),
            "degraded_sources": sum(1 for s in self._sources.values() if 50 <= s.score < 80),
            "unhealthy_sources": sum(1 for s in self._sources.values() if s.score < 50),
        }

    # --- Provider-level health evaluation ----------------------------------
    def get_provider_health_rating(self, provider_id: str) -> dict:
        """Evaluate the overall health of a provider across all its streams.

        Returns a dict with:
          - overall_score: average health score across all streams (0-100)
          - failure_rate: fraction of streams that have events (0-1)
          - total_streams: total number of tracked streams for this provider
          - failed_streams: number of streams with at least one failure
          - source_scores: list of individual stream health scores
          - verdict: "healthy", "degraded", "unhealthy", or "critical"
        """
        scores = []
        for (pid, sid), sh in self._sources.items():
            if pid == provider_id:
                scores.append(sh.score)

        if not scores:
            return {
                "provider_id": provider_id,
                "overall_score": settings.health_base_score,
                "failure_rate": 0.0,
                "total_streams": 0,
                "failed_streams": 0,
                "source_scores": [],
                "verdict": "healthy",
                "auto_disable_safe": False,
            }

        avg_score = sum(scores) / len(scores)
        failed = sum(1 for s in scores if s < 80)
        failure_rate = failed / len(scores)

        # Determine verdict
        if avg_score >= 80 and failure_rate < 0.2:
            verdict = "healthy"
        elif avg_score >= 50 and failure_rate < 0.5:
            verdict = "degraded"
        elif avg_score >= 30 and failure_rate < 0.7:
            verdict = "unhealthy"
        else:
            verdict = "critical"

        # Determine if auto-disable is safe (has alternative providers
        # covering the same content). We check via the catalog.
        auto_disable_safe = self._auto_disable_is_safe(provider_id, verdict)

        return {
            "provider_id": provider_id,
            "overall_score": round(avg_score, 1),
            "failure_rate": round(failure_rate, 2),
            "total_streams": len(scores),
            "failed_streams": failed,
            "source_scores": scores,
            "verdict": verdict,
            "auto_disable_safe": auto_disable_safe,
        }

    def _auto_disable_is_safe(self, provider_id: str, verdict: str) -> bool:
        """Check if auto-disabling this provider is safe — i.e., the same
        channels/VODs have alternative sources from other providers.

        Only returns True for unhealthy/critical providers that have
        alternatives. Healthy/degraded providers are never auto-disabled.
        """
        if verdict not in ("unhealthy", "critical"):
            return False

        # Only disable if other active providers exist
        try:
            from providers.registry import provider_registry
            other_count = sum(
                1 for p in provider_registry.active()
                if p.provider_id != provider_id
            )
            if other_count == 0:
                return False  # Last provider standing — never auto-disable

            # Check catalog for alternative coverage
            from aggregator.catalog import catalog_manager
            snap = catalog_manager.snapshot
            if not snap:
                return True  # No catalog data yet, assume safe

            # Check if channels from this provider have alternatives
            provider_channels = 0
            channels_with_alternatives = 0
            for ch in snap.unified_channels:
                has_this = any(s.provider_id == provider_id for s in ch.sources)
                has_other = any(s.provider_id != provider_id for s in ch.sources)
                if has_this:
                    provider_channels += 1
                    if has_other:
                        channels_with_alternatives += 1

            # For VOD
            provider_vods = 0
            vods_with_alternatives = 0
            for vod in snap.unified_vod:
                has_this = any(s.provider_id == provider_id for s in vod.sources)
                has_other = any(s.provider_id != provider_id for s in vod.sources)
                if has_this:
                    provider_vods += 1
                    if has_other:
                        vods_with_alternatives += 1

            # If at least 50% of channels have alternatives, safe to disable
            if provider_channels > 0:
                ratio = channels_with_alternatives / provider_channels
                if ratio >= 0.5:
                    return True

            if provider_vods > 0:
                ratio = vods_with_alternatives / provider_vods
                if ratio >= 0.5:
                    return True

            return False
        except Exception:
            # In case of errors checking, don't auto-disable (safe default)
            return False

    def clear(self) -> None:
        """Reset all health data (admin override)."""
        self._sources.clear()
        log.info("health.cleared")

    # --- Helpers ----------------------------------------------------------
    def _impact_for_reason(self, reason: FailoverReason) -> int:
        """Compute the score deduction for a given failover reason.

        Per spec:
          - Recent failover triggered: -30 (any reason that caused a failover)
          - HTTP error in last 15 min: -20 per occurrence
          - Stall detected in last 15 min: -15 per occurrence
          - High latency to provider: -10
          - Offline slate / soft close: -15 (softer than hard failures)

        Since any failover reason implies a failover happened, we always
        apply the -30 base deduction, then add the per-reason deduction.
        To avoid double-counting, we apply only the LARGER of the two:
        either -30 (failover) or the per-reason deduction.
        """
        # Soft failures (offline slates, clean close after partial data) get a
        # fixed small penalty instead of the full failover + reason deduction.
        if reason in (FailoverReason.OFFLINE_SLATE, FailoverReason.SOURCE_ENDED):
            return -settings.health_deduction_soft_fail

        per_reason = {
            FailoverReason.HTTP_403: settings.health_deduction_http_error,    # -20
            FailoverReason.HTTP_404: settings.health_deduction_http_error,    # -20
            FailoverReason.HTTP_5XX: settings.health_deduction_http_error,    # -20
            FailoverReason.HTTP_OTHER: settings.health_deduction_http_error,  # -20
            FailoverReason.RATE_LIMIT: settings.health_deduction_http_error,  # -20
            FailoverReason.STALL: settings.health_deduction_stall,            # -15
            FailoverReason.TIMEOUT: settings.health_deduction_high_latency,   # -10
            FailoverReason.CONNECT_ERROR: settings.health_deduction_high_latency,  # -10
            FailoverReason.EMPTY_BODY: settings.health_deduction_http_error,  # -20
            FailoverReason.INVALID_CONTENT: settings.health_deduction_http_error,  # -20
            FailoverReason.UNKNOWN: 0,
        }
        reason_impact = per_reason.get(reason, 0)
        # Apply both the failover deduction AND the per-reason deduction.
        # The spec says "Recent failover triggered: -30" — so any failover
        # event gets -30, then the specific reason adds its own deduction.
        return -(settings.health_deduction_failover + abs(reason_impact))

    def _prune_old_events(self, source: SourceHealth, now: float) -> None:
        """Remove events older than the lookback window from the source's deque."""
        cutoff = now - settings.health_error_lookback_seconds
        while source.events and source.events[0].timestamp < cutoff:
            source.events.popleft()


def _get_stream_id(source: ChannelSource | VodSource) -> str:
    """Helper: get the stream_id (for ChannelSource) or vod_id (for VodSource)."""
    if hasattr(source, "stream_id"):
        return source.stream_id
    return source.vod_id


# =============================================================================
# Module-level singleton
# =============================================================================
health_manager = HealthManager()
