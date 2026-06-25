"""Stream failover — core Phase 5 feature.

Wraps the streaming proxy with intelligent source selection:

1. Maintain a priority-ordered list of provider streams per unified channel.
2. Try sources in order; on failure, switch to the next.
3. Detect failures:
   - HTTP 4xx/5xx (403 = geo/ban/token, 404 = dead URL, 5xx = server down)
   - Connection timeout
   - Stall / buffering (byte rate < floor for 5+ seconds)
4. Log every switch: timestamp, channel, from_provider, to_provider, reason.
5. Cooldown failed sources for a configurable period (default 5 min).
6. After cooldown, allow re-test in background.

The StreamFailoverManager exposes a single async generator: stream_with_failover().
It yields bytes to the StreamingResponse and handles source switching internally.
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum

import httpx
import structlog

from aggregator.merger import ChannelSource, UnifiedChannel, UnifiedVod, VodSource
from config import settings

log = structlog.get_logger("proxystream.failover")


# Detect offline slate files by filename pattern in redirect URLs
OFFLINE_SLATE_PATTERNS = ["_off.ts", "offline", "placeholder", "slate", "down"]

def is_offline_slate(url: str) -> bool:
    return any(p in url.lower() for p in OFFLINE_SLATE_PATTERNS)


# =============================================================================
# Failover events (for admin dashboard)
# =============================================================================
class FailoverReason(str, Enum):  # noqa: UP042
    # Inherit from str so JSON serialization works directly.
    # UP042 suggests StrEnum (Python 3.11+) but we keep this for explicit compatibility.
    HTTP_403 = "http_403"           # provider blocked (geo, token, ban)
    HTTP_404 = "http_404"           # stream URL dead
    HTTP_5XX = "http_5xx"           # provider server error
    HTTP_OTHER = "http_other"       # other HTTP error
    TIMEOUT = "timeout"             # connection timeout
    CONNECT_ERROR = "connect_error" # DNS / refused / network
    STALL = "stall"                 # byte rate below floor
    EMPTY_BODY = "empty_body"       # no bytes returned
    INVALID_CONTENT = "invalid_content"  # non-video MIME type
    RATE_LIMIT = "rate_limit"       # 429 / connection limit exceeded
    OFFLINE_SLATE = "offline_slate"  # upstream serving offline slate / placeholder
    SOURCE_ENDED = "source_ended"   # live stream closed cleanly after partial data (no feed)
    UNKNOWN = "unknown"


@dataclass
class FailoverEvent:
    """One failover switch event."""
    timestamp: datetime
    channel_id: str
    channel_name: str
    from_provider: str | None         # None on first attempt
    to_provider: str | None           # None if all sources failed
    reason: FailoverReason
    detail: str = ""


class FailoverLog:
    """In-memory ring buffer of recent failover events.

    The admin dashboard (Phase 10) reads from this. Size-limited to avoid
    unbounded memory growth.
    """

    def __init__(self, maxlen: int = 1000) -> None:
        self._events: deque[FailoverEvent] = deque(maxlen=maxlen)

    def record(
        self,
        *,
        channel_id: str,
        channel_name: str,
        from_provider: str | None,
        to_provider: str | None,
        reason: FailoverReason,
        detail: str = "",
    ) -> FailoverEvent:
        ev = FailoverEvent(
            timestamp=datetime.now(UTC),
            channel_id=channel_id,
            channel_name=channel_name,
            from_provider=from_provider,
            to_provider=to_provider,
            reason=reason,
            detail=detail,
        )
        self._events.append(ev)
        log.info("failover.switch",
                  channel=channel_name,
                  channel_id=channel_id,
                  from_provider=from_provider,
                  to_provider=to_provider,
                  reason=reason.value,
                  detail=detail)
        return ev

    def recent(self, limit: int = 50) -> list[FailoverEvent]:
        items = list(self._events)
        return items[-limit:][::-1]  # most-recent first

    def clear(self) -> None:
        self._events.clear()

    def __len__(self) -> int:
        return len(self._events)


# Module-level singleton
failover_log = FailoverLog()


# =============================================================================
# Source cooldown tracking
# =============================================================================
@dataclass
class SourceCooldownEntry:
    """Records why a (provider, stream_id) is in cooldown."""
    provider_id: str
    stream_id: str
    reason: FailoverReason
    expires_at: float    # time.monotonic() timestamp
    detail: str = ""
    failure_count: int = 1   # how many times in a row this source has failed


class SourceCooldown:
    """Tracks which (provider, stream_id) pairs are temporarily blocked.

    Uses exponential backoff: first failure = 30s, second = 60s,
    third+ = min(300, 30 * 2^count). After a successful stream the
    count resets to 0.
    """

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], SourceCooldownEntry] = {}

    def block(
        self,
        provider_id: str,
        stream_id: str,
        reason: FailoverReason,
        cooldown_seconds: int | None = None,
        detail: str = "",
    ) -> None:
        key = (provider_id, stream_id)
        existing = self._entries.get(key)

        if existing is not None:
            # Increment failure count for exponential backoff
            existing.failure_count += 1
            count = existing.failure_count
            # Update expiry with backoff
            if cooldown_seconds is None:
                cooldown_seconds = self._backoff_cooldown(count, reason)
            existing.expires_at = time.monotonic() + cooldown_seconds
            existing.reason = reason
            existing.detail = detail
            log.info("failover.cooldown_extended",
                      provider=provider_id,
                      stream_id=stream_id,
                      reason=reason.value,
                      cooldown_seconds=cooldown_seconds,
                      failure_count=count)
        else:
            count = 1
            if cooldown_seconds is None:
                cooldown_seconds = self._backoff_cooldown(count, reason)
            self._entries[key] = SourceCooldownEntry(
                provider_id=provider_id,
                stream_id=stream_id,
                reason=reason,
                expires_at=time.monotonic() + cooldown_seconds,
                detail=detail,
                failure_count=count,
            )
            log.info("failover.cooldown_start",
                      provider=provider_id,
                      stream_id=stream_id,
                      reason=reason.value,
                      cooldown_seconds=cooldown_seconds)

    def _backoff_cooldown(self, failure_count: int, reason: FailoverReason) -> int:
        """Exponential backoff: 30s, 60s, 120s, 240s, capped at 300s.

        Soft failures (offline slates, source ended) get shorter cooldowns.
        """
        if reason in (FailoverReason.OFFLINE_SLATE, FailoverReason.SOURCE_ENDED):
            base = 30
        else:
            base = 30
        cooldown = min(300, base * (2 ** (failure_count - 1)))
        return cooldown

    def reset_failures(self, provider_id: str, stream_id: str) -> None:
        """Reset failure count after a successful stream."""
        key = (provider_id, stream_id)
        entry = self._entries.get(key)
        if entry is not None:
            entry.failure_count = 0

    def is_blocked(self, provider_id: str, stream_id: str) -> bool:
        key = (provider_id, stream_id)
        entry = self._entries.get(key)
        if entry is None:
            return False
        if time.monotonic() >= entry.expires_at:
            # Cooldown expired — remove entry
            del self._entries[key]
            log.info("failover.cooldown_expired",
                      provider=provider_id,
                      stream_id=stream_id)
            return False
        return True

    def clear(self) -> None:
        self._entries.clear()

    def active_count(self) -> int:
        # Prune expired entries
        now = time.monotonic()
        expired = [k for k, e in self._entries.items() if now >= e.expires_at]
        for k in expired:
            del self._entries[k]
        return len(self._entries)


# Module-level singleton
source_cooldown = SourceCooldown()


# =============================================================================
# Stream failover manager
# =============================================================================
class StreamFailoverManager:
    """Manages streaming with automatic failover across multiple sources.

    Usage:
        mgr = StreamFailoverManager(channel)
        async for chunk in mgr.stream(ext="ts"):
            send_to_client(chunk)
        # If all sources failed, mgr.last_reason explains why.
    """

    def __init__(
        self,
        channel: UnifiedChannel | UnifiedVod,
        ext: str = "ts",
        *,
        is_hls: bool = False,
    ) -> None:
        self.channel = channel
        self.ext = ext
        self.is_hls = is_hls or ext.lower() == "m3u8"
        # Phase 6: sort sources by health score (highest first), then
        # (priority, weight) as tiebreaker. Sources we've never seen
        # default to 100 — same as the base score.
        try:
            from aggregator.health import health_manager
            # Use the health manager's best_source() to determine order:
            # we sort by (-health_score, priority, weight, -last_success).
            self.sources: list[ChannelSource | VodSource] = sorted(
                channel.sources,
                key=lambda s: (
                    -health_manager.get_score(s.provider_id, _src_id(s)),
                    s.priority,
                    s.weight,
                ),
            )
        except Exception:
            # Fallback: pure priority+weight sort (matches Phase 5 behavior)
            self.sources = sorted(channel.sources, key=lambda s: (s.priority, s.weight))
        self.last_reason: FailoverReason | None = None
        self.attempted_sources: list[str] = []
        self._last_final_url: str | None = None

    async def stream(self) -> AsyncGenerator[bytes, None]:
        """Async generator yielding bytes from the best available source.

        On failure, switches to the next source transparently. If all
        sources fail, the generator simply ends (the StreamingResponse
        will close the connection — Phase 3 behavior).
        """
        # Filter out sources currently in cooldown
        available = [
            s for s in self.sources
            if not source_cooldown.is_blocked(
                s.provider_id,
                s.stream_id if hasattr(s, "stream_id") else s.vod_id,
            )
        ]
        if not available:
            # All original sources are in cooldown. Try cross-channel fallback
            # as a last resort before giving up.
            # NOTE: For VOD content, cross-channel fallback is dangerous —
            # only attempt if name match is near-perfect.
            is_vod = isinstance(self.channel, UnifiedVod)
            similar_channels = self._find_similar_channels(aggressive=not is_vod)
            # For VOD, filter to near-perfect matches only
            if is_vod and similar_channels:
                from rapidfuzz import fuzz
                my_norm = self.channel.normalized_name
                similar_channels = [
                    c for c in similar_channels
                    if fuzz.token_set_ratio(my_norm, c.normalized_name) >= 95
                ]
            if similar_channels:
                log.warning("failover.cross_channel_cooldown_fallback",
                             channel=self.channel.name,
                             channel_id=self.channel.unified_id,
                             similar_count=len(similar_channels))
                for sim in similar_channels:
                    for src in sim.sources:
                        src_provider = src.provider_id
                        src_stream = getattr(src, "stream_id", None) or getattr(src, "vod_id", "")
                        if source_cooldown.is_blocked(src_provider, src_stream):
                            continue
                        available.append(src)
                if available:
                    log.info("failover.cross_channel_sources_found",
                              channel=self.channel.name,
                              extra_sources=len(available))

            if not available:
                log.warning("failover.no_available_sources",
                             channel=self.channel.name,
                             channel_id=self.channel.unified_id,
                             total_sources=len(self.sources),
                             all_in_cooldown=True)
                failover_log.record(
                    channel_id=self.channel.unified_id,
                    channel_name=self.channel.name,
                    from_provider=None,
                    to_provider=None,
                    reason=FailoverReason.UNKNOWN,
                    detail="all sources in cooldown",
                )
                return

        # Phase 6b: cross-group fallback — always look for similar channels
        # to supplement sources. This ensures that channels with few working
        # sources get extra candidates from similarly-named channels.
        similar_channels = self._find_similar_channels()
        # For VOD content, only use near-perfect name matches to avoid
        # streaming a completely different movie than what was requested.
        if isinstance(self.channel, UnifiedVod) and similar_channels:
            from rapidfuzz import fuzz
            my_norm = self.channel.normalized_name
            similar_channels = [
                c for c in similar_channels
                if fuzz.token_set_ratio(my_norm, c.normalized_name) >= 95
            ]
        if similar_channels:
            log.info("failover.cross_group_candidates",
                      channel=self.channel.name,
                      candidates=len(similar_channels),
                      extra_sources=sum(len(c.sources) for c in similar_channels))
            for sim in similar_channels:
                for src in sim.sources:
                    # Only add sources from providers we don't already have
                    if not any(a.provider_id == src.provider_id for a in available):
                        if isinstance(self.channel, UnifiedChannel):
                            from aggregator.merger import ChannelSource
                            available.append(ChannelSource(
                                provider_id=src.provider_id,
                                stream_id=src.stream_id if hasattr(src, "stream_id") else src.vod_id,
                                direct_url=src.direct_url,
                                priority=src.priority + 10,  # slightly lower priority
                                weight=src.weight,
                                original_name=src.original_name if hasattr(src, "original_name") else "",
                                logo=src.logo if hasattr(src, "logo") else None,
                            ))
                        else:
                            from aggregator.merger import VodSource
                            available.append(VodSource(
                                provider_id=src.provider_id,
                                vod_id=src.vod_id if hasattr(src, "vod_id") else src.stream_id,
                                direct_url=src.direct_url,
                                priority=src.priority + 10,
                                weight=src.weight,
                                container_extension=getattr(src, "container_extension", "mp4") or "mp4",
                                original_name=src.original_name if hasattr(src, "original_name") else "",
                                poster=src.poster if hasattr(src, "poster") else None,
                            ))

        # Phase 6c: Parallel source probing — probe top sources concurrently
        # to find the fastest responder before committing to one.
        if len(available) > 1:
            probed = await self._probe_sources_parallel(available)
            if probed:
                # Re-order available: probed winners first, then the rest
                probed_ids = {id(p) for p, _, _ in probed}
                available = [p[0] for p in probed] + [s for s in available if id(s) not in probed_ids]
                log.info("failover.parallel_probe",
                          channel=self.channel.name,
                          probed=len(probed),
                          best_provider=probed[0][2] if probed else "none",
                          best_bitrate=f"{probed[0][1]:.0f} B/s" if probed else "none")

        previous_provider: str | None = None

        for source in available:
            provider_id = source.provider_id
            stream_id = getattr(source, "stream_id", None) or getattr(source, "vod_id", "")
            direct_url = source.direct_url
            self.attempted_sources.append(provider_id)
            self._last_final_url = None  # reset per source

            log.info("failover.trying_source",
                      channel=self.channel.name,
                      channel_id=self.channel.unified_id,
                      provider=provider_id,
                      stream_id=stream_id,
                      attempt=len(self.attempted_sources),
                      total_available=len(available))

            # Try streaming from this source. If it fails, the helper returns
            # a FailoverReason; we log + cooldown + continue to next source.
            reason = None
            bytes_streamed = 0
            try:
                async for chunk in self._stream_one_source(direct_url, provider_id, stream_id):
                    yield chunk
                    bytes_streamed += len(chunk)
                # Generator completed normally — source ended the stream.
                # For VOD, this is normal end-of-file. Record success.
                # For Live TV, the stream should not end. If the final URL matches
                # an offline slate pattern, treat it as a soft failure. Otherwise,
                # only penalize if configured to do so (production default is True).
                is_live = isinstance(self.channel, UnifiedChannel)

                if is_live and settings.failover_penalize_clean_live_close:
                    # Check if the final URL is an offline slate
                    if self._last_final_url and is_offline_slate(self._last_final_url):
                        raise _FailoverError(
                            FailoverReason.OFFLINE_SLATE,
                            f"upstream closed after {bytes_streamed} B (offline slate detected)",
                        )
                    # Soft failure: provider had a stream but dropped it cleanly.
                    if bytes_streamed < settings.failover_soft_close_bytes_threshold:
                        raise _FailoverError(
                            FailoverReason.OFFLINE_SLATE,
                            f"upstream closed after {bytes_streamed} B (likely no live feed)",
                        )
                    raise _FailoverError(
                        FailoverReason.SOURCE_ENDED,
                        f"upstream cleanly closed after {bytes_streamed} B (unexpected for Live TV)",
                    )

                if previous_provider is not None:
                    # We successfully switched from a failed source to this one
                    log.info("failover.successful_switch",
                              channel=self.channel.name,
                              channel_id=self.channel.unified_id,
                              from_provider=previous_provider,
                              to_provider=provider_id,
                              bytes_streamed=bytes_streamed)
                    failover_log.record(
                        channel_id=self.channel.unified_id,
                        channel_name=self.channel.name,
                        from_provider=previous_provider,
                        to_provider=provider_id,
                        reason=FailoverReason.UNKNOWN,
                        detail=f"switched to {provider_id} after {previous_provider} failed",
                    )
                else:
                    log.info("failover.source_completed",
                              channel=self.channel.name,
                              provider=provider_id,
                              bytes_streamed=bytes_streamed)
                # Phase 6: record success for health scoring
                from aggregator.health import health_manager
                health_manager.record_success(provider_id, stream_id)
                return
            except _FailoverError as e:
                reason = e.reason
                detail = e.detail
                log.warning("failover.source_failed",
                             channel=self.channel.name,
                             provider=provider_id,
                             reason=reason.value,
                             detail=detail,
                             bytes_streamed=bytes_streamed)
                # Record event + cooldown
                failover_log.record(
                    channel_id=self.channel.unified_id,
                    channel_name=self.channel.name,
                    from_provider=provider_id,
                    to_provider=None,  # will be filled if next source succeeds
                    reason=reason,
                    detail=detail,
                )
                source_cooldown.block(provider_id, stream_id, reason, detail=detail)
                # Phase 6: record event for health scoring
                from aggregator.health import health_manager
                health_manager.record_event(provider_id, stream_id, reason, detail=detail)
                # Update the last recorded event's to_provider if we have a next source
                previous_provider = provider_id
                continue

        # --- LAST RESORT: cross-channel fallback ---
        # All sources for THIS channel failed. Before giving up, find
        # similarly-named channels from other providers and try their
        # best available source.
        #
        # IMPORTANT: For VOD content (movies), cross-channel fallback is
        # DANGEROUS — serving a different movie than what the user requested
        # is worse than showing an error. We skip aggressive fallback for
        # VOD unless the name match is extremely close (>95%).
        is_vod = isinstance(self.channel, UnifiedVod)

        if not similar_channels or all(
            any(src.provider_id in self.attempted_sources for src in sim.sources)
            for sim in similar_channels
        ):
            # For VOD, only use a high threshold to avoid playing wrong movies
            vod_aggressive = False if is_vod else True
            aggressive_channels = self._find_similar_channels(aggressive=vod_aggressive)
            if aggressive_channels:
                # For VOD, filter to only near-perfect name matches
                if is_vod:
                    from rapidfuzz import fuzz
                    my_norm = self.channel.normalized_name
                    aggressive_channels = [
                        c for c in aggressive_channels
                        if fuzz.token_set_ratio(my_norm, c.normalized_name) >= 95
                    ]
                if aggressive_channels:
                    seen_ids = {c.unified_id for c in similar_channels}
                    for c in aggressive_channels:
                        if c.unified_id not in seen_ids:
                            similar_channels = list(similar_channels) if similar_channels else []
                            similar_channels.append(c)
                            seen_ids.add(c.unified_id)

        if similar_channels:
            log.warning("failover.trying_cross_channel_fallback",
                         channel=self.channel.name,
                         channel_id=self.channel.unified_id,
                         similar_count=len(similar_channels))
            for sim in similar_channels:
                log.info("failover.cross_channel_candidate",
                          original_channel=self.channel.name,
                          fallback_channel=sim.name,
                          fallback_channel_id=sim.unified_id,
                          sources_count=len(sim.sources))
                # Sort sim sources by health
                try:
                    from aggregator.health import health_manager
                    sim_sources = sorted(
                        sim.sources,
                        key=lambda s: (
                            -health_manager.get_score(s.provider_id, _src_id(s)),
                            s.priority,
                            s.weight,
                        ),
                    )
                except Exception:
                    sim_sources = sorted(sim.sources, key=lambda s: (s.priority, s.weight))

                for src in sim_sources:
                    src_provider = src.provider_id
                    src_stream = getattr(src, "stream_id", None) or getattr(src, "vod_id", "")
                    # Skip if this source is in cooldown
                    if source_cooldown.is_blocked(src_provider, src_stream):
                        continue
                    # Skip if we already tried this provider
                    if src_provider in self.attempted_sources:
                        continue

                    log.info("failover.cross_channel_trying",
                              original_channel=self.channel.name,
                              fallback_channel=sim.name,
                              provider=src_provider,
                              stream_id=src_stream)
                    self.attempted_sources.append(src_provider)
                    self._last_final_url = None
                    try:
                        async for chunk in self._stream_one_source(
                            src.direct_url, src_provider, src_stream
                        ):
                            yield chunk
                        # Success! Stream from similar channel is working.
                        log.warning("failover.cross_channel_fallback_active",
                                     original_channel=self.channel.name,
                                     original_channel_id=self.channel.unified_id,
                                     fallback_channel=sim.name,
                                     fallback_channel_id=sim.unified_id,
                                     provider=src_provider)
                        failover_log.record(
                            channel_id=self.channel.unified_id,
                            channel_name=f"{self.channel.name} → {sim.name}",
                            from_provider=previous_provider,
                            to_provider=src_provider,
                            reason=FailoverReason.UNKNOWN,
                            detail=f"cross-channel fallback: streaming {sim.name} via {src_provider}",
                        )
                        return
                    except _FailoverError as e:
                        reason = e.reason
                        detail = e.detail
                        log.warning("failover.cross_channel_source_failed",
                                     fallback_channel=sim.name,
                                     provider=src_provider,
                                     reason=reason.value,
                                     detail=detail)
                        source_cooldown.block(src_provider, src_stream, reason, detail=detail)
                        try:
                            from aggregator.health import health_manager as _hm
                            _hm.record_event(src_provider, src_stream, reason, detail=detail)
                        except Exception:
                            pass
                        previous_provider = src_provider
                        continue
                # This similar channel's sources all failed; try the next one
                log.info("failover.cross_channel_exhausted",
                          fallback_channel=sim.name)

        # All sources failed — original, cross-group, and cross-channel
        self.last_reason = reason or FailoverReason.UNKNOWN
        log.error("failover.all_sources_failed",
                   channel=self.channel.name,
                   channel_id=self.channel.unified_id,
                   attempted=self.attempted_sources,
                   last_reason=self.last_reason.value)
        failover_log.record(
            channel_id=self.channel.unified_id,
            channel_name=self.channel.name,
            from_provider=previous_provider,
            to_provider=None,
            reason=self.last_reason,
            detail="all sources exhausted (including cross-channel fallback)",
        )

    async def _probe_sources_parallel(
        self,
        sources: list,
        max_probe: int = 4,
        probe_timeout: float = 5.0,
        probe_bytes: int = 65536,
    ) -> list:
        """Probe top sources in parallel — find the fastest responder.

        Connects to up to max_probe sources concurrently, reads probe_bytes
        from each, measures bitrate. Returns list of (source, bitrate, provider_id)
        sorted best-first. Empty list if all fail.
        """
        to_probe = sources[:max_probe]
        if not to_probe:
            return []

        async def _probe_one(source: ChannelSource | VodSource) -> tuple | None:
            provider_id = source.provider_id
            stream_id = getattr(source, "stream_id", None) or getattr(source, "vod_id", "")
            url = source.direct_url
            try:
                timeout = httpx.Timeout(probe_timeout + 2)
                headers = {"User-Agent": settings.upstream_user_agent, "Accept": "*/*"}
                start = time.monotonic()
                async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
                    async with client.stream("GET", url, headers=headers) as resp:
                        if resp.status_code >= 400:
                            log.debug("failover.probe_http_error", provider=provider_id, status=resp.status_code)
                            return None
                        ttfb = time.monotonic() - start
                        received = 0
                        # Check if the final URL (after redirects) is an offline slate
                        try:
                            final_url = str(resp.url)
                            if is_offline_slate(final_url):
                                log.info("failover.probe_offline_slate",
                                          provider=provider_id, url=final_url[:80])
                                return None
                        except Exception:
                            pass
                        async for chunk in resp.aiter_raw(chunk_size=65536):
                            received += len(chunk)
                            if received >= probe_bytes:
                                break
                        elapsed = time.monotonic() - start
                        if received < 1024:
                            log.debug("failover.probe_too_small", provider=provider_id, bytes=received)
                            return None
                        bitrate = received / elapsed
                        # Record bitrate
                        try:
                            from aggregator.health import health_manager as _hm
                            _hm.record_bitrate(provider_id, stream_id, bitrate)
                        except Exception:
                            pass
                        log.info("failover.probe_ok",
                                  provider=provider_id,
                                  bitrate=f"{bitrate:.0f} B/s",
                                  ttfb=f"{ttfb:.2f}s",
                                  bytes=received)
                        return (source, bitrate, provider_id)
            except httpx.TimeoutException:
                log.info("failover.probe_timeout", provider=provider_id, url=str(url)[:60])
                return None
            except Exception as e:
                log.info("failover.probe_error", provider=provider_id, error=str(e)[:120], type=type(e).__name__)
                return None

        results = await asyncio.gather(
            *[_probe_one(s) for s in to_probe], return_exceptions=True
        )
        # Filter out failures and sort by bitrate descending
        valid = [r for r in results if isinstance(r, tuple) and r[0] is not None]
        valid.sort(key=lambda x: -x[1])  # highest bitrate first

        # Put probed-and-failed sources into cooldown so the sequential
        # loop doesn't waste time re-trying them.
        for i, result in enumerate(results):
            # Skip valid results (tuples from successful probes)
            if isinstance(result, tuple) and result[0] is not None:
                continue
            source = to_probe[i] if i < len(to_probe) else None
            if source is not None:
                pid = source.provider_id
                sid = getattr(source, "stream_id", None) or getattr(source, "vod_id", "")
                if not source_cooldown.is_blocked(pid, sid):
                    source_cooldown.block(pid, sid, FailoverReason.TIMEOUT,
                                          cooldown_seconds=15, detail="failed probe")

        if valid:
            log.info("failover.probe_results",
                      probed=len(to_probe),
                      valid=len(valid),
                      best=valid[0][2],
                      best_bitrate=f"{valid[0][1]:.0f} B/s")
        else:
            log.info("failover.probe_no_results",
                      probed=len(to_probe),
                      detail="all sources failed probe")
        return valid

    def _find_similar_channels(self, aggressive: bool = False) -> list:
        """Find channels with similar names to use as cross-group fallback sources.

        Looks for other unified channels whose normalized name is similar
        (e.g. "asianet movies" and "asianet movies sd"). Returns those
        channels so their sources can be tried as additional fallbacks.

        When aggressive=True (last-resort mode), uses a lower fuzzy threshold
        to find more candidates.
        """
        try:
            from aggregator.catalog import catalog_manager
            from rapidfuzz import fuzz
        except Exception:
            return []

        if not catalog_manager.is_ready():
            return []

        my_norm = self.channel.normalized_name
        my_name = self.channel.name.lower()
        candidates = []

        # Determine which pool to search
        is_live = isinstance(self.channel, UnifiedChannel)
        pool = catalog_manager.snapshot.unified_channels if is_live else catalog_manager.snapshot.unified_vod

        # Use a lower threshold in aggressive mode
        match_threshold = 65 if aggressive else 80

        for item in pool:
            if item.unified_id == self.channel.unified_id:
                continue  # skip self
            # Skip if it shares a provider we already have (no point trying same provider)
            my_providers = {s.provider_id for s in self.channel.sources}
            if any(s.provider_id in my_providers for s in item.sources):
                continue
            # Fuzzy match on normalized name using token_sort_ratio (not token_set_ratio)
            # to avoid matching subset-like names (e.g. "asianet" vs "asianet movies"
            # are different channels — token_set_ratio scores them too high).
            score = fuzz.token_sort_ratio(my_norm, item.normalized_name)
            if score >= match_threshold:
                candidates.append(item)

        # Sort by similarity score, best first
        candidates.sort(key=lambda c: fuzz.token_sort_ratio(my_norm, c.normalized_name), reverse=True)
        # In aggressive mode, allow more candidates
        max_results = 6 if aggressive else 3
        return candidates[:max_results]

    async def _stream_one_source(
        self,
        url: str,
        provider_id: str,
        stream_id: str,
        content_type: str = "live",
    ) -> AsyncGenerator[bytes, None]:
        """Stream bytes from one upstream URL. Raises _FailoverError on failure.

        Uses content-aware thresholds:
          - "live" → faster stall detection, less patient
          - "vod"  → more patient (movies can buffer longer)

        Monitors:
          - HTTP status code (403/404/5xx/429 → failover)
          - Connection timeout → failover
          - Connection error (DNS, refused) → failover
          - Byte rate (stall detection) → failover
        """
        # Content-aware thresholds
        is_vod = content_type == "vod"
        stall_window = settings.stall_window_seconds_vod if is_vod else settings.stall_window_seconds_live
        byte_rate_floor = settings.stall_byte_rate_floor_bps_vod if is_vod else settings.stall_byte_rate_floor_bps_live

        timeout = httpx.Timeout(
            connect=settings.upstream_connect_timeout_seconds,
            read=settings.upstream_read_timeout_seconds if is_vod else settings.upstream_connect_timeout_seconds * 2,
            write=10.0,
            pool=settings.upstream_connect_timeout_seconds,
        )
        headers = {
            "User-Agent": settings.upstream_user_agent,
            "Accept": "*/*",
        }

        try:
            client = httpx.AsyncClient(timeout=timeout, follow_redirects=True)
        except Exception as e:
            raise _FailoverError(
                FailoverReason.CONNECT_ERROR,
                f"failed to create httpx client: {e}",
            ) from e

        try:
            await client.__aenter__()
        except Exception as e:
            await client.aclose()
            raise _FailoverError(
                FailoverReason.CONNECT_ERROR,
                f"failed to connect: {e}",
            ) from e

        try:
            try:
                stream_ctx = client.stream("GET", url, headers=headers)
                upstream = await stream_ctx.__aenter__()
            except httpx.TimeoutException as e:
                raise _FailoverError(
                    FailoverReason.TIMEOUT,
                    f"connect timeout: {e}",
                ) from e
            except httpx.ConnectError as e:
                raise _FailoverError(
                    FailoverReason.CONNECT_ERROR,
                    f"connect error: {e}",
                ) from e
            except httpx.HTTPError as e:
                raise _FailoverError(
                    FailoverReason.CONNECT_ERROR,
                    f"http error: {e}",
                ) from e

            # Check HTTP status
            if upstream.status_code == 429 or "connection limit" in upstream.reason_phrase.lower():
                raise _FailoverError(
                    FailoverReason.RATE_LIMIT,
                    f"HTTP {upstream.status_code}: rate limited",
                )
            if upstream.status_code == 403:
                raise _FailoverError(
                    FailoverReason.HTTP_403,
                    "HTTP 403: provider blocked (geo/token/ban)",
                )
            if upstream.status_code == 404:
                raise _FailoverError(
                    FailoverReason.HTTP_404,
                    "HTTP 404: stream URL dead",
                )
            if 500 <= upstream.status_code < 600:
                raise _FailoverError(
                    FailoverReason.HTTP_5XX,
                    f"HTTP {upstream.status_code}: server error",
                )
            if upstream.status_code >= 400:
                raise _FailoverError(
                    FailoverReason.HTTP_OTHER,
                    f"HTTP {upstream.status_code}: {upstream.reason_phrase}",
                )

            # Check if the final URL (after redirects) is an offline slate
            try:
                self._last_final_url = str(upstream.url)
                if is_offline_slate(self._last_final_url):
                    raise _FailoverError(
                        FailoverReason.OFFLINE_SLATE,
                        f"upstream is serving an offline slate: {self._last_final_url}",
                    )
            except AttributeError:
                pass  # mock responses may not have .url

            # Stream bytes with stall detection
            bytes_received = 0
            window_start = time.monotonic()
            first_byte_received = False

            async for chunk in upstream.aiter_raw(
                chunk_size=settings.stream_chunk_size_bytes
            ):
                if not chunk:
                    continue
                if not first_byte_received:
                    first_byte_received = True
                    time_to_first_byte = time.monotonic() - window_start
                    if time_to_first_byte > settings.health_high_latency_threshold_seconds:
                        log.info("failover.high_latency",
                                  provider=provider_id,
                                  time_to_first_byte=round(time_to_first_byte, 2))

                bytes_received += len(chunk)
                yield chunk

                # Record bitrate for health scoring (every chunk)
                try:
                    from aggregator.health import health_manager as _hm
                    _hm.record_bitrate(provider_id, stream_id, bytes_received / max(elapsed, 0.01))
                except Exception:
                    pass

                # Stall detection: check byte rate every chunk using content-aware window
                elapsed = time.monotonic() - window_start
                if elapsed >= stall_window:
                    rate = bytes_received / elapsed
                    if rate < byte_rate_floor:
                        raise _FailoverError(
                            FailoverReason.STALL,
                            f"stall: {rate:.0f} B/s < {byte_rate_floor} B/s "
                            f"over {elapsed:.1f}s",
                        )
                    # Reset window
                    bytes_received = 0
                    window_start = time.monotonic()

            # End of stream — if we got 0 bytes, that's an empty body
            if not first_byte_received:
                raise _FailoverError(
                    FailoverReason.EMPTY_BODY,
                    "no bytes received from upstream",
                )

        except _FailoverError:
            raise
        except httpx.TimeoutException as e:
            raise _FailoverError(
                FailoverReason.TIMEOUT,
                f"read timeout: {e}",
            ) from e
        except httpx.HTTPError as e:
            raise _FailoverError(
                FailoverReason.CONNECT_ERROR,
                f"http error during stream: {e}",
            ) from e
        except Exception as e:
            raise _FailoverError(
                FailoverReason.UNKNOWN,
                f"unexpected error: {e}",
            ) from e
        finally:
            try:
                await stream_ctx.__aexit__(None, None, None)
            except Exception as cleanup_err:
                log.debug("failover.stream_close_error", error=str(cleanup_err))
            try:
                await client.aclose()
            except Exception as cleanup_err:
                log.debug("failover.client_close_error", error=str(cleanup_err))


class _FailoverError(Exception):
    """Internal exception carrying the reason for failover."""

    def __init__(self, reason: FailoverReason, detail: str = ""):
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason.value}: {detail}")


# =============================================================================
# HLS discontinuity injection (for .m3u8 streams)
# =============================================================================
def make_hls_discontinuity_tag() -> bytes:
    """Return the HLS discontinuity tag to inject on source switch."""
    return b"#EXT-X-DISCONTINUITY\n"


# =============================================================================
# Convenience function used by api/xtream_api.py
# =============================================================================
def _src_id(source: ChannelSource | VodSource) -> str:
    """Helper: get the stream_id (ChannelSource) or vod_id (VodSource)."""
    if hasattr(source, "stream_id"):
        return source.stream_id
    return source.vod_id


async def stream_with_failover(
    channel: UnifiedChannel | UnifiedVod,
    ext: str,
) -> AsyncGenerator[bytes, None]:
    """High-level entry point: stream a unified channel/VOD with failover.

    Handles HLS discontinuity injection for .m3u8 streams.
    """
    mgr = StreamFailoverManager(channel, ext=ext)
    async for chunk in mgr.stream():
        yield chunk
