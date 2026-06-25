"""Tests for the Phase 6 health scoring system.

Tests cover:
  - Initial score is 100 for unseen sources
  - HTTP 4xx/5xx event → -20 deduction (plus -30 failover deduction = -50)
  - Stall event → -15 deduction (plus -30 failover deduction = -45)
  - Timeout/connect error → -10 deduction (plus -30 = -40)
  - Score never goes below 0
  - record_success() sets last_success_at + clean_since
  - apply_recovery() gives +5 per clean window
  - Full reset to 100 after 1 hour of clean operation
  - best_source() picks highest-score source, then lowest priority
  - best_source() falls back to priority+weight when scores tie
  - Health snapshot endpoint data shape
"""
from __future__ import annotations

import time

import pytest

from aggregator.failover import FailoverReason
from aggregator.health import HealthManager, health_manager
from aggregator.merger import ChannelSource, UnifiedChannel


# =============================================================================
# Fixtures
# =============================================================================
@pytest.fixture
def fresh_health_manager():
    """Provide a fresh HealthManager for each test (not the singleton)."""
    mgr = HealthManager()
    yield mgr
    mgr.clear()


@pytest.fixture
def reset_singleton():
    """Reset the module-level health_manager singleton."""
    health_manager.clear()
    yield
    health_manager.clear()


def _make_source(provider: str, stream_id: str, priority: int = 10) -> ChannelSource:
    return ChannelSource(
        provider_id=provider,
        stream_id=stream_id,
        direct_url=f"https://{provider}.local/{stream_id}.ts",
        priority=priority,
        weight=1,
    )


# =============================================================================
# Initial state
# =============================================================================
class TestInitialHealth:
    def test_unseen_source_defaults_to_100(self, fresh_health_manager):
        assert fresh_health_manager.get_score("p1", "s1") == 100

    def test_seen_source_starts_at_100(self, fresh_health_manager):
        # Recording an event creates the source, but score only changes
        # by the impact amount
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        # -30 (failover) + -20 (HTTP error) = -50
        assert fresh_health_manager.get_score("p1", "s1") == 50


# =============================================================================
# Deductions
# =============================================================================
class TestDeductions:
    def test_http_403_deduction(self, fresh_health_manager):
        """HTTP 403 → -20 (HTTP error) + -30 (failover) = -50."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        assert fresh_health_manager.get_score("p1", "s1") == 50

    def test_http_404_deduction(self, fresh_health_manager):
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_404)
        assert fresh_health_manager.get_score("p1", "s1") == 50

    def test_http_5xx_deduction(self, fresh_health_manager):
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_5XX)
        assert fresh_health_manager.get_score("p1", "s1") == 50

    def test_rate_limit_deduction(self, fresh_health_manager):
        fresh_health_manager.record_event("p1", "s1", FailoverReason.RATE_LIMIT)
        assert fresh_health_manager.get_score("p1", "s1") == 50

    def test_stall_deduction(self, fresh_health_manager):
        """Stall → -15 + -30 (failover) = -45."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.STALL)
        assert fresh_health_manager.get_score("p1", "s1") == 55

    def test_timeout_deduction(self, fresh_health_manager):
        """Timeout → -10 + -30 = -40."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.TIMEOUT)
        assert fresh_health_manager.get_score("p1", "s1") == 60

    def test_connect_error_deduction(self, fresh_health_manager):
        fresh_health_manager.record_event("p1", "s1", FailoverReason.CONNECT_ERROR)
        assert fresh_health_manager.get_score("p1", "s1") == 60

    def test_empty_body_deduction(self, fresh_health_manager):
        fresh_health_manager.record_event("p1", "s1", FailoverReason.EMPTY_BODY)
        assert fresh_health_manager.get_score("p1", "s1") == 50

    def test_score_clamped_at_zero(self, fresh_health_manager):
        """Multiple failures shouldn't push score below 0."""
        for _ in range(10):
            fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        assert fresh_health_manager.get_score("p1", "s1") == 0

    def test_multiple_events_accumulate(self, fresh_health_manager):
        """Two HTTP errors → -50 + -50 = -100, clamped to 0."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        assert fresh_health_manager.get_score("p1", "s1") == 50
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_5XX)
        assert fresh_health_manager.get_score("p1", "s1") == 0


# =============================================================================
# Success + recovery
# =============================================================================
class TestRecovery:
    def test_record_success_sets_last_success(self, fresh_health_manager):
        fresh_health_manager.record_success("p1", "s1")
        source = fresh_health_manager.get_source("p1", "s1")
        assert source is not None
        assert source.last_success_at is not None
        assert source.clean_since is not None

    def test_apply_recovery_no_change_for_unseen_sources(self, fresh_health_manager):
        # No sources recorded → nothing to recover
        changed = fresh_health_manager.apply_recovery()
        assert changed == 0

    def test_apply_recovery_no_change_for_dirty_sources(self, fresh_health_manager):
        """Sources with a recent event (not clean) shouldn't recover."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        # clean_since is None after an event
        source = fresh_health_manager.get_source("p1", "s1")
        assert source.clean_since is None
        changed = fresh_health_manager.apply_recovery()
        assert changed == 0
        assert fresh_health_manager.get_score("p1", "s1") == 50

    def test_apply_recovery_adds_5_for_clean_sources(self, fresh_health_manager):
        """Sources with clean_since set get +5 per recovery pass."""
        # First damage the source
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        assert fresh_health_manager.get_score("p1", "s1") == 50
        # Then mark it as clean (success after the failure)
        fresh_health_manager.record_success("p1", "s1")
        # Rewind clean_since to simulate one full clean window has passed
        import time as _time
        source = fresh_health_manager.get_source("p1", "s1")
        source.clean_since = _time.monotonic() - 360  # 6 min ago (> 5 min window)
        # Apply recovery
        changed = fresh_health_manager.apply_recovery()
        assert changed == 1
        assert fresh_health_manager.get_score("p1", "s1") == 55  # 50 + 5

    def test_apply_recovery_clamps_at_100(self, fresh_health_manager):
        """Recovery shouldn't push score above 100."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        fresh_health_manager.record_success("p1", "s1")
        import time as _time
        source = fresh_health_manager.get_source("p1", "s1")
        # Each apply_recovery() pass adds +5. Rewind clean_since so each pass
        # sees the source as eligible for recovery.
        for _ in range(20):
            source.clean_since = _time.monotonic() - 360
            fresh_health_manager.apply_recovery()
        assert fresh_health_manager.get_score("p1", "s1") == 100

    def test_full_reset_after_one_hour(self, fresh_health_manager):
        """After 1 hour of clean operation, score resets to 100."""
        # Damage the source
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        assert fresh_health_manager.get_score("p1", "s1") == 50

        # Simulate 1+ hour passing since the last deduction
        source = fresh_health_manager.get_source("p1", "s1")
        # Rewind last_deduction_at by 2 hours
        source.last_deduction_at = time.monotonic() - 7200  # 2 hours ago
        source.clean_since = time.monotonic() - 7200

        changed = fresh_health_manager.apply_recovery()
        assert changed == 1
        assert fresh_health_manager.get_score("p1", "s1") == 100

    def test_record_success_resets_clean_streak_after_failure(self, fresh_health_manager):
        """A success after a failure starts a new clean streak."""
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403)
        source = fresh_health_manager.get_source("p1", "s1")
        assert source.clean_since is None
        fresh_health_manager.record_success("p1", "s1")
        assert source.clean_since is not None


# =============================================================================
# best_source selection
# =============================================================================
class TestBestSource:
    def test_picks_highest_score(self, fresh_health_manager):
        """When scores differ, highest score wins (regardless of priority)."""
        # Damage provider A
        fresh_health_manager.record_event("a", "1", FailoverReason.HTTP_403)
        # A is now 50, B is still 100
        sources = [
            _make_source("a", "1", priority=10),  # lower priority but score 50
            _make_source("b", "2", priority=20),  # higher priority but score 100
        ]
        best = fresh_health_manager.best_source(sources)
        assert best is not None
        assert best.provider_id == "b"  # higher score wins

    def test_ties_broken_by_priority(self, fresh_health_manager):
        """When scores tie, lower priority number wins."""
        sources = [
            _make_source("a", "1", priority=20),
            _make_source("b", "2", priority=10),
        ]
        # Both scores are 100 (unseen)
        best = fresh_health_manager.best_source(sources)
        assert best is not None
        assert best.provider_id == "b"  # priority 10 wins

    def test_empty_sources_returns_none(self, fresh_health_manager):
        assert fresh_health_manager.best_source([]) is None

    def test_single_source_returns_it(self, fresh_health_manager):
        sources = [_make_source("a", "1")]
        best = fresh_health_manager.best_source(sources)
        assert best is not None
        assert best.provider_id == "a"

    def test_three_sources_highest_score_wins(self, fresh_health_manager):
        # A: damaged (score 50)
        fresh_health_manager.record_event("a", "1", FailoverReason.HTTP_403)
        # B: also damaged (score 50)
        fresh_health_manager.record_event("b", "2", FailoverReason.HTTP_403)
        # C: healthy (score 100)
        sources = [
            _make_source("a", "1", priority=10),
            _make_source("b", "2", priority=20),
            _make_source("c", "3", priority=30),
        ]
        best = fresh_health_manager.best_source(sources)
        assert best is not None
        assert best.provider_id == "c"

    def test_all_damaged_picks_least_damaged(self, fresh_health_manager):
        """All sources damaged — pick the one with the highest score."""
        # A: 1 event (score 50)
        fresh_health_manager.record_event("a", "1", FailoverReason.HTTP_403)
        # B: 2 events (score 0)
        fresh_health_manager.record_event("b", "2", FailoverReason.HTTP_403)
        fresh_health_manager.record_event("b", "2", FailoverReason.HTTP_403)
        sources = [
            _make_source("a", "1", priority=10),
            _make_source("b", "2", priority=20),
        ]
        best = fresh_health_manager.best_source(sources)
        assert best is not None
        assert best.provider_id == "a"  # score 50 beats score 0


# =============================================================================
# Snapshot for admin dashboard
# =============================================================================
class TestHealthSnapshot:
    def test_empty_snapshot(self, fresh_health_manager):
        snap = fresh_health_manager.get_health_snapshot()
        assert snap["total_sources"] == 0
        assert snap["healthy_sources"] == 0
        assert snap["degraded_sources"] == 0
        assert snap["unhealthy_sources"] == 0
        assert snap["sources"] == []

    def test_snapshot_with_sources(self, fresh_health_manager):
        # Healthy (no events)
        fresh_health_manager.record_success("a", "1")
        # Degraded (one event = score 50)
        fresh_health_manager.record_event("b", "2", FailoverReason.HTTP_403)
        # Unhealthy (two events = score 0)
        fresh_health_manager.record_event("c", "3", FailoverReason.HTTP_403)
        fresh_health_manager.record_event("c", "3", FailoverReason.HTTP_5XX)

        snap = fresh_health_manager.get_health_snapshot()
        assert snap["total_sources"] == 3
        assert snap["healthy_sources"] == 1  # a
        assert snap["degraded_sources"] == 1  # b (score 50)
        assert snap["unhealthy_sources"] == 1  # c (score 0)

    def test_source_to_dict_shape(self, fresh_health_manager):
        fresh_health_manager.record_event("p1", "s1", FailoverReason.HTTP_403, detail="test")
        source = fresh_health_manager.get_source("p1", "s1")
        d = source.to_dict()
        assert d["provider_id"] == "p1"
        assert d["stream_id"] == "s1"
        assert d["score"] == 50
        assert d["total_events"] == 1
        assert d["total_failovers"] == 1
        assert len(d["recent_events"]) == 1
        assert d["recent_events"][0]["reason"] == "http_403"
        assert d["recent_events"][0]["impact"] == -50
        assert d["recent_events"][0]["detail"] == "test"


# =============================================================================
# Integration: best_source via UnifiedChannel
# =============================================================================
class TestUnifiedChannelBestSource:
    def test_best_source_uses_health(self, reset_singleton):
        """UnifiedChannel.best_source() should consult health_manager."""
        # Damage provider A
        health_manager.record_event("a", "1", FailoverReason.HTTP_403)
        channel = UnifiedChannel(
            unified_id="test",
            name="Test",
            normalized_name="test",
            sources=[
                _make_source("a", "1", priority=10),
                _make_source("b", "2", priority=20),
            ],
        )
        best = channel.best_source()
        # A is damaged (score 50), B is healthy (score 100) → B wins
        # despite B having higher priority number
        assert best is not None
        assert best.provider_id == "b"

    def test_best_source_falls_back_to_priority_when_health_tied(self, reset_singleton):
        """When all sources are unseen (score 100), priority decides."""
        channel = UnifiedChannel(
            unified_id="test",
            name="Test",
            normalized_name="test",
            sources=[
                _make_source("a", "1", priority=20),
                _make_source("b", "2", priority=10),
            ],
        )
        best = channel.best_source()
        assert best is not None
        assert best.provider_id == "b"  # priority 10 wins


# =============================================================================
# Integration: failover manager records events into health_manager
# =============================================================================
class TestFailoverHealthIntegration:
    """Verify that the failover manager calls health_manager on failures."""

    async def test_failover_triggers_health_deduction(self, reset_singleton):

        from aggregator.failover import StreamFailoverManager, failover_log, source_cooldown

        # All state clean
        failover_log.clear()
        source_cooldown.clear()

        class MockStreamResponse:
            def __init__(self, status_code=200, chunks=None, reason="OK"):
                self.status_code = status_code
                self.reason_phrase = reason
                self._chunks = chunks or []

            async def aiter_raw(self, chunk_size=1024):
                for c in self._chunks:
                    yield c

            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False

        class MockClient:
            def __init__(self, *args, **kwargs): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False
            async def aclose(self): pass
            def stream(self, method, url, **kwargs):
                # _make_source uses https://{provider}.local/...
                if "://a." in url:
                    return MockStreamResponse(403, [], "Forbidden")
                return MockStreamResponse(200, [b"OK"], "OK")

        channel = UnifiedChannel(
            unified_id="test",
            name="Test",
            normalized_name="test",
            sources=[
                _make_source("a", "1", priority=10),
                _make_source("b", "2", priority=20),
            ],
        )

        from config import settings
        original_penalize = settings.failover_penalize_clean_live_close
        settings.failover_penalize_clean_live_close = False

        import aggregator.failover as failover_module
        original = failover_module.httpx.AsyncClient
        failover_module.httpx.AsyncClient = MockClient

        try:
            mgr = StreamFailoverManager(channel, ext="ts")
            chunks = [c async for c in mgr.stream()]
            assert b"".join(chunks) == b"OK"

            # Provider A should now have a damaged health score
            assert health_manager.get_score("a", "1") == 50  # -50 for HTTP_403+failover
            # Provider B should have a recorded success (clean_since set)
            b_source = health_manager.get_source("b", "2")
            assert b_source is not None
            assert b_source.last_success_at is not None
        finally:
            failover_module.httpx.AsyncClient = original
            settings.failover_penalize_clean_live_close = original_penalize
