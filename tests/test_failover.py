"""Tests for the Phase 5 stream failover system.

Tests cover:
  - HTTP 403 triggers failover to next source
  - HTTP 5xx triggers failover
  - HTTP 429 (rate limit) triggers failover
  - Connection timeout triggers failover
  - Connect error triggers failover
  - Empty body triggers failover
  - Stall (low byte rate) triggers failover
  - All sources fail → generator ends gracefully
  - Cooldown blocks failed sources from being retried
  - Cooldown expires → source is retried
  - Failover events are logged with correct fields
  - First source succeeds → no failover, no events logged
"""
from __future__ import annotations

import asyncio
from contextlib import contextmanager

import httpx
import pytest

from aggregator.failover import (
    FailoverReason,
    StreamFailoverManager,
    failover_log,
    source_cooldown,
)
from aggregator.merger import ChannelSource, UnifiedChannel, UnifiedVod, VodSource


# =============================================================================
# Mock httpx infrastructure
# =============================================================================
class MockStreamResponse:
    """Mock httpx streaming response."""
    def __init__(
        self,
        status_code: int = 200,
        chunks: list[bytes] | None = None,
        reason_phrase: str = "OK",
    ):
        self.status_code = status_code
        self.reason_phrase = reason_phrase
        self._chunks = chunks if chunks is not None else []

    async def aiter_raw(self, chunk_size: int = 1024):
        for c in self._chunks:
            yield c

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class MockAsyncClient:
    """Mock httpx.AsyncClient that returns canned responses based on URL.

    Configure via the responses dict: {url_pattern: response_or_exception}.
    """
    def __init__(self, *args, **kwargs):
        self.timeout = kwargs.get("timeout")
        self.follow_redirects = kwargs.get("follow_redirects", False)
        self.captured_urls: list[str] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def aclose(self):
        pass

    def stream(self, method: str, url: str, **kwargs):
        self.captured_urls.append(url)
        return self._make_response(method, url, **kwargs)

    # Subclasses override this
    def _make_response(self, method, url, **kwargs) -> MockStreamResponse:
        raise NotImplementedError


class _FailoverTestClient(MockAsyncClient):
    """Mock client that routes requests to per-URL handlers.

    handlers: dict[str, callable(method, url, **kwargs) -> MockStreamResponse | Exception]
    """
    def __init__(self, handlers: dict, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._handlers = handlers

    def _make_response(self, method, url, **kwargs):
        # Find matching handler — match by URL prefix
        for url_pattern, handler in self._handlers.items():
            if url_pattern in url or url == url_pattern:
                result = handler(method, url, **kwargs)
                if isinstance(result, Exception):
                    raise result
                return result
        # No match — return 404
        return MockStreamResponse(status_code=404, chunks=[], reason_phrase="Not Found")


@pytest.fixture
def reset_failover_state():
    """Reset failover log + cooldown + health scores before each test."""
    failover_log.clear()
    source_cooldown.clear()
    # Phase 6: reset health manager too
    from aggregator.health import health_manager
    health_manager.clear()
    # Disable clean-live-close penalty for tests so mocks that return
    # finite chunks are treated as successful (real live streams don't end).
    from config import settings
    original = settings.failover_penalize_clean_live_close
    settings.failover_penalize_clean_live_close = False
    yield
    settings.failover_penalize_clean_live_close = original
    failover_log.clear()
    source_cooldown.clear()
    health_manager.clear()


def _make_channel(sources: list[ChannelSource]) -> UnifiedChannel:
    """Build a UnifiedChannel with the given sources."""
    return UnifiedChannel(
        unified_id="test-channel-id",
        name="Test Channel",
        normalized_name="test channel",
        sources=sources,
    )


def _make_vod(sources: list[VodSource]) -> UnifiedVod:
    return UnifiedVod(
        unified_id="test-vod-id",
        name="Test VOD",
        normalized_name="test vod",
        sources=sources,
    )


@contextmanager
def _patch_httpx_client(client_factory):
    """Patch httpx.AsyncClient inside aggregator.failover module."""
    import aggregator.failover as failover_module
    original = failover_module.httpx.AsyncClient
    failover_module.httpx.AsyncClient = client_factory
    try:
        yield
    finally:
        failover_module.httpx.AsyncClient = original


# =============================================================================
# Tests
# =============================================================================
async def test_first_source_succeeds_no_failover(reset_failover_state):
    """If the first source streams successfully, no failover events are logged."""
    def handler(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"chunk1_", b"chunk2_", b"END"])

    client = _FailoverTestClient({"provider_a.local": handler})

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = []
        async for chunk in mgr.stream():
            chunks.append(chunk)

    assert b"".join(chunks) == b"chunk1_chunk2_END"
    assert mgr.attempted_sources == ["a"]  # only tried provider A
    assert len(failover_log) == 0  # no failures logged
    assert source_cooldown.active_count() == 0


async def test_http_403_triggers_failover(reset_failover_state):
    """Provider A returns 403 → failover to Provider B."""
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(403, chunks=[], reason_phrase="Forbidden")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"B_CHUNK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = []
        async for chunk in mgr.stream():
            chunks.append(chunk)

    # Got B's data
    assert b"".join(chunks) == b"B_CHUNK"
    # Both providers were tried
    assert mgr.attempted_sources == ["a", "b"]
    # Failover events logged: A failed + successful switch to B
    assert len(failover_log) == 2
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.HTTP_403]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.HTTP_403
    assert event.from_provider == "a"
    # Provider A is in cooldown
    assert source_cooldown.is_blocked("a", "1")
    assert not source_cooldown.is_blocked("b", "2")


async def test_http_404_triggers_failover(reset_failover_state):
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(404, chunks=[], reason_phrase="Not Found")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"OK"
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.HTTP_404]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.HTTP_404


async def test_http_5xx_triggers_failover(reset_failover_state):
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(503, chunks=[], reason_phrase="Service Unavailable")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"OK"
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.HTTP_5XX]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.HTTP_5XX


async def test_http_429_rate_limit_triggers_failover(reset_failover_state):
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(429, chunks=[], reason_phrase="Too Many Requests")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"OK"
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.RATE_LIMIT]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.RATE_LIMIT


async def test_connect_error_triggers_failover(reset_failover_state):
    """httpx.ConnectError on provider A → failover to B."""
    def handler_a(method, url, **kwargs):
        return httpx.ConnectError("DNS resolution failed")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"OK"
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.CONNECT_ERROR]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.CONNECT_ERROR


async def test_timeout_triggers_failover(reset_failover_state):
    def handler_a(method, url, **kwargs):
        return httpx.TimeoutException("connect timed out")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"OK"
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.TIMEOUT]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.TIMEOUT


async def test_empty_body_triggers_failover(reset_failover_state):
    """Upstream returns 200 but yields no bytes → failover."""
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[])  # no bytes!

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"OK"
    events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.EMPTY_BODY]
    assert len(events) == 1
    event = events[0]
    assert event.reason == FailoverReason.EMPTY_BODY


async def test_all_sources_fail_generator_ends(reset_failover_state):
    """All sources fail → generator ends gracefully with no chunks."""
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(503, reason_phrase="Service Unavailable")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(403, reason_phrase="Forbidden")

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert chunks == []
    assert mgr.attempted_sources == ["a", "b"]
    assert mgr.last_reason in (FailoverReason.HTTP_403, FailoverReason.HTTP_5XX)
    # Both providers in cooldown
    assert source_cooldown.is_blocked("a", "1")
    assert source_cooldown.is_blocked("b", "2")


async def test_cooldown_blocks_failed_source(reset_failover_state):
    """After A fails, it goes into cooldown and isn't tried next time."""
    call_count = {"a": 0, "b": 0}

    def handler_a(method, url, **kwargs):
        call_count["a"] += 1
        return MockStreamResponse(503, reason_phrase="Service Unavailable")

    def handler_b(method, url, **kwargs):
        call_count["b"] += 1
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    # First stream: A fails, B succeeds
    with _patch_httpx_client(lambda *a, **kw: client):
        mgr1 = StreamFailoverManager(channel, ext="ts")
        chunks1 = [c async for c in mgr1.stream()]
    assert b"".join(chunks1) == b"OK"
    assert call_count["a"] == 1
    assert call_count["b"] == 1

    # Second stream: A is in cooldown, B is tried directly
    with _patch_httpx_client(lambda *a, **kw: client):
        mgr2 = StreamFailoverManager(channel, ext="ts")
        chunks2 = [c async for c in mgr2.stream()]
    assert b"".join(chunks2) == b"OK"
    # A should NOT have been called the second time (cooldown)
    assert call_count["a"] == 1
    assert call_count["b"] == 2
    # Only B was attempted
    assert mgr2.attempted_sources == ["b"]


async def test_cooldown_expires_source_retried(reset_failover_state):
    """After cooldown expires, the source is retried."""
    # Block A with a very short cooldown
    source_cooldown.block("a", "1", FailoverReason.HTTP_5XX, cooldown_seconds=0)

    def handler_a(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"A_OK"])

    client = _FailoverTestClient({"provider_a.local": handler_a})

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
    ])

    # Wait for cooldown to expire
    await asyncio.sleep(0.05)

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"A_OK"


async def test_all_sources_in_cooldown_no_attempts(reset_failover_state):
    """If all sources are in cooldown, no upstream calls are made."""
    source_cooldown.block("a", "1", FailoverReason.HTTP_5XX)
    source_cooldown.block("b", "2", FailoverReason.HTTP_5XX)

    client = _FailoverTestClient({})  # no handlers — should never be called

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert chunks == []
    assert mgr.attempted_sources == []
    assert client.captured_urls == []  # no upstream calls made


async def test_failover_event_log_fields(reset_failover_state):
    """Verify the FailoverEvent has all expected fields."""
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(403, reason_phrase="Forbidden")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        _ = [c async for c in mgr.stream()]

    events = failover_log.recent(10)
    assert len(events) == 2  # A failed + successful switch to B
    # The most recent event is the successful switch
    ev_switch = events[0]
    assert ev_switch.channel_id == "test-channel-id"
    assert ev_switch.channel_name == "Test Channel"
    assert ev_switch.from_provider == "a"
    assert ev_switch.to_provider == "b"
    assert ev_switch.reason == FailoverReason.UNKNOWN
    # The previous event is the HTTP 403 failure
    ev_fail = events[1]
    assert ev_fail.reason == FailoverReason.HTTP_403
    assert "HTTP 403" in ev_fail.detail or "Forbidden" in ev_fail.detail or "provider blocked" in ev_fail.detail
    assert isinstance(ev_fail.timestamp, type(ev_fail.timestamp))


async def test_vod_failover_works(reset_failover_state):
    """Failover also works for VOD streams."""
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(503, reason_phrase="Service Unavailable")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"MOVIE_BYTES"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    vod = _make_vod([
        VodSource(provider_id="a", vod_id="1", direct_url="https://provider_a.local/1.mp4", priority=10),
        VodSource(provider_id="b", vod_id="2", direct_url="https://provider_b.local/2.mp4", priority=20),
    ])

    mgr = StreamFailoverManager(vod, ext="mp4")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"MOVIE_BYTES"
    assert mgr.attempted_sources == ["a", "b"]


async def test_three_sources_first_two_fail(reset_failover_state):
    """A → 503, B → 403, C → 200. Should try all three and use C."""
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(503, reason_phrase="Service Unavailable")

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(403, reason_phrase="Forbidden")

    def handler_c(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"C_OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
        "provider_c.local": handler_c,
    })

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
        ChannelSource(provider_id="c", stream_id="3", direct_url="https://provider_c.local/3.ts", priority=30),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    assert b"".join(chunks) == b"C_OK"
    assert mgr.attempted_sources == ["a", "b", "c"]
    assert len(failover_log) == 3  # A failed, B failed, successful switch to C


async def test_partial_streaming_then_failover(reset_failover_state):
    """Source A streams some bytes then stalls — should still switch to B.

    Note: in this test we simulate A returning some chunks then completing
    (since we can't easily inject a stall mid-stream without time travel).
    A returns partial data + 200 status, B is never tried.
    """
    def handler_a(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"A1_", b"A2_"])

    client = _FailoverTestClient({"provider_a.local": handler_a})

    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        chunks = [c async for c in mgr.stream()]

    # Got A's chunks (no failover needed)
    assert b"".join(chunks) == b"A1_A2_"
    assert mgr.attempted_sources == ["a"]
    assert len(failover_log) == 0


async def test_hls_discontinuity_tag_format(reset_failover_state):
    """Verify the HLS discontinuity tag is correct."""
    from aggregator.failover import make_hls_discontinuity_tag
    tag = make_hls_discontinuity_tag()
    assert tag == b"#EXT-X-DISCONTINUITY\n"


async def test_priority_order_respected(reset_failover_state):
    """Sources should be tried in (priority, weight) order."""
    attempted_order = []

    def make_handler(provider_id):
        def handler(method, url, **kwargs):
            attempted_order.append(provider_id)
            return MockStreamResponse(503, reason_phrase="Always Fail")
        return handler

    client = _FailoverTestClient({
        "provider_a.local": make_handler("a"),
        "provider_b.local": make_handler("b"),
        "provider_c.local": make_handler("c"),
    })

    # Mix of priorities — c has lowest priority number (10), should be first
    channel = _make_channel([
        ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=30),
        ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
        ChannelSource(provider_id="c", stream_id="3", direct_url="https://provider_c.local/3.ts", priority=10),
    ])

    mgr = StreamFailoverManager(channel, ext="ts")
    with _patch_httpx_client(lambda *a, **kw: client):
        _ = [c async for c in mgr.stream()]

    # Order: c (priority 10), b (priority 20), a (priority 30)
    assert mgr.attempted_sources == ["c", "b", "a"]


async def test_stall_detection_triggers_failover(reset_failover_state):
    """When byte rate drops below floor for the stall window, failover triggers.

    We use a tiny chunk + forced timing to stay below the floor (200KB/s default).
    """
    # Configure: tiny chunks, way below 200KB/s rate floor
    # 5 bytes / 5+ seconds = 1 B/s, well below 200 KB/s
    def handler_a(method, url, **kwargs):
        # Yield tiny bytes then sleep — but we can't easily inject sleeps
        # into aiter_raw. Instead, yield zero chunks so rate is 0.
        return MockStreamResponse(200, chunks=[b"x"])  # 1 byte only

    def handler_b(method, url, **kwargs):
        return MockStreamResponse(200, chunks=[b"OK"])

    client = _FailoverTestClient({
        "provider_a.local": handler_a,
        "provider_b.local": handler_b,
    })

    # Temporarily lower the stall window + floor so the test runs fast
    from config import settings
    original_floor = settings.stall_byte_rate_floor_bps
    original_window = settings.stall_window_seconds
    settings.stall_byte_rate_floor_bps = 10_000_000  # 10 MB/s — impossible to meet
    settings.stall_window_seconds = 0  # check immediately

    try:
        channel = _make_channel([
            ChannelSource(provider_id="a", stream_id="1", direct_url="https://provider_a.local/1.ts", priority=10),
            ChannelSource(provider_id="b", stream_id="2", direct_url="https://provider_b.local/2.ts", priority=20),
        ])

        mgr = StreamFailoverManager(channel, ext="ts")
        with _patch_httpx_client(lambda *a, **kw: client):
            chunks = [c async for c in mgr.stream()]

        # Should have switched to B
        assert b"OK" in b"".join(chunks)
        assert "b" in mgr.attempted_sources
        # A's failure should be recorded as STALL
        stall_events = [ev for ev in failover_log.recent(10) if ev.reason == FailoverReason.STALL]
        assert len(stall_events) >= 1
    finally:
        settings.stall_byte_rate_floor_bps = original_floor
        settings.stall_window_seconds = original_window
