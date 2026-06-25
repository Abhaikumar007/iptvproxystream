"""Phase 6 smoke test: health scoring end-to-end.

Verifies that:
  1. Initial health scores are all 100
  2. A failover event deducts from the failed source's score
  3. /admin/health endpoint exposes the scores
  4. best_source() now picks the healthy source over the higher-priority damaged one
  5. A successful stream from the healthy source records a success
  6. Manually triggering recovery adds +5 to clean sources
  7. After enough recovery passes, the damaged source returns to 100
"""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient

sys.path.insert(0, "/home/z/my-project/proxystream/tests")
from test_xtream_api import FakeProvider

from aggregator.failover import failover_log, source_cooldown
from aggregator.health import health_manager
from providers.models import LiveStream


class ProviderAFails(FakeProvider):
    """Provider A: priority 10 (preferred), but returns 403."""
    def __init__(self):
        super().__init__(provider_id="provider_a", display_name="Provider A")
        for s in self.live_streams:
            s.provider_id = "provider_a"
            s.direct_url = "https://provider_a.local/live/1001.ts"
        for v in self.vod_streams:
            v.provider_id = "provider_a"
        for s in self.series:
            s.provider_id = "provider_a"


class ProviderBWorks(FakeProvider):
    """Provider B: priority 20 (backup), streams OK."""
    def __init__(self):
        super().__init__(provider_id="provider_b", display_name="Provider B")
        self.live_streams = [
            LiveStream(
                stream_id="B1001", name="BeIN 1",
                category_id="2",
                epg_channel_id="beinsports1",
                direct_url="https://provider_b.local/live/B1001.ts",
                provider_id="provider_b",
            ),
        ]
        self.vod_streams = []
        self.series = []


async def main():
    from config import settings
    settings.proxy_username = "testuser"
    settings.proxy_password = "testpass"
    settings.admin_username = "admin"
    settings.admin_password_plain = "adminpass"
    import admin.auth
    admin.auth._cached_hash = None

    # Reset all state
    failover_log.clear()
    source_cooldown.clear()
    health_manager.clear()

    import providers.registry as pr_module
    from providers.registry import ProviderRegistry
    original_registry = pr_module.provider_registry
    new_registry = ProviderRegistry()
    new_registry._providers["provider_a"] = ProviderAFails()
    new_registry._providers["provider_b"] = ProviderBWorks()
    new_registry._providers["provider_a"]._priority = 10
    new_registry._providers["provider_b"]._priority = 20
    pr_module.provider_registry = new_registry

    import aggregator.catalog as cat_module
    from aggregator.catalog import CatalogManager
    original_catalog = cat_module.catalog_manager
    new_catalog = CatalogManager()
    cat_module.catalog_manager = new_catalog
    await new_catalog.refresh_now()

    snap = new_catalog.snapshot
    bein = next(c for c in snap.unified_channels if "bein" in c.name.lower())
    assert len(bein.sources) == 2
    print("=== Catalog: beIN has 2 sources ===")
    print(f"  A: priority 10, score {health_manager.get_score('provider_a', '1001')}")
    print(f"  B: priority 20, score {health_manager.get_score('provider_b', 'B1001')}")

    # Patch httpx in failover module
    import aggregator.failover as failover_module
    original_async_client = failover_module.httpx.AsyncClient

    class FakeStreamResp:
        def __init__(self, status, chunks, reason="OK"):
            self.status_code = status
            self.reason_phrase = reason
            self._chunks = chunks
        async def aiter_raw(self, chunk_size=1024):
            for c in self._chunks:
                yield c
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def aclose(self): pass
        def stream(self, method, url, **kwargs):
            if "provider_a." in url:
                return FakeStreamResp(403, [], "Forbidden")
            return FakeStreamResp(200, [b"B_CHUNK_1_", b"B_CHUNK_2_"], "OK")

    failover_module.httpx.AsyncClient = FakeAsyncClient

    import importlib

    import main as main_module
    importlib.reload(main_module)
    app = main_module.app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Log in to admin panel (Phase 10 requires auth for /admin/* endpoints)
        await client.post("/admin/login",
                         data={"username": "admin", "password": "adminpass"},
                         follow_redirects=False)
        print("\n=== Test 1: Initial /admin/health ===")
        r = await client.get("/admin/health")
        data = r.json()
        print(f"  HTTP {r.status_code}  total_sources={data['total_sources']}")
        print(f"  healthy={data['healthy_sources']}  degraded={data['degraded_sources']}  unhealthy={data['unhealthy_sources']}")
        assert data["total_sources"] == 0  # nothing streamed yet

        print("\n=== Test 2: Stream beIN — A fails (403), B succeeds ===")
        r = await client.get(f"/live/testuser/testpass/{bein.unified_id}.ts",
                             follow_redirects=False)
        print(f"  HTTP {r.status_code}  body={r.content!r}")
        assert r.content == b"B_CHUNK_1_B_CHUNK_2_"

        print("\n=== Test 3: Health scores after failover ===")
        a_score = health_manager.get_score("provider_a", "1001")
        b_score = health_manager.get_score("provider_b", "B1001")
        print(f"  provider_a/1001: score={a_score} (expected 50 = 100 - 30 - 20)")
        print(f"  provider_b/B1001: score={b_score} (expected 100, success recorded)")
        assert a_score == 50, f"expected 50, got {a_score}"
        assert b_score == 100, f"expected 100, got {b_score}"

        print("\n=== Test 4: /admin/health shows the damage ===")
        r = await client.get("/admin/health")
        data = r.json()
        print(f"  HTTP {r.status_code}")
        print(f"  total_sources={data['total_sources']}")
        print(f"  healthy={data['healthy_sources']}  degraded={data['degraded_sources']}  unhealthy={data['unhealthy_sources']}")
        assert data["total_sources"] == 2
        assert data["healthy_sources"] == 1  # provider_b
        assert data["degraded_sources"] == 1  # provider_a (score 50)
        for src in data["sources"]:
            print(f"    - {src['provider_id']}/{src['stream_id']}: score={src['score']} "
                  f"events={src['total_events']} clean_since={src['clean_since']}")

        print("\n=== Test 5: Per-source health endpoint ===")
        r = await client.get("/admin/health/provider_a/1001")
        data = r.json()
        print(f"  HTTP {r.status_code}")
        print(f"  score={data['score']}  total_events={data['total_events']}  total_failovers={data['total_failovers']}")
        print("  recent_events:")
        for ev in data["recent_events"]:
            print(f"    - {ev['timestamp']}  reason={ev['reason']}  impact={ev['impact']}  detail={ev['detail']!r}")
        assert data["score"] == 50
        assert data["total_failovers"] == 1
        assert data["recent_events"][0]["reason"] == "http_403"
        assert data["recent_events"][0]["impact"] == -50

        print("\n=== Test 6: Second stream — should pick B (health > priority) ===")
        # Clear cooldown so A is eligible again, but A's health is still 50
        r = await client.post("/admin/cooldowns/clear")
        print(f"  Cleared cooldowns: {r.json()}")
        # Reset mock to capture which URL gets called
        urls_called = []
        original_stream = FakeAsyncClient.stream
        def tracking_stream(self, method, url, **kwargs):
            urls_called.append(url)
            return original_stream(self, method, url, **kwargs)
        FakeAsyncClient.stream = tracking_stream

        r = await client.get(f"/live/testuser/testpass/{bein.unified_id}.ts",
                             follow_redirects=False)
        print(f"  HTTP {r.status_code}  body={r.content!r}")
        print(f"  URLs called: {urls_called}")
        # Even though A has priority 10 (lower=better), its health score (50) is
        # worse than B's (100). The failover manager should pick B first.
        assert all("provider_b" in u for u in urls_called), (
            f"expected only B to be called due to health scoring, got {urls_called}"
        )
        print("  ✓ Provider B picked first (health > priority)")
        FakeAsyncClient.stream = original_stream

        print("\n=== Test 7: Manual recovery pass — B gets +0 (already at 100), A stays damaged (not clean) ===")
        r = await client.post("/admin/health/recover")
        data = r.json()
        print(f"  HTTP {r.status_code}  sources_changed={data['sources_changed']}")
        assert data["sources_changed"] == 0  # B is at 100, A is dirty (no clean streak)

        print("\n=== Test 8: Mark A as clean (simulate success), then recover ===")
        # We need to record a success for A. Easiest way: temporarily make the mock
        # return 200 for A, stream once, then it gets a success recorded.
        def a_succeeds(self, method, url, **kwargs):
            if "provider_a." in url:
                return FakeStreamResp(200, [b"A_RECOVERED"], "OK")
            return FakeStreamResp(200, [b"B_FALLBACK"], "OK")
        FakeAsyncClient.stream = a_succeeds

        # Clear cooldown so A is eligible
        await client.post("/admin/cooldowns/clear")

        # Stream — A should now be picked (health 50 < B's 100, but B is in cooldown
        # from the previous test? No — we cleared cooldowns. So B should still be picked
        # because B's health (100) > A's health (50).
        # Actually we need A to succeed to record_success. Let's force-pick A by
        # blocking B in cooldown temporarily.
        from aggregator.failover import source_cooldown as sc
        sc.block("provider_b", "B1001", __import__("aggregator.failover", fromlist=["FailoverReason"]).FailoverReason.HTTP_5XX,
                 cooldown_seconds=60, detail="temp block for test")

        r = await client.get(f"/live/testuser/testpass/{bein.unified_id}.ts",
                             follow_redirects=False)
        print(f"  Stream result: HTTP {r.status_code}  body={r.content!r}")
        assert r.content == b"A_RECOVERED"

        a_score_after = health_manager.get_score("provider_a", "1001")
        print(f"  A score after success: {a_score_after} (still 50 — success doesn't add, only recovery does)")

        # Clear B's cooldown
        await client.post("/admin/cooldowns/clear")

        # Now manually rewind A's clean_since and trigger recovery
        import time as _time
        a_source = health_manager.get_source("provider_a", "1001")
        a_source.clean_since = _time.monotonic() - 360  # 6 min ago
        r = await client.post("/admin/health/recover")
        data = r.json()
        print(f"  Recovery pass: sources_changed={data['sources_changed']}")
        a_score_recovered = health_manager.get_score("provider_a", "1001")
        print(f"  A score after recovery: {a_score_recovered} (expected 55 = 50 + 5)")
        assert a_score_recovered == 55, f"expected 55, got {a_score_recovered}"

        print("\n=== Test 9: Full reset after 1 hour of clean operation ===")
        # Rewind A's last_deduction_at to 2 hours ago
        a_source.last_deduction_at = _time.monotonic() - 7200
        a_source.clean_since = _time.monotonic() - 7200
        r = await client.post("/admin/health/recover")
        data = r.json()
        print(f"  Recovery pass: sources_changed={data['sources_changed']}")
        a_score_reset = health_manager.get_score("provider_a", "1001")
        print(f"  A score after full reset: {a_score_reset} (expected 100)")
        assert a_score_reset == 100, f"expected 100, got {a_score_reset}"

        print("\n=== Test 10: Clear all health data ===")
        r = await client.post("/admin/health/clear")
        print(f"  POST /admin/health/clear → {r.status_code}: {r.json()}")
        r = await client.get("/admin/health")
        data = r.json()
        print(f"  After clear: total_sources={data['total_sources']}")
        assert data["total_sources"] == 0

    # Restore
    failover_module.httpx.AsyncClient = original_async_client
    pr_module.provider_registry = original_registry
    cat_module.catalog_manager = original_catalog
    failover_log.clear()
    source_cooldown.clear()
    health_manager.clear()
    importlib.reload(main_module)

    print("\n✅ All Phase 6 smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
