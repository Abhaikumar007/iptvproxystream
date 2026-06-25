"""Phase 2 smoke test: load a sample providers.yaml, verify registry works,
test connection (mocked), and exercise the /admin/providers endpoint.
"""
import asyncio
import tempfile
from pathlib import Path

from httpx import ASGITransport, AsyncClient

SAMPLE_YAML = """
providers:
  - id: starshare
    name: "StarShare"
    enabled: true
    type: xtream
    priority: 10
    server: "https://starshare.example.com:8080"
    username: "demo_user"
    password: "demo_pass"

  - id: b1g
    name: "B1G.ooo"
    enabled: true
    type: xtream
    priority: 20
    server: "https://b1g.ooo:8080"
    username: "demo_user2"
    password: "demo_pass2"

  - id: disabled_one
    name: "Disabled Example"
    enabled: false
    type: xtream
    priority: 5
    server: "https://disabled.example.com"
    username: "x"
    password: "x"

epg_sources:
  - "https://example.com/epg.xml"
"""


async def main():
    from main import app
    from providers.registry import provider_registry

    # Write sample YAML to a temp path and point registry at it
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write(SAMPLE_YAML)
        temp_path = Path(f.name)

    # Override the registry's config path BEFORE the lifespan loads it
    # We do this by calling load() ourselves first, which sets _last_path.
    # The lifespan will then load again from the default path — but our
    # smoke test only checks that providers are loaded, so we'll just
    # re-load manually after lifespan to make sure our temp YAML is in effect.

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        async with app.router.lifespan_context(app):
            # Override with our temp YAML
            await provider_registry.load(path=temp_path)
            print(f"=== Registry loaded: {len(provider_registry)} providers ===")
            for p in provider_registry.active():
                print(
                    f"  - {p.provider_id} ({p.provider_type}) "
                    f"priority={p.priority} name={p.display_name!r}"
                )

            print("\n=== GET /ready ===")
            r = await client.get("/ready")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== GET /admin/providers ===")
            r = await client.get("/admin/providers")
            data = r.json()
            print(f"  {r.status_code}: count={data['count']}")
            for p in data["providers"]:
                print(f"    - {p}")

            # Verify the registry returned providers in priority order
            ids = [p["id"] for p in data["providers"]]
            assert ids == ["starshare", "b1g"], f"expected priority order, got {ids}"
            print("\n  ✓ Providers sorted by priority (starshare before b1g)")

            # Try test_connection on each (will fail since they're fake URLs,
            # but should return ProviderStatus with online=False gracefully)
            print("\n=== test_connection() on each provider ===")
            for p in provider_registry.active():
                status = await p.test_connection()
                print(f"  {p.provider_id}: online={status.online} error={status.last_error!r}")

    print("\nPhase 2 smoke test passed.")
    return temp_path


if __name__ == "__main__":
    _temp = asyncio.run(main())
    Path(_temp).unlink()
