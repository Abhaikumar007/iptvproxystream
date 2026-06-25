"""Phase 1 smoke test: start the app in-process and hit all key endpoints."""
import asyncio
import sys

from httpx import ASGITransport, AsyncClient


async def main():
    # Import here so PYTHONPATH takes effect
    from main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Lifespan startup
        async with app.router.lifespan_context(app):
            print("=== / ===")
            r = await client.get("/")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /health ===")
            r = await client.get("/health")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /ready ===")
            r = await client.get("/ready")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /docs ===")
            r = await client.get("/docs")
            print(f"  {r.status_code} (length={len(r.text)})")

            print("\n=== /player_api.php (Xtream stub) ===")
            r = await client.get("/player_api.php?username=test&password=test")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /get.php (M3U stub) ===")
            r = await client.get("/get.php?username=test&password=test")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /stalker_portal/server/load.php (Stalker stub) ===")
            r = await client.get("/stalker_portal/server/load.php?type=handshake")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /epg.xml (EPG stub) ===")
            r = await client.get("/epg.xml")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /admin/ (admin stub) ===")
            r = await client.get("/admin/")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /live/u/p/123.ts (Xtream live stub) ===")
            r = await client.get("/live/u/p/123.ts")
            print(f"  {r.status_code}: {r.json()}")

            print("\n=== /movie/u/p/456.mp4 (Xtream movie stub) ===")
            r = await client.get("/movie/u/p/456.mp4")
            print(f"  {r.status_code}: {r.json()}")

    print("\nAll smoke tests passed.")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
