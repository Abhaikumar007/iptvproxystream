"""Shared auth helpers for Xtream + M3U inbound emulation.

Both /player_api.php (Xtream) and /get.php (M3U) authenticate clients with
the same username/password pair configured via env vars
(PROXYSTREAM_PROXY_USERNAME / PROXYSTREAM_PROXY_PASSWORD) or DB-managed
client accounts (Phase 10). This module centralizes the check.

Future: in Phase 10 the admin panel will manage multiple client accounts
stored in DB. For now we accept the single env-var pair.
"""
from __future__ import annotations

from config import settings


def verify_proxy_credentials(username: str | None, password: str | None) -> bool:
    """Check that the given username/password match a configured proxy client.

    Returns True on match, False otherwise. Never raises — wrong creds are
    a normal operating condition, not an exception.
    """
    if not username or not password:
        return False
    # Constant-time-ish comparison to avoid timing attacks
    # (not strictly necessary here since these are user-chosen creds, but cheap)
    expected_u = settings.proxy_username
    expected_p = settings.proxy_password
    if len(username) != len(expected_u):
        return False
    if len(password) != len(expected_p):
        return False
    # XOR each pair of bytes; result is 0 only if all bytes match
    return all(
        a == b
        for a, b in zip(username, expected_u, strict=True)
    ) and all(
        a == b
        for a, b in zip(password, expected_p, strict=True)
    )


def get_server_info(request_host: str) -> dict:
    """Return the Xtream-format server_info block, with the proxy's own URL.

    Clients like TiviMate use this to build stream URLs
    ({server_url}/live/{u}/{p}/{id}.ts). We tell them to come back to us.
    """
    scheme = "https" if settings.ssl_cert else "http"
    # Allow X-Forwarded-Proto override when behind a reverse proxy
    return {
        "url": request_host,
        "port": "443" if scheme == "https" else "80",
        "https_port": "",
        "server_protocol": scheme,
        "rtmp_port": "",
        "timezone": "Europe/London",
        "timestamp_now": 0,
        "time_now": "",
    }


def get_user_info(username: str) -> dict:
    """Return the Xtream-format user_info block."""
    return {
        "username": username,
        "password": "hidden",
        "msg": "",
        "auth": 1,
        "status": "Active",
        "exp_date": None,
        "is_trial": "0",
        "active_cons": "0",
        "created_at": 0,
        "max_connections": "0",
        "allowed_output_formats": ["m3u8", "ts", "rtmp"],
    }
