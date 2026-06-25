"""Admin authentication — bcrypt password hashing + session-based login.

All /admin/* HTML routes (except /admin/login) require a valid session.
The JSON API endpoints under /admin/ (providers, failover-log, health, etc.)
also require auth — they're used by the dashboard's HTMX calls.

Password sources (in priority order):
  1. settings.admin_password_hash (bcrypt hash, preferred)
  2. settings.admin_password_plain (auto-hashed on first boot, stored in memory)

On first boot with admin_password_plain set, we hash it once and cache the hash
so subsequent logins don't re-hash the plaintext on every request.
"""
from __future__ import annotations

import bcrypt
import structlog
from fastapi import HTTPException, Request, status

from config import settings

log = structlog.get_logger("proxystream.admin.auth")

# Cache the bcrypt hash so we don't re-hash the plaintext on every login attempt
_cached_hash: bytes | None = None


def get_password_hash() -> bytes:
    """Return the bcrypt hash of the admin password.

    If admin_password_hash is set, use it directly.
    Otherwise, hash admin_password_plain once and cache the result.
    """
    global _cached_hash
    if _cached_hash is not None:
        return _cached_hash

    if settings.admin_password_hash:
        _cached_hash = settings.admin_password_hash.encode("utf-8")
    elif settings.admin_password_plain:
        log.warning("admin.using_plain_password",
                     hint="set PROXYSTREAM_ADMIN_PASSWORD_HASH for production")
        _cached_hash = bcrypt.hashpw(
            settings.admin_password_plain.encode("utf-8"),
            bcrypt.gensalt(rounds=12),
        )
    else:
        # No password configured — deny all logins
        log.error("admin.no_password_configured")
        _cached_hash = b""

    return _cached_hash


def verify_password(password: str) -> bool:
    """Check a plaintext password against the stored bcrypt hash."""
    pw_hash = get_password_hash()
    if not pw_hash:
        return False
    try:
        return bcrypt.checkpw(password.encode("utf-8"), pw_hash)
    except Exception as e:
        log.error("admin.password_check_failed", error=str(e))
        return False


def is_authenticated(request: Request) -> bool:
    """Check if the current request has a valid admin session."""
    return request.session.get("admin_authed") is True


def require_auth(request: Request) -> None:
    """Dependency that requires admin auth.

    For HTML routes: redirects to /admin/login if not authed.
    For JSON API routes: returns 401 if not authed.
    """
    if not is_authenticated(request):
        # Check if this is an HTMX request (returns HTML fragments)
        # or a direct browser navigation (should redirect)
        accept = request.headers.get("accept", "")
        hx_request = request.headers.get("hx-request", "") == "true"

        if hx_request or "application/json" in accept:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Not authenticated",
            )
        # Browser navigation — redirect to login
        raise HTTPException(
            status_code=status.HTTP_303_SEE_OTHER,
            headers={"Location": "/admin/login"},
        )


async def do_login(request: Request, username: str, password: str) -> bool:
    """Attempt to log in. Returns True on success, False on failure."""
    if username != settings.admin_username:
        log.info("admin.login_failed",
                  username=username, reason="wrong_username")
        return False

    if not verify_password(password):
        log.info("admin.login_failed",
                  username=username, reason="wrong_password")
        return False

    request.session["admin_authed"] = True
    request.session["admin_username"] = username
    log.info("admin.login_ok", username=username)
    return True


def do_logout(request: Request) -> None:
    """Clear the admin session."""
    username = request.session.get("admin_username", "")
    request.session.clear()
    log.info("admin.logout", username=username)
