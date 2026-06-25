"""Admin package — dashboard routes + auth + templates."""
from admin.auth import do_login, do_logout, is_authenticated, require_auth, verify_password
from admin.routes import router as admin_router

__all__ = [
    "admin_router",
    "do_login",
    "do_logout",
    "is_authenticated",
    "require_auth",
    "verify_password",
]
