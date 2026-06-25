"""ProxyStream configuration.

All runtime settings are loaded from environment variables (or `.env`) via
pydantic-settings. Static provider definitions live in `config/providers.yaml`
and are loaded separately by `providers.registry`.

Naming convention: every env var is prefixed `PROXYSTREAM_`, e.g.
`PROXYSTREAM_LISTEN_PORT=8080`.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# --- Project paths ---------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent
CONFIG_DIR = PROJECT_ROOT / "config"
DATA_DIR = Path("/data") if Path("/data").is_dir() else PROJECT_ROOT / "data"


class Settings(BaseSettings):
    """All ProxyStream runtime settings.

    Defaults match the spec; every field can be overridden via env var.
    """

    model_config = SettingsConfigDict(
        env_prefix="PROXYSTREAM_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- Server -----------------------------------------------------------
    listen_host: str = "0.0.0.0"
    listen_port: int = 8080
    workers: int = 1
    reload: bool = False
    log_level: Literal["debug", "info", "warning", "error", "critical"] = "info"
    # When true, behind a reverse proxy that sets X-Forwarded-For etc.
    behind_proxy: bool = False
    # TLS (optional; usually terminated by reverse proxy)
    ssl_cert: str | None = None
    ssl_key: str | None = None

    # --- Database ---------------------------------------------------------
    # SQLite file path. Ignored if database_url is set.
    sqlite_path: Path = DATA_DIR / "proxystream.db"
    # Optional override; if set, takes priority over sqlite_path.
    database_url: str | None = None

    # --- Redis (optional) -------------------------------------------------
    redis_url: str | None = "redis://redis:6379/0"
    redis_enabled: bool = True
    # If redis is unreachable on boot, fall back to in-memory cache instead of crashing.
    redis_fallback_to_memory: bool = True

    # --- Admin auth -------------------------------------------------------
    admin_username: str = "admin"
    admin_password_hash: str | None = None  # bcrypt hash; if None, derived from admin_password_plain
    admin_password_plain: str | None = None  # only for first-run / dev convenience
    session_secret: str = "CHANGE_ME_IN_PRODUCTION_please_use_a_long_random_string"  # noqa: S105
    session_max_age_seconds: int = 60 * 60 * 12  # 12h

    # --- Proxy access credentials (presented to clients) ------------------
    # These are the username/password clients like TiviMate use to hit
    # /player_api.php, /live/.../.../, /get.php etc.
    proxy_username: str = "stream"
    proxy_password: str = "stream"  # noqa: S105

    # --- Failover thresholds (spec section: Intelligent Stream Failover) --
    # A. Stall / buffering detection (global default)
    stall_byte_rate_floor_bps: int = 200 * 1024  # 200 KB/s default
    stall_window_seconds: int = 5                # if below floor for this long -> stalled
    # A1. Content-aware stall thresholds
    stall_window_seconds_live: int = 8           # live TV: 8s window (buffering tolerance)
    stall_window_seconds_vod: int = 15           # VOD: 15s window (more patient for movies)
    stall_byte_rate_floor_bps_live: int = 51200  # 50 KB/s minimum for live (IPTV fluctuates)
    stall_byte_rate_floor_bps_vod: int = 30720   # 30 KB/s minimum for VOD (slow but watchable)
    # B. HTTP upstream timeout
    upstream_connect_timeout_seconds: float = 8.0
    upstream_read_timeout_seconds: float = 30.0
    # D. Token / session expiry re-handshake attempts before giving up
    token_retry_attempts: int = 2
    # D. Smart cooldown with exponential backoff
    failover_cooldown_base_seconds: int = 30    # base for exponential backoff
    failover_cooldown_max_seconds: int = 300    # max cooldown (cap)
    # E. Provider rate-limit cooldown (legacy, kept for backward compat)
    rate_limit_cooldown_seconds: int = 60
    # Failover cooldown: re-test failed stream after this long (legacy)
    failover_cooldown_seconds: int = 5 * 60
    # Soft cooldown for offline slates / clean-close-after-partial-data (shorter)
    failover_soft_cooldown_seconds: int = 60

    # --- Parallel source probing ---
    probe_parallel_count: int = 4               # how many sources to probe in parallel
    probe_timeout_seconds: float = 5.0          # max wait per probe connection
    probe_buffer_bytes: int = 524288            # 512 KB buffer per probe
    # Threshold: if a live stream closes cleanly after delivering fewer than this
    # many bytes, treat it as a soft failure (offline slate / no live feed).
    failover_soft_close_bytes_threshold: int = 10 * 1024 * 1024  # 10 MB
    # Whether to penalize a live stream that closes cleanly (not an error).
    # When True, a clean close is treated as SOURCE_ENDED (soft penalty).
    # When False, clean close is treated as success (useful for tests / proxies
    # that naturally end streams).
    failover_penalize_clean_live_close: bool = True

    # --- Health scoring (spec section: Stream Health Scoring System) ------
    health_base_score: int = 100
    health_deduction_failover: int = 30
    health_deduction_soft_fail: int = 15    # offline slates / clean close after partial data
    health_deduction_http_error: int = 20
    health_deduction_stall: int = 15
    health_deduction_high_latency: int = 10
    health_high_latency_threshold_seconds: float = 3.0
    health_recovery_per_clean_window: int = 5
    health_clean_window_seconds: int = 5 * 60
    health_full_reset_after_seconds: int = 60 * 60
    health_error_lookback_seconds: int = 15 * 60

    # --- Fuzzy matching (spec section: Channel & VOD Matching) ------------
    fuzzy_threshold: float = 85.0  # rapidfuzz score 0-100
    fuzzy_normalize_strip_suffixes: tuple[str, ...] = (
        "HD", "FHD", "UHD", "4K", "HQ", "SD", "+1", "+2", "HD.",
        "HEVC", "H265", "H.265",
    )

    # --- EPG --------------------------------------------------------------
    epg_refresh_interval_seconds: int = 12 * 60 * 60  # 12h
    epg_cache_path: Path = DATA_DIR / "epg.xml"
    epg_source_urls: list[str] = Field(default_factory=list)

    # --- Cache TTLs -------------------------------------------------------
    cache_ttl_channels_seconds: int = 10 * 60
    cache_ttl_vod_seconds: int = 30 * 60
    cache_ttl_epg_seconds: int = 12 * 60 * 60
    cache_ttl_provider_handshake_seconds: int = 60 * 60

    # --- Provider config --------------------------------------------------
    providers_config_path: Path = CONFIG_DIR / "providers.yaml"
    # Refresh provider catalogs (channel/VOD listings) on this interval.
    catalog_refresh_interval_seconds: int = 60 * 60  # 1h

    # --- Streaming proxy --------------------------------------------------
    # Chunk size for streaming bytes from upstream to client.
    stream_chunk_size_bytes: int = 1024 * 1024  # 1 MB
    # Maximum concurrent active streams before rejecting new ones (0 = unlimited).
    max_concurrent_streams: int = 0
    # Buffer size for the streaming pipe.
    stream_buffer_size_bytes: int = 4 * 1024 * 1024  # 4 MB

    # --- Misc -------------------------------------------------------------
    # Whether to inject HLS EXT-X-DISCONTINUITY tag on failover switch.
    inject_hls_discontinuity: bool = True
    # Whether to expose a WebSocket / SSE endpoint for web player failover notifications.
    web_player_notifications: bool = True
    # User-Agent presented to upstream providers.
    upstream_user_agent: str = "ProxyStream/0.1 (+https://github.com/proxystream)"

    @field_validator("fuzzy_threshold")
    @classmethod
    def _validate_fuzzy(cls, v: float) -> float:
        if not 0 <= v <= 100:
            raise ValueError("fuzzy_threshold must be between 0 and 100")
        return v

    @property
    def effective_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        # Try to ensure parent dir exists; if not writable (e.g. /data on host),
        # fall back to project-local data dir.
        try:
            self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        except (PermissionError, OSError):
            # Fall back to project-local data dir
            fallback = PROJECT_ROOT / "data" / "proxystream.db"
            fallback.parent.mkdir(parents=True, exist_ok=True)
            return f"sqlite+aiosqlite:///{fallback}"
        return f"sqlite+aiosqlite:///{self.sqlite_path}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Cached settings singleton."""
    return Settings()


# Convenience module-level accessor
settings = get_settings()
