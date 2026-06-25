"""Abstract Provider base class.

Every backend (Xtream, M3U, Stalker) implements this interface. The
aggregator/merger calls these methods without knowing which protocol is
upstream — the abstraction is what makes adding new providers a config-only
change.
"""
from __future__ import annotations

from abc import ABC, abstractmethod

from providers.models import (
    EpgProgramme,
    LiveCategory,
    LiveStream,
    ProviderStatus,
    ProviderType,
    Series,
    SeriesCategory,
    SeriesInfo,
    VodCategory,
    VodInfo,
    VodStream,
)


class Provider(ABC):
    """Abstract IPTV provider.

    Subclasses are responsible for:
      - Translating their native API/protocol into the canonical models
        defined in providers/models.py
      - Caching catalog responses where appropriate (TTLCache)
      - Logging via structlog with provider_id bound to contextvars
      - Raising ProviderError on auth/connection/parse failures so the
        aggregator's failover layer can react uniformly
    """

    def __init__(self, provider_id: str, display_name: str, priority: int = 100, weight: int = 1):
        self._id = provider_id
        self._name = display_name
        self._priority = priority
        self._weight = weight

    # --- Identity ---------------------------------------------------------
    @property
    def provider_id(self) -> str:
        return self._id

    @property
    def display_name(self) -> str:
        return self._name

    @property
    def priority(self) -> int:
        return self._priority

    @property
    def weight(self) -> int:
        return self._weight

    @property
    @abstractmethod
    def provider_type(self) -> ProviderType:
        """Return the protocol type: 'xtream' | 'm3u' | 'stalker'."""
        ...

    # --- Lifecycle --------------------------------------------------------
    @abstractmethod
    async def authenticate(self) -> None:
        """Initial auth/handshake. Called once on startup and on token expiry."""
        ...

    @abstractmethod
    async def test_connection(self) -> ProviderStatus:
        """Quick health check (used by admin panel 'Test connection' button)."""
        ...

    @abstractmethod
    async def close(self) -> None:
        """Release HTTP clients, sessions, etc. Called on shutdown."""
        ...

    # --- Live TV ----------------------------------------------------------
    @abstractmethod
    async def list_live_categories(self) -> list[LiveCategory]:
        ...

    @abstractmethod
    async def list_live_streams(self, category_id: str | None = None) -> list[LiveStream]:
        """If category_id is None, return streams from all categories."""
        ...

    # --- VOD (movies) -----------------------------------------------------
    @abstractmethod
    async def list_vod_categories(self) -> list[VodCategory]:
        ...

    @abstractmethod
    async def list_vod_streams(self, category_id: str | None = None) -> list[VodStream]:
        ...

    @abstractmethod
    async def get_vod_info(self, vod_id: str) -> VodInfo | None:
        """Return extended info for a single VOD item, or None if not found."""
        ...

    # --- Series -----------------------------------------------------------
    @abstractmethod
    async def list_series_categories(self) -> list[SeriesCategory]:
        ...

    @abstractmethod
    async def list_series(self, category_id: str | None = None) -> list[Series]:
        ...

    @abstractmethod
    async def get_series_info(self, series_id: str) -> SeriesInfo | None:
        """Return series info with seasons and episodes, or None if not found."""
        ...

    # --- Stream URL resolution -------------------------------------------
    @abstractmethod
    async def resolve_live_stream_url(self, stream_id: str, ext: str = "ts") -> str:
        """Return the full playable URL for a live stream."""
        ...

    @abstractmethod
    async def resolve_vod_stream_url(self, vod_id: str, ext: str | None = None) -> str:
        """Return the full playable URL for a VOD movie."""
        ...

    @abstractmethod
    async def resolve_series_episode_url(self, episode_id: str, ext: str | None = None) -> str:
        """Return the full playable URL for a series episode."""
        ...

    # --- EPG (optional) --------------------------------------------------
    async def get_epg(self, channel_id: str | None = None) -> list[EpgProgramme]:
        """Return EPG data from this provider. Default: not supported.

        Stalker portals expose EPG via /stalker_portal/server/load.php?type=itv
        and similar. Xtream providers typically rely on XMLTV EPG URLs instead.
        """
        return []

    # --- Magic methods ----------------------------------------------------
    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__name__} "
            f"id={self._id!r} type={self.provider_type} "
            f"priority={self._priority}>"
        )


# =============================================================================
# Exceptions
# =============================================================================
class ProviderError(Exception):
    """Base exception for all provider failures."""

    def __init__(self, provider_id: str, message: str, *, permanent: bool = False):
        super().__init__(f"[{provider_id}] {message}")
        self.provider_id = provider_id
        self.message = message
        # permanent=True means the failure won't be fixed by retrying
        # (e.g. invalid credentials, unknown stream ID). Failover layer
        # uses this to decide whether to skip the provider entirely.
        self.permanent = permanent


class ProviderAuthError(ProviderError):
    """Authentication failed (bad credentials, expired token, banned)."""


class ProviderConnectionError(ProviderError):
    """Network-level failure (timeout, DNS, refused connection)."""


class ProviderRateLimitError(ProviderError):
    """Provider returned a rate-limit / connection-limit-exceeded response."""


class ProviderParseError(ProviderError):
    """Upstream returned malformed or unexpected data."""
