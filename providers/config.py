"""Provider configuration models.

Each entry in `config/providers.yaml` is validated into one of these
ProviderConfig subclasses. The `type` field discriminates between them.

All three subclasses share common fields (id, name, enabled, priority,
weight) and add type-specific connection params.
"""
from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field, field_validator


# =============================================================================
# Common base
# =============================================================================
class ProviderConfigBase(BaseModel):
    """Fields common to every provider type."""
    id: str = Field(..., description="Short stable identifier used in logs, health, dashboards.")
    name: str = Field(..., description="Human-friendly display name.")
    enabled: bool = True
    type: str                       # discriminator; set by subclass
    priority: int = 100             # lower = tried first during failover
    weight: int = 1                 # tiebreaker among equal priority

    @field_validator("id")
    @classmethod
    def _validate_id(cls, v: str) -> str:
        if not v or not v.replace("_", "").replace("-", "").isalnum():
            raise ValueError("provider id must be alphanumeric (with _ or - allowed)")
        return v.lower()


# =============================================================================
# Xtream
# =============================================================================
class XtreamProviderConfig(ProviderConfigBase):
    type: Literal["xtream"] = "xtream"
    server: str                     # e.g. "https://starshare.example.com:8080"
    username: str
    password: str
    # Category filtering (optional)
    only_categories: list[str] = Field(default_factory=list)
    exclude_categories: list[str] = Field(default_factory=list)

    @field_validator("server")
    @classmethod
    def _strip_trailing_slash(cls, v: str) -> str:
        return v.rstrip("/")


# =============================================================================
# M3U URL
# =============================================================================
class M3UProviderConfig(ProviderConfigBase):
    type: Literal["m3u"] = "m3u"
    url: str
    # Optional token-refresh mechanism for short-lived M3U URLs
    token_refresh_url: str | None = None
    token_refresh_interval_seconds: int = 3600
    # Optional HTTP headers (User-Agent, Referer)
    headers: dict[str, str] = Field(default_factory=dict)


# =============================================================================
# Stalker Portal
# =============================================================================
class StalkerProviderConfig(ProviderConfigBase):
    type: Literal["stalker"] = "stalker"
    portal_url: str                 # e.g. "http://portal.example.com/stalker_portal"
    mac: str                        # "00:1A:79:00:00:00"
    timezone: str = "Europe/London"
    serial_number: str | None = None
    handshake_interval_seconds: int = 1800

    @field_validator("portal_url")
    @classmethod
    def _strip_trailing_slash(cls, v: str) -> str:
        return v.rstrip("/")

    @field_validator("mac")
    @classmethod
    def _validate_mac(cls, v: str) -> str:
        parts = v.split(":")
        if len(parts) != 6:
            raise ValueError(f"invalid MAC address: {v}")
        for p in parts:
            if len(p) != 2:
                raise ValueError(f"invalid MAC address: {v}")
            try:
                int(p, 16)
            except ValueError as e:
                raise ValueError(f"invalid MAC address: {v}") from e
        return v.upper()


# =============================================================================
# Discriminated union
# =============================================================================
ProviderConfig = Annotated[
    XtreamProviderConfig | M3UProviderConfig | StalkerProviderConfig,
    Field(discriminator="type"),
]


# =============================================================================
# Top-level YAML schema (providers + epg_sources + clients)
# =============================================================================
class ProviderYAMLFile(BaseModel):
    """Schema for the entire config/providers.yaml file."""
    # nullable + default — yaml.safe_load returns None for missing keys,
    # and providers: with no list items also yields None.
    providers: list[ProviderConfig] | None = None
    epg_sources: list[str] | None = None
    clients: list[dict] | None = None

    def get_providers(self) -> list[ProviderConfig]:
        return self.providers or []

    def get_epg_sources(self) -> list[str]:
        return self.epg_sources or []

    def get_clients(self) -> list[dict]:
        return self.clients or []
