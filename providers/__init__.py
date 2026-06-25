"""Provider package — re-exports the public API."""
from providers.base import (
    Provider,
    ProviderAuthError,
    ProviderConnectionError,
    ProviderError,
    ProviderParseError,
    ProviderRateLimitError,
)
from providers.config import (
    M3UProviderConfig,
    ProviderConfig,
    ProviderConfigBase,
    ProviderYAMLFile,
    StalkerProviderConfig,
    XtreamProviderConfig,
)
from providers.m3u import M3UProvider
from providers.models import (
    EpgProgramme,
    Episode,
    LiveCategory,
    LiveStream,
    ProviderStatus,
    Season,
    Series,
    SeriesCategory,
    SeriesInfo,
    VodCategory,
    VodInfo,
    VodStream,
)
from providers.registry import ProviderRegistry, provider_registry
from providers.stalker import StalkerProvider
from providers.xtream import XtreamProvider

__all__ = [
    "EpgProgramme",
    "Episode",
    "LiveCategory",
    "LiveStream",
    "M3UProvider",
    "M3UProviderConfig",
    "Provider",
    "ProviderAuthError",
    "ProviderConfig",
    "ProviderConfigBase",
    "ProviderConnectionError",
    "ProviderError",
    "ProviderParseError",
    "ProviderRateLimitError",
    "ProviderRegistry",
    "ProviderStatus",
    "ProviderYAMLFile",
    "Season",
    "Series",
    "SeriesCategory",
    "SeriesInfo",
    "StalkerProvider",
    "StalkerProviderConfig",
    "VodCategory",
    "VodInfo",
    "VodStream",
    "XtreamProvider",
    "XtreamProviderConfig",
    "provider_registry",
]
