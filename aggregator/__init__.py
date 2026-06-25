"""Aggregator package — catalog + merger + epg + health + failover."""
from aggregator.catalog import CatalogManager, CatalogSnapshot, catalog_manager
from aggregator.epg import EpgManager, EpgSnapshot, epg_manager
from aggregator.failover import (
    FailoverEvent,
    FailoverLog,
    FailoverReason,
    StreamFailoverManager,
    failover_log,
    source_cooldown,
    stream_with_failover,
)
from aggregator.health import HealthManager, SourceHealth, health_manager

__all__ = [
    "CatalogManager",
    "CatalogSnapshot",
    "EpgManager",
    "EpgSnapshot",
    "FailoverEvent",
    "FailoverLog",
    "FailoverReason",
    "HealthManager",
    "SourceHealth",
    "StreamFailoverManager",
    "catalog_manager",
    "epg_manager",
    "failover_log",
    "health_manager",
    "source_cooldown",
    "stream_with_failover",
]
