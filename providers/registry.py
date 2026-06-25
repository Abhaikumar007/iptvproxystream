"""Provider registry — loads providers.yaml, instantiates providers, exposes singleton.

Usage:
    from providers.registry import provider_registry
    await provider_registry.load()           # call on app startup
    for p in provider_registry.active():     # iterate enabled providers
        ...
    p = provider_registry.get("starshare")   # by id
    await provider_registry.reload()         # admin "Reload providers" button
    await provider_registry.close()          # call on shutdown
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path

import aiofiles
import structlog
import yaml

from config import settings
from providers.base import Provider, ProviderError
from providers.config import (
    M3UProviderConfig,
    StalkerProviderConfig,
    XtreamProviderConfig,
)

# Backend imports — all three provider types now supported (Phase 7)
from providers.m3u import M3UProvider
from providers.stalker import StalkerProvider
from providers.xtream import XtreamProvider

log = structlog.get_logger("proxystream.provider.registry")


class ProviderRegistry:
    """Singleton-ish registry of all active provider instances."""

    def __init__(self) -> None:
        self._providers: dict[str, Provider] = {}
        self._disabled_providers: set[str] = set()  # auto-disabled provider IDs
        self._manual_disabled: set[str] = set()     # manually disabled provider IDs
        self._loaded = False
        self._last_path: Path | None = None
        self._evaluation_task: asyncio.Task | None = None

    # --- Load / reload ----------------------------------------------------
    async def load(self, path: Path | None = None) -> None:
        """Parse YAML and instantiate providers. Idempotent — safe to call
        again after close().

        Auto-loads providers_scraped.yaml from the same config directory
        after loading the main providers.yaml, so Telegram-scraped providers
        are available without any manual steps.
        """
        if path is None:
            path = self._last_path or settings.providers_config_path
        self._last_path = path
        if not path.exists():
            log.warning("providers.config_missing", path=str(path))
            self._loaded = True
            return

        async with aiofiles.open(path, encoding="utf-8") as f:
            raw = yaml.safe_load(await f.read()) or {}

        # Defer import to avoid circulars at module load
        from providers.config import ProviderYAMLFile
        try:
            cfg_file = ProviderYAMLFile.model_validate(raw)
        except Exception as e:
            log.error("providers.config_invalid", path=str(path), error=str(e))
            raise

        # Close existing providers before swapping
        await self.close()

        # --- Load main providers.yaml ---
        loaded_ids: set[str] = set()
        for pcfg in cfg_file.get_providers():
            if not pcfg.enabled:
                log.info("providers.skipped_disabled", id=pcfg.id, name=pcfg.name)
                continue
            try:
                p = self._instantiate(pcfg)
                self._providers[p.provider_id] = p
                loaded_ids.add(p.provider_id)
                log.info("providers.loaded",
                          id=p.provider_id,
                          name=p.display_name,
                          type=p.provider_type,
                          priority=p.priority)
            except Exception as e:
                log.error("providers.instantiation_failed",
                           id=pcfg.id, name=pcfg.name, error=str(e))

        # --- Auto-load scraped providers from providers_scraped.yaml ---
        scraped_path = path.parent / "providers_scraped.yaml"
        if scraped_path.exists():
            try:
                async with aiofiles.open(scraped_path, encoding="utf-8") as f:
                    scraped_raw = yaml.safe_load(await f.read()) or {}
                scraped_providers = scraped_raw.get("providers", [])
                scraped_count = 0
                for pcfg_dict in scraped_providers:
                    pid = pcfg_dict.get("id", "")
                    # Skip if already loaded from main config (main takes priority)
                    if pid in loaded_ids:
                        continue
                    if not pcfg_dict.get("enabled", True):
                        continue
                    try:
                        from providers.config import (
                            M3UProviderConfig,
                            StalkerProviderConfig,
                            XtreamProviderConfig,
                        )
                        ptype = pcfg_dict.get("type", "")
                        if ptype == "xtream":
                            pcfg = XtreamProviderConfig(**pcfg_dict)
                        elif ptype == "m3u":
                            pcfg = M3UProviderConfig(**pcfg_dict)
                        elif ptype == "stalker":
                            pcfg = StalkerProviderConfig(**pcfg_dict)
                        else:
                            continue
                        p = self._instantiate(pcfg)
                        self._providers[p.provider_id] = p
                        scraped_count += 1
                    except Exception as e:
                        log.debug("providers.scraped_skip", id=pid, error=str(e))
                if scraped_count:
                    log.info("providers.scraped_loaded", count=scraped_count)
            except Exception as e:
                log.warning("providers.scraped_load_failed", error=str(e))

        # EPG sources → settings (so aggregator/epg.py in Phase 8 can read them)
        epg_urls = cfg_file.get_epg_sources()
        if epg_urls and not settings.epg_source_urls:
            settings.epg_source_urls = list(epg_urls)
            log.info("providers.epg_sources_loaded", count=len(epg_urls))

        self._loaded = True
        log.info("providers.registry_ready",
                  active_count=len(self._providers),
                  total_count=len(cfg_file.get_providers()))

    async def reload(self) -> None:
        """Re-read YAML and rebuild provider instances. Used by admin panel."""
        log.info("providers.reloading")
        await self.load()

    async def reload_scraped(self) -> int:
        """Reload only scraped providers from providers_scraped.yaml.
        Removes providers that came from scraped YAML and re-loads them.
        Returns the number of scraped providers loaded.

        This is called automatically by the background watcher so new
        Telegram-scraped providers appear without restarting the server.
        """
        scraped_path = self._last_path.parent / "providers_scraped.yaml" if self._last_path else None
        if not scraped_path or not scraped_path.exists():
            return 0

        # Remove existing scraped providers (identified by tg_/tgx_/tg_m3u_ prefix)
        for pid in list(self._providers.keys()):
            if pid.startswith("tg_") or pid.startswith("tgx_") or pid.startswith("tg_m3u_"):
                try:
                    await self._providers[pid].close()
                except Exception:
                    pass
                del self._providers[pid]

        # Re-load scraped providers
        try:
            async with aiofiles.open(scraped_path, encoding="utf-8") as f:
                scraped_raw = yaml.safe_load(await f.read()) or {}
            scraped_providers = scraped_raw.get("providers", [])
            count = 0
            for pcfg_dict in scraped_providers:
                pid = pcfg_dict.get("id", "")
                if not pid:
                    continue
                if not pcfg_dict.get("enabled", True):
                    continue
                try:
                    from providers.config import (
                        M3UProviderConfig,
                        StalkerProviderConfig,
                        XtreamProviderConfig,
                    )
                    ptype = pcfg_dict.get("type", "")
                    if ptype == "xtream":
                        pcfg = XtreamProviderConfig(**pcfg_dict)
                    elif ptype == "m3u":
                        pcfg = M3UProviderConfig(**pcfg_dict)
                    elif ptype == "stalker":
                        pcfg = StalkerProviderConfig(**pcfg_dict)
                    else:
                        continue
                    p = self._instantiate(pcfg)
                    self._providers[p.provider_id] = p
                    count += 1
                except Exception as e:
                    log.debug("providers.scraped_reload_skip", id=pid, error=str(e))
            if count:
                log.info("providers.scraped_reloaded", count=count)
            return count
        except Exception as e:
            log.warning("providers.scraped_reload_failed", error=str(e))
            return 0

    # --- Instantiation dispatch ------------------------------------------
    def _instantiate(self, cfg) -> Provider:
        if isinstance(cfg, XtreamProviderConfig):
            return XtreamProvider(cfg)
        if isinstance(cfg, M3UProviderConfig):
            return M3UProvider(cfg)
        if isinstance(cfg, StalkerProviderConfig):
            return StalkerProvider(cfg)
        raise ValueError(f"Unknown provider config type: {type(cfg)}")

    # --- Lookup -----------------------------------------------------------
    def get(self, provider_id: str) -> Provider | None:
        return self._providers.get(provider_id)

    def all(self) -> list[Provider]:
        """Return ALL providers (including disabled)."""
        return list(self._providers.values())

    def active(self) -> list[Provider]:
        """Return providers sorted by (priority, weight) — failover order.
        Excludes auto-disabled and manually disabled providers."""
        excluded = self._disabled_providers | self._manual_disabled
        return sorted(
            [p for p in self._providers.values() if p.provider_id not in excluded],
            key=lambda p: (p.priority, p.weight),
        )

    # --- Auto-disable system --------------------------------------------
    def is_disabled(self, provider_id: str) -> bool:
        """Check if a provider is currently disabled (auto or manual)."""
        return (provider_id in self._disabled_providers
                or provider_id in self._manual_disabled)

    def disable(self, provider_id: str, manual: bool = False) -> bool:
        """Disable a provider. If manual=True, it's a user-initiated disable
        and won't be auto-re-enabled. Returns True if the provider exists."""
        if provider_id not in self._providers:
            return False
        if manual:
            self._manual_disabled.add(provider_id)
            self._disabled_providers.discard(provider_id)
        else:
            self._disabled_providers.add(provider_id)
        log.info("providers.disabled",
                  provider=provider_id,
                  manual=manual,
                  disabled_count=len(self._disabled_providers | self._manual_disabled))
        return True

    def enable(self, provider_id: str) -> bool:
        """Re-enable a previously disabled provider."""
        if provider_id not in self._providers:
            return False
        was_disabled = provider_id in self._disabled_providers
        was_manual = provider_id in self._manual_disabled
        self._disabled_providers.discard(provider_id)
        self._manual_disabled.discard(provider_id)
        if was_disabled or was_manual:
            log.info("providers.enabled",
                      provider=provider_id,
                      was_manual=was_manual)
        return True

    def get_disabled_info(self) -> dict[str, str]:
        """Return info on all disabled providers and why."""
        info = {}
        for pid in self._disabled_providers:
            info[pid] = "auto-disabled (poor health)"
        for pid in self._manual_disabled:
            info[pid] = "disabled by admin"
        return info

    async def evaluate_and_disable(self) -> list[dict]:
        """Evaluate all providers' health and auto-disable unhealthy ones.
        Also re-enable previously auto-disabled providers that have recovered.

        Returns a list of actions taken (for logging / admin).
        """
        actions = []
        try:
            from aggregator.health import health_manager
        except Exception:
            return actions

        for pid in list(self._providers.keys()):
            health = health_manager.get_provider_health_rating(pid)

            # Auto-disable: unhealthy/critical with safe alternatives
            if health["verdict"] in ("unhealthy", "critical") and health["auto_disable_safe"]:
                if pid not in self._disabled_providers and pid not in self._manual_disabled:
                    self._disabled_providers.add(pid)
                    actions.append({
                        "provider_id": pid,
                        "action": "auto-disabled",
                        "reason": f"health={health['overall_score']}, "
                                  f"failures={health['failure_rate']:.0%}",
                    })
                    log.warning("providers.auto_disabled",
                                 provider=pid,
                                 score=health["overall_score"],
                                 failure_rate=health["failure_rate"])

            # Auto-re-enable: previously auto-disabled but now healthy
            elif pid in self._disabled_providers and health["verdict"] in ("healthy", "degraded"):
                self._disabled_providers.discard(pid)
                actions.append({
                    "provider_id": pid,
                    "action": "auto-re-enabled",
                    "reason": f"recovered to health={health['overall_score']}",
                })
                log.info("providers.auto_reenabled",
                          provider=pid,
                          score=health["overall_score"])

        return actions

    async def start_auto_evaluation(self) -> None:
        """Spawn the periodic provider evaluation + scraped reload task. Idempotent."""
        if self._evaluation_task is not None and not self._evaluation_task.done():
            return

        async def _loop():
            # Track scraped file modification time for incremental reload
            last_mtime = 0.0
            scraped_path = None
            if self._last_path:
                scraped_path = self._last_path.parent / "providers_scraped.yaml"

            while True:
                try:
                    await asyncio.sleep(300)  # every 5 minutes

                    # 1. Evaluate provider health for auto-disable
                    actions = await self.evaluate_and_disable()
                    if actions:
                        log.info("providers.evaluation_pass",
                                  actions_taken=len(actions))

                    # 2. Check if scraped providers file changed
                    if scraped_path and scraped_path.exists():
                        try:
                            current_mtime = scraped_path.stat().st_mtime
                            if current_mtime > last_mtime and last_mtime > 0:
                                count = await self.reload_scraped()
                                if count:
                                    log.info("providers.scraped_updated",
                                              new_count=count)
                            last_mtime = current_mtime
                        except (OSError, AttributeError):
                            pass
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.error("providers.evaluation_failed", error=str(e), exc_info=True)

        self._evaluation_task = asyncio.create_task(_loop(), name="provider-evaluation")
        log.info("providers.evaluation_background_started", interval=300)

    async def stop_auto_evaluation(self) -> None:
        if self._evaluation_task is not None:
            self._evaluation_task.cancel()
            try:
                await self._evaluation_task
            except asyncio.CancelledError:
                pass
            self._evaluation_task = None

    def __iter__(self) -> Iterator[Provider]:
        return iter(self.active())

    def __len__(self) -> int:
        return len(self._providers)

    def __contains__(self, provider_id: str) -> bool:
        return provider_id in self._providers

    # --- Authentication ---------------------------------------------------
    async def authenticate_all(self) -> dict[str, bool]:
        """Call authenticate() on every provider in parallel. Returns
        {provider_id: success}. Failures are logged but don't raise."""
        results: dict[str, bool] = {}
        for p in list(self._providers.values()):
            try:
                await p.authenticate()
                results[p.provider_id] = True
            except ProviderError as e:
                log.warning("providers.auth_failed",
                             provider=p.provider_id, error=str(e),
                             permanent=e.permanent)
                results[p.provider_id] = False
            except Exception as e:
                log.error("providers.auth_error",
                           provider=p.provider_id, error=str(e), exc_info=True)
                results[p.provider_id] = False
        return results

    # --- Shutdown ---------------------------------------------------------
    async def close(self) -> None:
        for p in list(self._providers.values()):
            try:
                await p.close()
            except Exception as e:
                log.warning("providers.close_error", provider=p.provider_id, error=str(e))
        self._providers.clear()


# --- Module-level singleton -----------------------------------------------
provider_registry = ProviderRegistry()
