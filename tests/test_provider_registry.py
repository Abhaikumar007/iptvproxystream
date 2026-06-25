"""Test provider registry — YAML loading, instantiation, failover-order sort."""
from __future__ import annotations

from pathlib import Path

import pytest
import pytest_asyncio

from providers.registry import ProviderRegistry

SAMPLE_YAML = """
providers:
  - id: b1g
    name: "B1G.ooo"
    enabled: true
    type: xtream
    priority: 20
    server: "https://b1g.ooo:8080"
    username: "u1"
    password: "p1"

  - id: starshare
    name: "StarShare"
    enabled: true
    type: xtream
    priority: 10
    server: "https://starshare.example.com:8080"
    username: "u2"
    password: "p2"

  - id: disabled_provider
    name: "Should Not Load"
    enabled: false
    type: xtream
    priority: 5
    server: "https://disabled.example.com"
    username: "u"
    password: "p"

epg_sources:
  - "https://example.com/epg.xml"
  - "https://example.com/epg2.xml"
"""


@pytest_asyncio.fixture
async def registry(tmp_path: Path) -> ProviderRegistry:
    cfg_path = tmp_path / "providers.yaml"
    cfg_path.write_text(SAMPLE_YAML)
    reg = ProviderRegistry()
    await reg.load(path=cfg_path)
    yield reg
    await reg.close()


async def test_loads_enabled_providers(registry: ProviderRegistry):
    assert len(registry) == 2
    ids = {p.provider_id for p in registry.all()}
    assert ids == {"b1g", "starshare"}
    assert "disabled_provider" not in registry


async def test_active_returns_sorted_by_priority(registry: ProviderRegistry):
    active = registry.active()
    # starshare (priority 10) should come before b1g (priority 20)
    assert active[0].provider_id == "starshare"
    assert active[1].provider_id == "b1g"


async def test_get_by_id(registry: ProviderRegistry):
    p = registry.get("b1g")
    assert p is not None
    assert p.display_name == "B1G.ooo"
    assert p.provider_type == "xtream"


async def test_get_missing_returns_none(registry: ProviderRegistry):
    assert registry.get("nonexistent") is None


async def test_contains(registry: ProviderRegistry):
    assert "b1g" in registry
    assert "starshare" in registry
    assert "missing" not in registry


async def test_iter_yields_sorted(registry: ProviderRegistry):
    ids = [p.provider_id for p in registry]
    assert ids == ["starshare", "b1g"]


async def test_epg_sources_loaded_into_settings(registry: ProviderRegistry, tmp_path: Path):
    from config import settings
    # Registry.load() should have written EPG URLs to settings
    assert "https://example.com/epg.xml" in settings.epg_source_urls
    assert "https://example.com/epg2.xml" in settings.epg_source_urls
    # Clean up
    settings.epg_source_urls = []


async def test_reload_swaps_providers(tmp_path: Path):
    cfg_path = tmp_path / "providers.yaml"
    cfg_path.write_text(SAMPLE_YAML)
    reg = ProviderRegistry()
    await reg.load(path=cfg_path)
    assert len(reg) == 2

    # Rewrite YAML with a different provider
    new_yaml = """
providers:
  - id: new_provider
    name: "New"
    enabled: true
    type: xtream
    priority: 1
    server: "https://new.example.com"
    username: "u"
    password: "p"
"""
    cfg_path.write_text(new_yaml)
    await reg.reload()
    assert len(reg) == 1
    assert "new_provider" in reg
    assert "b1g" not in reg
    await reg.close()


async def test_missing_yaml_is_ok(tmp_path: Path):
    """If providers.yaml doesn't exist, registry should still be usable."""
    reg = ProviderRegistry()
    await reg.load(path=tmp_path / "nonexistent.yaml")
    assert len(reg) == 0
    await reg.close()


async def test_invalid_yaml_logs_and_raises(tmp_path: Path):
    bad_yaml = """
providers:
  - id: bad
    name: "Bad"
    type: xtream
    # missing required: server, username, password
"""
    cfg_path = tmp_path / "providers.yaml"
    cfg_path.write_text(bad_yaml)
    reg = ProviderRegistry()
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        await reg.load(path=cfg_path)
    await reg.close()
