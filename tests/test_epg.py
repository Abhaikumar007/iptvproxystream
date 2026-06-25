"""Tests for the Phase 8 EPG aggregation system.

Tests cover:
  - XMLTV time parsing + formatting
  - XMLTV parsing (channels, programmes)
  - EpgProgramme.to_xmltv serialization
  - EpgSnapshot (get_programmes_for_channel, get_now_playing)
  - EpgManager.refresh_now (multi-source fetch + merge)
  - EpgManager disk cache (save + load)
  - EpgManager.get_xmltv_bytes (serialization for /epg.xml endpoint)
  - Failure handling (bad URL, malformed XML)
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest_asyncio
from lxml import etree

from aggregator.epg import (
    EpgChannel,
    EpgManager,
    EpgProgramme,
    EpgSnapshot,
    _format_xmltv_time,
    _parse_xmltv_time,
)


# =============================================================================
# XMLTV time helpers
# =============================================================================
class TestXmltvTime:
    def test_parse_with_offset(self):
        dt = _parse_xmltv_time("20210101000000 +0000")
        assert dt is not None
        assert dt.year == 2021
        assert dt.month == 1
        assert dt.day == 1
        assert dt.hour == 0
        assert dt.minute == 0
        assert dt.second == 0
        assert dt.tzinfo is not None

    def test_parse_with_z_suffix(self):
        dt = _parse_xmltv_time("20210101120000Z")
        assert dt is not None
        assert dt.hour == 12
        assert dt.tzinfo is not None

    def test_parse_no_tz(self):
        dt = _parse_xmltv_time("20210101120000")
        assert dt is not None
        assert dt.tzinfo is not None  # defaults to UTC

    def test_parse_empty(self):
        assert _parse_xmltv_time("") is None
        assert _parse_xmltv_time(None) is None

    def test_parse_invalid(self):
        assert _parse_xmltv_time("not a date") is None

    def test_format_roundtrip(self):
        dt = datetime(2021, 6, 15, 14, 30, 0, tzinfo=UTC)
        s = _format_xmltv_time(dt)
        parsed = _parse_xmltv_time(s)
        assert parsed is not None
        assert parsed.year == 2021
        assert parsed.month == 6
        assert parsed.day == 15
        assert parsed.hour == 14
        assert parsed.minute == 30


# =============================================================================
# EpgProgramme / EpgChannel serialization
# =============================================================================
class TestXmltvSerialization:
    def test_programme_to_xmltv(self):
        prog = EpgProgramme(
            start=datetime(2021, 1, 1, 0, 0, tzinfo=UTC),
            end=datetime(2021, 1, 1, 0, 30, tzinfo=UTC),
            title="News",
            desc="Daily news",
            category="News",
            tvg_id="bbc1",
            icon="http://logo.png",
        )
        root = etree.Element("tv")
        el = prog.to_xmltv(root)
        assert el.tag == "programme"
        assert el.get("channel") == "bbc1"
        assert el.get("start") == "20210101000000 +0000"
        assert el.get("stop") == "20210101003000 +0000"
        title_el = el.find("title")
        assert title_el.text == "News"
        assert title_el.get("lang") == "en"
        desc_el = el.find("desc")
        assert desc_el.text == "Daily news"
        cat_el = el.find("category")
        assert cat_el.text == "News"
        icon_el = el.find("icon")
        assert icon_el.get("src") == "http://logo.png"

    def test_channel_to_xmltv(self):
        ch = EpgChannel(tvg_id="bbc1")
        ch.display_names = ["BBC One", "BBC1"]
        ch.icons = ["http://logo1.png", "http://logo2.png"]
        root = etree.Element("tv")
        el = ch.to_xmltv(root)
        assert el.tag == "channel"
        assert el.get("id") == "bbc1"
        names = el.findall("display-name")
        assert len(names) == 2
        assert names[0].text == "BBC One"
        icons = el.findall("icon")
        assert len(icons) == 2


# =============================================================================
# EpgSnapshot
# =============================================================================
class TestEpgSnapshot:
    def test_empty_snapshot(self):
        snap = EpgSnapshot()
        assert snap.is_ready() is False
        assert snap.total_channels() == 0
        assert snap.total_programmes() == 0
        assert snap.get_programmes_for_channel("bbc1") == []
        assert snap.get_now_playing("bbc1") is None

    def test_get_programmes_for_channel_sorted_by_start(self):
        snap = EpgSnapshot()
        now = datetime.now(tz=UTC)
        # Insert in reverse order
        p2 = EpgProgramme(start=now + timedelta(hours=1), end=now + timedelta(hours=2),
                          title="Late", tvg_id="bbc1")
        p1 = EpgProgramme(start=now, end=now + timedelta(minutes=30),
                          title="Early", tvg_id="bbc1")
        snap.programmes["bbc1"] = [p2, p1]
        # Manually sort like refresh_now does
        snap.programmes["bbc1"].sort(key=lambda p: p.start)
        result = snap.get_programmes_for_channel("bbc1")
        assert result[0].title == "Early"
        assert result[1].title == "Late"

    def test_get_now_playing(self):
        snap = EpgSnapshot()
        now = datetime.now(tz=UTC)
        past = EpgProgramme(
            start=now - timedelta(hours=2),
            end=now - timedelta(hours=1),
            title="Past",
            tvg_id="bbc1",
        )
        current = EpgProgramme(
            start=now - timedelta(minutes=15),
            end=now + timedelta(minutes=15),
            title="Now",
            tvg_id="bbc1",
        )
        future = EpgProgramme(
            start=now + timedelta(hours=1),
            end=now + timedelta(hours=2),
            title="Future",
            tvg_id="bbc1",
        )
        snap.programmes["bbc1"] = [past, current, future]
        playing = snap.get_now_playing("bbc1")
        assert playing is not None
        assert playing.title == "Now"

    def test_get_now_playing_no_match(self):
        snap = EpgSnapshot()
        now = datetime.now(tz=UTC)
        snap.programmes["bbc1"] = [
            EpgProgramme(
                start=now + timedelta(hours=1),
                end=now + timedelta(hours=2),
                title="Future",
                tvg_id="bbc1",
            )
        ]
        assert snap.get_now_playing("bbc1") is None

    def test_limit_programmes(self):
        snap = EpgSnapshot()
        now = datetime.now(tz=UTC)
        for i in range(10):
            snap.programmes["bbc1"].append(EpgProgramme(
                start=now + timedelta(hours=i),
                end=now + timedelta(hours=i + 1),
                title=f"Show {i}",
                tvg_id="bbc1",
            ))
        result = snap.get_programmes_for_channel("bbc1", limit=5)
        assert len(result) == 5


# =============================================================================
# EpgManager — XMLTV parsing + refresh
# =============================================================================
SAMPLE_XMLTV_1 = b"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE tv SYSTEM "xmltv.dtd">
<tv generator-info-name="TestEPG">
  <channel id="bbc1">
    <display-name>BBC One</display-name>
    <display-name>BBC1</display-name>
    <icon src="http://logo/bbc1.png"/>
  </channel>
  <channel id="bbc2">
    <display-name>BBC Two</display-name>
  </channel>
  <programme start="20210601000000 +0000" stop="20210601003000 +0000" channel="bbc1">
    <title>News</title>
    <desc>Daily news bulletin</desc>
    <category>News</category>
  </programme>
  <programme start="20210601003000 +0000" stop="20210601010000 +0000" channel="bbc1">
    <title>Weather</title>
    <desc>Weather forecast</desc>
    <category>Weather</category>
  </programme>
  <programme start="20210601000000 +0000" stop="20210601003000 +0000" channel="bbc2">
    <title>Documentary</title>
    <desc>Nature documentary</desc>
  </programme>
</tv>
"""

SAMPLE_XMLTV_2 = b"""<?xml version="1.0" encoding="UTF-8"?>
<tv>
  <channel id="bein1">
    <display-name>beIN Sports 1</display-name>
  </channel>
  <programme start="20210601100000 +0000" stop="20210601113000 +0000" channel="bein1">
    <title>Football Match</title>
    <desc>Live football</desc>
    <category>Sports</category>
  </programme>
  <programme start="20210601120000 +0000" stop="20210601130000 +0000" channel="bbc1">
    <title>BBC News at Noon</title>
    <desc>Midday news</desc>
    <category>News</category>
  </programme>
</tv>
"""

MALFORMED_XML = b"""<?xml version="1.0"?>
<tv>
  <channel id="broken"
  <!-- unterminated -->
</tv>
"""


def _mock_transport_handler(url_to_response: dict[str, bytes | Exception]):
    """Build a MockTransport handler that returns canned responses per URL."""
    def handler(request: httpx.Request) -> httpx.Response:
        for url_prefix, response in url_to_response.items():
            if url_prefix in str(request.url):
                if isinstance(response, Exception):
                    raise response
                return httpx.Response(200, content=response)
        return httpx.Response(404, text="Not Found")
    return handler


@pytest_asyncio.fixture
async def fresh_epg_manager(tmp_path, monkeypatch):
    """Provide a fresh EpgManager with isolated settings + temp cache path."""
    from config import settings
    # Isolate cache path to tmp
    cache_path = tmp_path / "epg.xml"
    monkeypatch.setattr(settings, "epg_cache_path", cache_path)
    monkeypatch.setattr(settings, "epg_source_urls", [])

    mgr = EpgManager()
    yield mgr
    await mgr.stop_background_refresh()


# =============================================================================
# refresh_now tests
# =============================================================================
async def test_refresh_no_sources(fresh_epg_manager):
    """No sources configured → empty snapshot but ready=True."""
    snap = await fresh_epg_manager.refresh_now()
    assert snap.is_ready()
    assert snap.total_channels() == 0
    assert snap.total_programmes() == 0
    assert snap.sources_fetched == []
    assert snap.sources_failed == {}


async def test_refresh_one_source(fresh_epg_manager, monkeypatch):
    """One source → channels + programmes parsed correctly."""
    from config import settings
    settings.epg_source_urls = ["http://epg1.example.com/epg.xml"]

    # Patch httpx.AsyncClient to return our sample XML
    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            return httpx.Response(200, content=SAMPLE_XMLTV_1)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        snap = await fresh_epg_manager.refresh_now()
        assert snap.total_channels() == 2  # bbc1 + bbc2
        assert snap.total_programmes() == 3
        assert "http://epg1.example.com/epg.xml" in snap.sources_fetched
        # Verify channel data
        bbc1 = snap.channels["bbc1"]
        assert "BBC One" in bbc1.display_names
        assert "http://logo/bbc1.png" in bbc1.icons
        # Verify programmes
        progs = snap.get_programmes_for_channel("bbc1")
        assert len(progs) == 2
        assert progs[0].title == "News"
        assert progs[0].desc == "Daily news bulletin"
        assert progs[0].category == "News"
        assert progs[1].title == "Weather"
    finally:
        epg_module.httpx.AsyncClient = original_client


async def test_refresh_multiple_sources_merge(fresh_epg_manager):
    """Two sources → programmes merged by tvg-id."""
    from config import settings
    settings.epg_source_urls = [
        "http://epg1.example.com/epg.xml",
        "http://epg2.example.com/epg.xml",
    ]

    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            if "epg1" in url:
                return httpx.Response(200, content=SAMPLE_XMLTV_1)
            return httpx.Response(200, content=SAMPLE_XMLTV_2)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        snap = await fresh_epg_manager.refresh_now()
        # bbc1 appears in both sources — programmes should merge
        bbc1_progs = snap.get_programmes_for_channel("bbc1")
        # 2 from source 1 + 1 from source 2 = 3 total
        assert len(bbc1_progs) == 3
        # bein1 only in source 2
        bein1_progs = snap.get_programmes_for_channel("bein1")
        assert len(bein1_progs) == 1
        # Total channels: bbc1, bbc2, bein1 = 3
        assert snap.total_channels() == 3
    finally:
        epg_module.httpx.AsyncClient = original_client


async def test_refresh_source_failure_recorded(fresh_epg_manager):
    """A failing source should be recorded in sources_failed but not block others."""
    from config import settings
    settings.epg_source_urls = [
        "http://good.example.com/epg.xml",
        "http://bad.example.com/epg.xml",
    ]

    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            if "bad" in url:
                return httpx.Response(503, text="Service Unavailable")
            return httpx.Response(200, content=SAMPLE_XMLTV_1)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        snap = await fresh_epg_manager.refresh_now()
        assert len(snap.sources_fetched) == 1
        assert len(snap.sources_failed) == 1
        assert "http://bad.example.com/epg.xml" in snap.sources_failed
        # The good source still parsed
        assert snap.total_channels() == 2
    finally:
        epg_module.httpx.AsyncClient = original_client


async def test_refresh_malformed_xml_skipped(fresh_epg_manager):
    """Malformed XML should not crash the refresh — lxml recovers or skips."""
    from config import settings
    settings.epg_source_urls = ["http://broken.example.com/epg.xml"]

    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            return httpx.Response(200, content=MALFORMED_XML)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        snap = await fresh_epg_manager.refresh_now()
        # Either recovered (parsed something) or failed
        # Either way, refresh shouldn't crash
        assert snap.is_ready()
    finally:
        epg_module.httpx.AsyncClient = original_client


# =============================================================================
# Disk cache
# =============================================================================
async def test_disk_cache_save_and_load(fresh_epg_manager, tmp_path):
    """After refresh, the EPG should be saved to disk. On a new manager,
    loading from disk should restore the data."""
    from config import settings
    settings.epg_source_urls = ["http://epg1.example.com/epg.xml"]

    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            return httpx.Response(200, content=SAMPLE_XMLTV_1)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        await fresh_epg_manager.refresh_now()
        cache_path = Path(settings.epg_cache_path)
        assert cache_path.exists()
        assert cache_path.stat().st_size > 0

        # New manager — load from disk
        mgr2 = EpgManager()
        loaded = await mgr2._load_from_disk()
        assert loaded is True
        assert mgr2.snapshot.total_channels() == 2
        assert mgr2.snapshot.total_programmes() == 3
    finally:
        epg_module.httpx.AsyncClient = original_client


async def test_disk_cache_missing_returns_false(fresh_epg_manager, tmp_path):
    """Loading from a non-existent cache should return False."""
    from config import settings
    settings.epg_cache_path = tmp_path / "nonexistent.xml"
    mgr = EpgManager()
    loaded = await mgr._load_from_disk()
    assert loaded is False


# =============================================================================
# XMLTV output (get_xmltv_bytes)
# =============================================================================
async def test_get_xmltv_bytes_valid_xml(fresh_epg_manager):
    """The serialized output should be valid XML parseable by lxml."""
    from config import settings
    settings.epg_source_urls = ["http://epg1.example.com/epg.xml"]

    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            return httpx.Response(200, content=SAMPLE_XMLTV_1)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        await fresh_epg_manager.refresh_now()
        xml_bytes = fresh_epg_manager.get_xmltv_bytes()
        # Parse it back
        root = etree.fromstring(xml_bytes)
        assert root.tag == "tv"
        channels = root.findall("channel")
        assert len(channels) == 2
        programmes = root.findall("programme")
        assert len(programmes) == 3
    finally:
        epg_module.httpx.AsyncClient = original_client


# =============================================================================
# Status endpoint data
# =============================================================================
async def test_get_status(fresh_epg_manager):
    """get_status() returns a useful dict for the admin dashboard."""
    from config import settings
    settings.epg_source_urls = ["http://epg1.example.com/epg.xml"]

    import aggregator.epg as epg_module
    original_client = epg_module.httpx.AsyncClient

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, url):
            return httpx.Response(200, content=SAMPLE_XMLTV_1)

    epg_module.httpx.AsyncClient = FakeAsyncClient
    try:
        await fresh_epg_manager.refresh_now()
        status = fresh_epg_manager.get_status()
        assert status["ready"] is True
        assert status["total_channels"] == 2
        assert status["total_programmes"] == 3
        assert len(status["sources"]["configured"]) == 1
        assert len(status["sources"]["fetched"]) == 1
        assert status["sources"]["failed"] == {}
        assert status["fetched_at"] is not None
    finally:
        epg_module.httpx.AsyncClient = original_client
