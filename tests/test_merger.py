"""Tests for the merger — channel/VOD/series deduplication logic.

Tests cover:
  - Name normalization (HD/FHD/4K/+1 stripping, punctuation, case)
  - tvg-id matching (exact match wins, even when names differ)
  - Fuzzy name matching (rapidfuzz token_set_ratio)
  - Multiple providers contributing sources to one unified channel
  - VOD title + year dedup
  - Series title dedup
  - Category merging across providers
  - Stable unified IDs (same input → same ID across runs)
"""
from __future__ import annotations

from aggregator.merger import (
    CategoryMerger,
    ChannelMerger,
    SeriesMerger,
    VodMerger,
    make_unified_id,
    normalize_name,
)
from providers.models import LiveStream, Series, VodStream


# =============================================================================
# normalize_name
# =============================================================================
class TestNormalizeName:
    def test_lowercase(self):
        assert normalize_name("BBC News") == "bbc news"

    def test_strip_hd_suffix(self):
        assert normalize_name("beIN Sports 1 HD") == "bein sports 1"

    def test_strip_fhd_suffix(self):
        assert normalize_name("Channel FHD") == "channel"

    def test_strip_4k_suffix(self):
        assert normalize_name("Movie 4K") == "movie"

    def test_strip_plus1_suffix(self):
        assert normalize_name("ITV+1") == "itv"

    def test_strip_plus2_suffix(self):
        assert normalize_name("ITV+2") == "itv"

    def test_strip_punctuation(self):
        # "beIN-Sports!" → "bein sports"
        assert normalize_name("beIN-Sports!") == "bein sports"

    def test_strip_hevc_suffix(self):
        assert normalize_name("Channel HEVC") == "channel"

    def test_strip_h265_suffix(self):
        assert normalize_name("Channel H265") == "channel"

    def test_collapse_whitespace(self):
        assert normalize_name("Channel   HD") == "channel"

    def test_empty_input(self):
        assert normalize_name("") == ""

    def test_none_safe(self):
        assert normalize_name(None) == ""  # type: ignore[arg-type]

    def test_movie_with_year_in_name_unchanged(self):
        # Year stays — used by VOD matching
        assert normalize_name("The Matrix (1999)") == "the matrix 1999"

    def test_combined_stripping(self):
        # Real-world example
        assert normalize_name("beIN SPORTS 1 FHD.") == "bein sports 1"


# =============================================================================
# make_unified_id
# =============================================================================
class TestMakeUnifiedId:
    def test_stable_across_calls(self):
        assert make_unified_id("bein", "sports", "1") == make_unified_id("bein", "sports", "1")

    def test_different_inputs_different_ids(self):
        assert make_unified_id("a") != make_unified_id("b")

    def test_short_hash(self):
        # 12 hex chars
        assert len(make_unified_id("anything")) == 12

    def test_none_parts_skipped(self):
        # None parts should be skipped, not converted to "None" string
        assert make_unified_id("a", None, "b") == make_unified_id("a", "b")


# =============================================================================
# ChannelMerger
# =============================================================================
class TestChannelMerger:
    def test_no_streams_returns_empty(self):
        merger = ChannelMerger()
        result = merger.merge([])
        assert result == []

    def test_single_stream_creates_one_channel(self):
        merger = ChannelMerger()
        streams = [
            LiveStream(
                stream_id="1", name="Channel A", direct_url="http://a/1.ts",
                provider_id="p1",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 1
        assert result[0].name == "Channel A"
        assert len(result[0].sources) == 1
        assert result[0].sources[0].provider_id == "p1"
        assert result[0].sources[0].stream_id == "1"

    def test_tvg_id_match_merges_despite_different_names(self):
        """Two streams with the same tvg-id should merge even if names differ."""
        merger = ChannelMerger()
        streams = [
            LiveStream(
                stream_id="1", name="beIN Sports 1 HD",
                epg_channel_id="beinsports1",
                direct_url="http://p1/1.ts", provider_id="p1",
            ),
            LiveStream(
                stream_id="100", name="BeIN 1",  # different name!
                epg_channel_id="beinsports1",  # same tvg-id
                direct_url="http://p2/100.ts", provider_id="p2",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 1, "tvg-id match should merge despite name differences"
        uc = result[0]
        assert len(uc.sources) == 2
        assert uc.epg_channel_id == "beinsports1"
        # Both providers should be in sources
        provider_ids = {s.provider_id for s in uc.sources}
        assert provider_ids == {"p1", "p2"}

    def test_different_tvg_ids_create_separate_channels(self):
        merger = ChannelMerger()
        streams = [
            LiveStream(
                stream_id="1", name="Channel A",
                epg_channel_id="epg1",
                direct_url="http://p1/1.ts", provider_id="p1",
            ),
            LiveStream(
                stream_id="2", name="Channel B",
                epg_channel_id="epg2",
                direct_url="http://p2/2.ts", provider_id="p2",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 2

    def test_fuzzy_match_merges_similar_names_no_tvg_id(self):
        """Streams without tvg-id should fuzzy match by name."""
        merger = ChannelMerger(fuzzy_threshold=85.0)
        streams = [
            LiveStream(
                stream_id="1", name="beIN Sports 1 HD",
                direct_url="http://p1/1.ts", provider_id="p1",
            ),
            LiveStream(
                stream_id="100", name="bein sports 1",
                direct_url="http://p2/100.ts", provider_id="p2",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 1, "fuzzy match should merge similar names"
        assert len(result[0].sources) == 2

    def test_fuzzy_match_word_reorder(self):
        """token_set_ratio handles word reordering."""
        merger = ChannelMerger(fuzzy_threshold=85.0)
        streams = [
            LiveStream(
                stream_id="1", name="Sports 1 beIN",
                direct_url="http://p1/1.ts", provider_id="p1",
            ),
            LiveStream(
                stream_id="2", name="beIN Sports 1",
                direct_url="http://p2/2.ts", provider_id="p2",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 1, "word reordering should still match"

    def test_below_threshold_not_merged(self):
        """Names below the threshold should NOT merge."""
        merger = ChannelMerger(fuzzy_threshold=95.0)  # high threshold
        streams = [
            LiveStream(
                stream_id="1", name="Channel One",
                direct_url="http://p1/1.ts", provider_id="p1",
            ),
            LiveStream(
                stream_id="2", name="Channel Two",  # 1 word differs
                direct_url="http://p2/2.ts", provider_id="p2",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 2

    def test_stable_unified_ids_across_runs(self):
        """The same input streams should produce the same unified IDs."""
        streams = [
            LiveStream(
                stream_id="1", name="Channel A",
                epg_channel_id="epg-a",
                direct_url="http://a", provider_id="p1",
            ),
        ]
        merger1 = ChannelMerger()
        result1 = merger1.merge(streams)

        merger2 = ChannelMerger()
        result2 = merger2.merge(streams)

        assert result1[0].unified_id == result2[0].unified_id

    def test_tvg_id_unified_id_different_from_name_only(self):
        """Channels matched by tvg-id should have different IDs from name-only matches."""
        merger = ChannelMerger()
        with_tvg = merger.merge([
            LiveStream(
                stream_id="1", name="beIN Sports 1 HD",
                epg_channel_id="beinsports1",
                direct_url="http://a", provider_id="p1",
            ),
        ])
        without_tvg = merger.merge([
            LiveStream(
                stream_id="1", name="beIN Sports 1 HD",
                direct_url="http://a", provider_id="p1",
            ),
        ])
        assert with_tvg[0].unified_id != without_tvg[0].unified_id

    def test_three_providers_same_channel(self):
        """Three providers all serving beIN Sports 1 should merge into one channel."""
        merger = ChannelMerger()
        streams = [
            LiveStream(
                stream_id="1", name="beIN Sports 1 HD",
                epg_channel_id="beinsports1",
                direct_url="http://p1/1.ts", provider_id="p1",
            ),
            LiveStream(
                stream_id="50", name="beIN Sports 1",
                epg_channel_id="beinsports1",
                direct_url="http://p2/50.ts", provider_id="p2",
            ),
            LiveStream(
                stream_id="200", name="beinsports1",  # tvg-id matches name
                epg_channel_id="beinsports1",
                direct_url="http://p3/200.ts", provider_id="p3",
            ),
        ]
        result = merger.merge(streams)
        assert len(result) == 1
        assert len(result[0].sources) == 3

    def test_best_source_picks_first_by_priority(self):
        """best_source() returns the lowest-priority-number source."""
        from aggregator.merger import ChannelSource, UnifiedChannel
        uc = UnifiedChannel(
            unified_id="test",
            name="Test",
            normalized_name="test",
            sources=[
                ChannelSource(provider_id="p3", stream_id="3", direct_url="http://3",
                              priority=30, weight=1),
                ChannelSource(provider_id="p1", stream_id="1", direct_url="http://1",
                              priority=10, weight=1),
                ChannelSource(provider_id="p2", stream_id="2", direct_url="http://2",
                              priority=20, weight=1),
            ],
        )
        best = uc.best_source()
        assert best is not None
        assert best.provider_id == "p1"  # priority 10


# =============================================================================
# VodMerger
# =============================================================================
class TestVodMerger:
    def test_same_title_same_year_merges(self):
        merger = VodMerger()
        vods = [
            VodStream(
                vod_id="1", name="The Matrix", year=1999,
                direct_url="http://p1/1.mp4", provider_id="p1",
            ),
            VodStream(
                vod_id="50", name="The Matrix", year=1999,
                direct_url="http://p2/50.mp4", provider_id="p2",
            ),
        ]
        result = merger.merge(vods)
        assert len(result) == 1
        assert len(result[0].sources) == 2

    def test_same_title_different_year_not_merged(self):
        """Same title but different years are different movies."""
        merger = VodMerger()
        vods = [
            VodStream(
                vod_id="1", name="Dune", year=1984,
                direct_url="http://p1/1.mp4", provider_id="p1",
            ),
            VodStream(
                vod_id="50", name="Dune", year=2021,
                direct_url="http://p2/50.mp4", provider_id="p2",
            ),
        ]
        result = merger.merge(vods)
        assert len(result) == 2, "different years should not merge"

    def test_fuzzy_title_match_without_year(self):
        """VODs without year info should fuzzy match by title."""
        merger = VodMerger(fuzzy_threshold=85.0)
        vods = [
            VodStream(
                vod_id="1", name="The Matrix",
                direct_url="http://p1/1.mp4", provider_id="p1",
            ),
            VodStream(
                vod_id="50", name="Matrix",  # close enough
                direct_url="http://p2/50.mp4", provider_id="p2",
            ),
        ]
        result = merger.merge(vods)
        # "the matrix" vs "matrix" — token_set_ratio should be high
        assert len(result) == 1

    def test_title_with_hd_suffix_normalizes(self):
        """HD suffix should be stripped before matching."""
        merger = VodMerger(fuzzy_threshold=85.0)
        vods = [
            VodStream(
                vod_id="1", name="The Matrix HD",
                direct_url="http://p1/1.mp4", provider_id="p1",
            ),
            VodStream(
                vod_id="50", name="The Matrix",
                direct_url="http://p2/50.mp4", provider_id="p2",
            ),
        ]
        result = merger.merge(vods)
        assert len(result) == 1

    def test_best_source_picks_highest_priority(self):
        from aggregator.merger import UnifiedVod, VodSource
        uv = UnifiedVod(
            unified_id="test",
            name="Test",
            normalized_name="test",
            sources=[
                VodSource(provider_id="p2", vod_id="2", direct_url="http://2",
                          priority=20, weight=1),
                VodSource(provider_id="p1", vod_id="1", direct_url="http://1",
                          priority=10, weight=1),
            ],
        )
        best = uv.best_source()
        assert best is not None
        assert best.provider_id == "p1"


# =============================================================================
# SeriesMerger
# =============================================================================
class TestSeriesMerger:
    def test_same_title_merges(self):
        merger = SeriesMerger()
        series = [
            Series(series_id="1", name="Breaking Bad", provider_id="p1"),
            Series(series_id="50", name="Breaking Bad", provider_id="p2"),
        ]
        result = merger.merge(series)
        assert len(result) == 1
        assert len(result[0].sources) == 2

    def test_fuzzy_match_merges(self):
        merger = SeriesMerger(fuzzy_threshold=85.0)
        series = [
            Series(series_id="1", name="Breaking Bad", provider_id="p1"),
            Series(series_id="50", name="Breaking Bad HD", provider_id="p2"),
        ]
        result = merger.merge(series)
        assert len(result) == 1

    def test_different_titles_not_merged(self):
        merger = SeriesMerger()
        series = [
            Series(series_id="1", name="Breaking Bad", provider_id="p1"),
            Series(series_id="50", name="Better Call Saul", provider_id="p2"),
        ]
        result = merger.merge(series)
        assert len(result) == 2


# =============================================================================
# CategoryMerger
# =============================================================================
class TestCategoryMerger:
    def test_same_name_merges(self):
        merger = CategoryMerger()
        cats = [
            ("p1", "1", "News"),
            ("p2", "10", "News"),
        ]
        result = merger.merge(cats)
        assert len(result) == 1
        assert result[0].name == "News"
        assert result[0].sources == {"p1": "1", "p2": "10"}

    def test_different_case_merges(self):
        merger = CategoryMerger()
        cats = [
            ("p1", "1", "News"),
            ("p2", "10", "NEWS"),
        ]
        result = merger.merge(cats)
        assert len(result) == 1, "case-insensitive name should merge"

    def test_extra_suffix_merges(self):
        merger = CategoryMerger()
        cats = [
            ("p1", "1", "News HD"),
            ("p2", "10", "News"),
        ]
        result = merger.merge(cats)
        assert len(result) == 1, "HD suffix should be stripped before matching"

    def test_stable_ids_across_runs(self):
        merger = CategoryMerger()
        cats = [("p1", "1", "News")]
        id1 = merger.merge(cats)[0].unified_id
        id2 = merger.merge(cats)[0].unified_id
        assert id1 == id2

    def test_three_providers_share_category(self):
        merger = CategoryMerger()
        cats = [
            ("p1", "1", "Sports"),
            ("p2", "5", "Sports"),
            ("p3", "20", "SPORTS"),
        ]
        result = merger.merge(cats)
        assert len(result) == 1
        assert len(result[0].sources) == 3
