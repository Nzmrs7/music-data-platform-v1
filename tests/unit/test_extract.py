import json

import pytest
import responses

from extractor.client import API_BASE
from extractor.extract import (
    STATS,
    StatsChangedDuringPaging,
    extract_artists,
    extract_sitewide_stats,
)
from extractor.http import ApiError
from tests.conftest import q, stats

ARTISTS = f"{API_BASE}/1/stats/sitewide/artists"
RECORDINGS = f"{API_BASE}/1/stats/sitewide/recordings"
METADATA = f"{API_BASE}/1/metadata/artist/"
ACTIVITY = f"{API_BASE}/1/stats/sitewide/listening-activity"

# ---------- sitewide stats ----------


@responses.activate
def test_top_250_fetches_three_pages_and_sets_watermark(client, writer, state):
    for offset, n in ((0, 100), (100, 100), (200, 50)):
        responses.get(
            ARTISTS,
            match=[q(range="week", count=n, offset=offset)],
            json=stats("artists", n, offset),
        )
    result = extract_sitewide_stats(client, writer, state, "top_artists", "week", 250)

    assert (result.pages, result.records) == (3, 250)
    assert len(state.get("artists.pending")) == 250  # queued for enrichment
    assert state.get("top_artists.week.last_updated") == 1000


@responses.activate
def test_unchanged_snapshot_is_not_landed_again(client, writer, state):
    state.set("top_artists.week.last_updated", 1000)
    responses.get(ARTISTS, json=stats("artists", 100))
    result = extract_sitewide_stats(client, writer, state, "top_artists", "week", 100)
    assert result.unchanged and result.records == 0
    assert writer.files_written == []


@responses.activate
def test_recalculated_snapshot_is_landed(client, writer, state):
    state.set("top_artists.week.last_updated", 1000)
    responses.get(ARTISTS, json=stats("artists", 10, last_updated=2000))
    result = extract_sitewide_stats(client, writer, state, "top_artists", "week", 100)
    assert result.records == 10 and state.get("top_artists.week.last_updated") == 2000


@responses.activate
def test_stats_recalculated_mid_paging_lands_nothing(client, writer, state):
    responses.get(
        ARTISTS,
        match=[q(range="week", count=100, offset=0)],
        json=stats("artists", 100, last_updated=1000),
    )
    responses.get(
        ARTISTS,
        match=[q(range="week", count=100, offset=100)],
        json=stats("artists", 100, 100, last_updated=2000),
    )
    with pytest.raises(StatsChangedDuringPaging):
        extract_sitewide_stats(client, writer, state, "top_artists", "week", 200)
    assert writer.files_written == []  # no half-and-half snapshot
    assert state.get("top_artists.week.last_updated") is None
    assert state.get("artists.pending") is None


@responses.activate
def test_204_not_calculated_lands_nothing(client, writer, state):
    responses.get(RECORDINGS, status=204)
    result = extract_sitewide_stats(client, writer, state, "top_recordings", "week", 100)
    assert result.records == 0 and writer.files_written == []


@responses.activate
def test_recordings_collect_artist_mbids_and_skip_missing(client, writer, state):
    body = stats("recordings", 2)
    body["payload"]["recordings"][1]["artist_mbids"] = None  # optional field
    responses.get(RECORDINGS, json=body)
    extract_sitewide_stats(client, writer, state, "top_recordings", "week", 100)
    assert state.get("artists.pending") == ["m0"]


@responses.activate
def test_null_artist_mbid_is_skipped(client, writer, state):
    body = stats("artists", 2)
    body["payload"]["artists"][0]["artist_mbid"] = None
    responses.get(ARTISTS, json=body)
    extract_sitewide_stats(client, writer, state, "top_artists", "week", 100)
    assert state.get("artists.pending") == ["m1"]


@responses.activate
def test_already_fetched_artists_are_not_queued_again(client, writer, state):
    state.set("artists.fetched", ["m0"])
    responses.get(ARTISTS, json=stats("artists", 2))
    extract_sitewide_stats(client, writer, state, "top_artists", "week", 100)
    assert state.get("artists.pending") == ["m1"]


# ---------- listening activity ----------


def activity(days: int, last_updated: int = 1000):
    """Shaped like the live response: one bucket per day."""
    buckets = [
        {
            "from_ts": 86400 * d,
            "to_ts": 86400 * (d + 1) - 1,
            "listen_count": 1_000_000 + d,
            "time_range": f"Day {d}",
        }
        for d in range(days)
    ]
    return {
        "payload": {
            "listening_activity": buckets,
            "range": "this_week",
            "from_ts": 0,
            "to_ts": 86400 * days,
            "last_updated": last_updated,
        }
    }


@responses.activate
def test_listening_activity_lands_one_file_and_sets_watermark(client, writer, state):
    responses.get(ACTIVITY, match=[q(range="this_week")], json=activity(9))
    result = extract_sitewide_stats(client, writer, state, "listening_activity", "this_week")

    assert (result.pages, result.records) == (1, 9)
    assert state.get("listening_activity.this_week.last_updated") == 1000
    landed = json.loads(writer.files_written[0].read_text())
    assert landed["payload"]["payload"]["listening_activity"][0]["listen_count"] == 1_000_000


@responses.activate
def test_listening_activity_unchanged_is_skipped(client, writer, state):
    state.set("listening_activity.week.last_updated", 1000)
    responses.get(ACTIVITY, json=activity(7))
    result = extract_sitewide_stats(client, writer, state, "listening_activity", "week")
    assert result.unchanged and writer.files_written == []


@responses.activate
def test_listening_activity_204_lands_nothing(client, writer, state):
    responses.get(ACTIVITY, status=204)
    result = extract_sitewide_stats(client, writer, state, "listening_activity", "week")
    assert result.records == 0 and writer.files_written == []


@responses.activate
def test_listening_activity_does_not_queue_artists(client, writer, state):
    responses.get(ACTIVITY, json=activity(3))
    extract_sitewide_stats(client, writer, state, "listening_activity", "week")
    assert state.get("artists.pending") is None


# ---------- every endpoint in STATS ----------

SINGLE = [e for e, spec in STATS.items() if not spec.ranked]
RANKED = [e for e, spec in STATS.items() if spec.ranked]


def single_body(entity, n=3, last_updated=1000):
    """A single-response stat shaped like the live API: rows under the spec's list key."""
    rows = [{"listen_count": 10 * i, "artist_mbid": None} for i in range(n)]
    return {
        "payload": {
            STATS[entity].list_key: rows,
            "range": "week",
            "from_ts": 1,
            "to_ts": 2,
            "last_updated": last_updated,
        }
    }


def test_all_nine_public_sitewide_stats_are_covered():
    assert len(STATS) == 9
    assert {s.path for s in STATS.values()} == {
        "artists",
        "recordings",
        "release-groups",
        "releases",
        "listening-activity",
        "era-activity",
        "artist-activity",
        "artist-evolution-activity",
        "artist-map",
    }


@pytest.mark.parametrize("entity", SINGLE)
@responses.activate
def test_single_response_stats_land_one_file_with_one_unpaged_call(client, writer, state, entity):
    url = f"{API_BASE}/1/stats/sitewide/{STATS[entity].path}"
    responses.get(url, match=[q(range="week")], json=single_body(entity))
    result = extract_sitewide_stats(client, writer, state, entity, "week", 1000)

    assert (result.pages, result.records) == (1, 3)
    assert len(responses.calls) == 1  # no count/offset paging
    assert state.get(f"{entity}.week.last_updated") == 1000
    assert state.get("artists.pending") is None  # only ranked charts queue artists


@pytest.mark.parametrize("entity", RANKED)
@responses.activate
def test_ranked_stats_page_and_queue_artists(client, writer, state, entity):
    kind = STATS[entity].list_key
    url = f"{API_BASE}/1/stats/sitewide/{STATS[entity].path}"
    body = {
        "payload": {kind: [{"artist_mbid": "a1", "artist_mbids": ["a2"]}], "last_updated": 1000}
    }
    responses.get(url, match=[q(range="week", count=100, offset=0)], json=body)
    result = extract_sitewide_stats(client, writer, state, entity, "week", 100)
    assert result.records == 1
    assert state.get("artists.pending") == ["a1", "a2"]


@responses.activate
def test_missing_last_updated_is_landed_without_watermark(client, writer, state):
    body = single_body("artist_map")
    del body["payload"]["last_updated"]
    responses.get(f"{API_BASE}/1/stats/sitewide/artist-map", json=body)
    result = extract_sitewide_stats(client, writer, state, "artist_map", "week")
    assert result.records == 3 and not result.unchanged
    assert state.get("artist_map.week.last_updated") is None


@responses.activate
def test_each_entity_has_its_own_watermark(client, writer, state):
    state.set("listening_activity.week.last_updated", 1000)
    responses.get(f"{API_BASE}/1/stats/sitewide/era-activity", json=single_body("era_activity"))
    result = extract_sitewide_stats(client, writer, state, "era_activity", "week")
    assert result.records == 3  # same last_updated, different entity: still new


# ---------- artist enrichment ----------


def meta(*mbids):
    return [{"mbid": m, "artist_mbid": m, "name": m.upper(), "tag": {"artist": []}} for m in mbids]


@responses.activate
def test_artists_enrich_queue_skipping_already_fetched(client, writer, state):
    state.set("artists.fetched", ["a"])
    state.set("artists.pending", ["a", "b", "c"])
    responses.get(METADATA, match=[q(artist_mbids="b,c", inc="tag")], json=meta("b", "c"))
    result = extract_artists(client, writer, state)

    assert result.records == 2 and len(responses.calls) == 1
    assert state.get("artists.fetched") == ["a", "b", "c"]
    assert state.get("artists.pending") == []
    assert json.loads(writer.files_written[0].read_text())["payload"][0]["name"] == "B"


@responses.activate
def test_artists_are_batched(client, writer, state, monkeypatch):
    monkeypatch.setattr("extractor.extract.METADATA_BATCH", 2)
    state.set("artists.pending", ["a", "b", "c"])
    responses.get(METADATA, match=[q(artist_mbids="a,b", inc="tag")], json=meta("a", "b"))
    responses.get(METADATA, match=[q(artist_mbids="c", inc="tag")], json=meta("c"))
    result = extract_artists(client, writer, state)
    assert result.pages == 2 and result.records == 3


@responses.activate
def test_unknown_mbids_are_recorded_so_not_requested_again(client, writer, state):
    state.set("artists.pending", ["a", "ghost"])
    responses.get(METADATA, json=meta("a"))  # "ghost" has no metadata
    result = extract_artists(client, writer, state)
    assert result.records == 1
    assert state.get("artists.fetched") == ["a", "ghost"]


def test_empty_queue_makes_no_calls(client, writer, state):
    assert extract_artists(client, writer, state).records == 0
    assert client.request_count == 0


@responses.activate
def test_artists_keep_progress_on_failure(client, writer, state, monkeypatch):
    monkeypatch.setattr("extractor.extract.METADATA_BATCH", 1)
    state.set("artists.pending", ["a", "b"])
    responses.get(METADATA, match=[q(artist_mbids="a", inc="tag")], json=meta("a"))
    responses.get(
        METADATA,
        match=[q(artist_mbids="b", inc="tag")],
        status=400,
        json={"code": 400, "error": "bad"},
    )
    with pytest.raises(ApiError, match="bad"):
        extract_artists(client, writer, state)
    assert state.get("artists.fetched") == ["a"]
    assert state.get("artists.pending") == ["b"]  # still owed
