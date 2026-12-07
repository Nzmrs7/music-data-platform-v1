import pytest
import responses

from extractor.client import API_BASE
from extractor.extract import STATS
from extractor.http import ApiError
from extractor.run import ALL_ENTITIES, RunContext, run_extraction
from extractor.state import StateStore
from tests.conftest import stats

ARTISTS = f"{API_BASE}/1/stats/sitewide/artists"
RECORDINGS = f"{API_BASE}/1/stats/sitewide/recordings"
METADATA = f"{API_BASE}/1/metadata/artist/"


@responses.activate
def test_chart_mbids_feed_enrichment_and_state_is_saved(client, writer, state):
    responses.get(ARTISTS, json=stats("artists", 2))
    responses.get(METADATA, json=[{"mbid": "m0"}, {"mbid": "m1"}])

    results = run_extraction(RunContext(client, writer, state), ("top_artists", "artists"))
    assert [r.entity for r in results] == ["top_artists", "artists"]
    saved = StateStore(state.path)
    assert saved.get("artists.fetched") == ["m0", "m1"]
    assert saved.get("artists.pending") == []
    assert saved.get("top_artists.week.last_updated") == 1000


@responses.activate
def test_entities_run_in_registry_order_with_artists_last(client, writer, state):
    for spec in STATS.values():
        responses.get(f"{API_BASE}/1/stats/sitewide/{spec.path}", status=204)
    results = run_extraction(RunContext(client, writer, state), tuple(reversed(ALL_ENTITIES)))
    assert [r.entity for r in results] == list(ALL_ENTITIES)
    assert results[-1].entity == "artists"
    assert len(results) == 10  # nine sitewide stats + artist enrichment


@responses.activate
def test_earlier_entity_state_survives_later_failure(client, writer, state):
    responses.get(ARTISTS, json=stats("artists", 2))
    responses.get(RECORDINGS, status=400, json={"code": 400, "error": "bad"})
    with pytest.raises(ApiError):
        run_extraction(RunContext(client, writer, state), ("top_artists", "top_recordings"))
    assert StateStore(state.path).get("top_artists.week.last_updated") == 1000


@responses.activate
def test_failed_enrichment_is_retried_next_run_even_when_charts_are_unchanged(
    client, writer, state
):
    """The bug found on the first real run: charts landed, enrichment failed, and on the
    rerun the charts were 'unchanged', so nothing told enrichment which artists it owed."""
    responses.get(ARTISTS, json=stats("artists", 2))
    responses.get(METADATA, status=400, json={"code": 400, "error": "bad"})
    with pytest.raises(ApiError):
        run_extraction(RunContext(client, writer, state), ("top_artists", "artists"))

    responses.reset()
    responses.get(ARTISTS, json=stats("artists", 2))  # same last_updated: unchanged
    responses.get(METADATA, json=[{"mbid": "m0"}, {"mbid": "m1"}])
    rerun_state = StateStore(state.path)
    results = run_extraction(RunContext(client, writer, rerun_state), ("top_artists", "artists"))

    assert results[0].unchanged
    assert results[1].records == 2
    assert rerun_state.get("artists.pending") == []
