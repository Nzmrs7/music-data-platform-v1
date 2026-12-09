"""Silver transforms on bronze rows shaped like real ListenBrainz responses.

Needs PySpark and Java (`pip install -e ".[spark]"`); skipped otherwise.
"""

import json
from datetime import date, datetime

import pytest

pyspark = pytest.importorskip("pyspark")

import silver_transforms as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

LAST_UPDATED = 1796368865  # 2026-12-04 UTC, from a live response
SNAPSHOT = {
    "range": "week",
    "from_ts": 1795392000,
    "to_ts": 1795996800,
    "last_updated": LAST_UPDATED,
}


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def bronze(spark, entity, payload, loaded="2026-12-07 16:00:00"):
    """A bronze row as ingest_bronze writes it: payload is the raw JSON string."""
    return spark.createDataFrame(
        [(entity, json.dumps(payload), datetime.fromisoformat(loaded))],
        "entity string, payload string, bronze_loaded_at timestamp",
    )


def stats(list_key, items, **extra):
    return {"payload": {**SNAPSHOT, **extra, list_key: items}}


# ---- charts ---------------------------------------------------------------------------


def test_artist_chart_ranks_and_mbids(spark):
    items = [
        {"artist_mbid": "0d79fe8e", "artist_name": "BTS", "listen_count": 512768},
        {"artist_mbid": None, "artist_name": "RM, Youjeen", "listen_count": 49575},
    ]
    df = st.chart_entries(
        bronze(spark, "top_artists", stats("artists", items, offset=0)), "top_artists"
    )
    rows = {r["rank"]: r for r in df.collect()}

    assert rows[1]["item_name"] == "BTS" and rows[1]["item_mbid"] == "0d79fe8e"
    assert rows[1]["artist_mbids"] == ["0d79fe8e"]
    assert rows[2]["item_mbid"] is None and rows[2]["artist_mbids"] is None
    assert rows[1]["chart"] == "artists" and rows[1]["stats_range"] == "week"
    assert rows[1]["snapshot_updated_at"].timestamp() == LAST_UPDATED  # timezone-independent


def test_rank_continues_across_pages(spark):
    items = [
        {
            "artist_mbids": ["a"],
            "track_name": "SWIM",
            "recording_mbid": "r1",
            "artist_name": "BTS",
            "listen_count": 10,
        }
    ]
    df = st.chart_entries(
        bronze(spark, "top_recordings", stats("recordings", items, offset=100)),
        "top_recordings",
    )
    row = df.collect()[0]
    assert row["rank"] == 101
    assert (row["chart"], row["item_mbid"], row["item_name"]) == ("recordings", "r1", "SWIM")


@pytest.mark.parametrize("entity", ["top_release_groups", "top_releases"])
def test_album_charts_use_their_own_mbid_and_name(spark, entity):
    chart, list_key, mbid_field, name_field = st.CHARTS[entity]
    items = [
        {
            mbid_field: "x1",
            name_field: "ARIRANG",
            "artist_mbids": ["a"],
            "artist_name": "BTS",
            "listen_count": 5,
        }
    ]
    row = st.chart_entries(bronze(spark, entity, stats(list_key, items)), entity).collect()[0]
    assert (row["chart"], row["item_mbid"], row["item_name"]) == (chart, "x1", "ARIRANG")


# ---- activity stats -------------------------------------------------------------------


def test_daily_listens_flags_unfinished_day_and_drops_non_day_buckets(spark):
    day = 86400
    finished = 1796083200  # Tue 1 Dec 2026, ended before the snapshot
    unfinished = LAST_UPDATED - 100  # bucket still open at snapshot time
    items = [
        {
            "from_ts": finished,
            "to_ts": finished + day - 1,
            "listen_count": 1477556,
            "time_range": "Tuesday 01 December 2026",
        },
        {
            "from_ts": unfinished,
            "to_ts": unfinished + day - 1,
            "listen_count": 900000,
            "time_range": "today",
        },
        {
            "from_ts": finished,
            "to_ts": finished + 30 * day - 1,
            "listen_count": 1,
            "time_range": "a month bucket",
        },
    ]
    rows = st.daily_listens(
        bronze(spark, "listening_activity", stats("listening_activity", items))
    ).collect()

    assert len(rows) == 2
    by_count = {r["listen_count"]: r for r in rows}
    assert by_count[1477556]["listen_date"] == date(2026, 12, 1)
    assert by_count[1477556]["is_provisional"] is False
    assert by_count[900000]["is_provisional"] is True


def test_era_listens_flags_future_years(spark):
    items = [
        {"year": 1999, "listen_count": 106117},
        {"year": 2027, "listen_count": 1270},
        {"year": 2029, "listen_count": 3},
    ]
    rows = st.era_listens(bronze(spark, "era_activity", stats("era_activity", items)))
    flags = {r["release_year"]: r["is_future_year"] for r in rows.collect()}
    assert flags == {1999: False, 2027: True, 2029: True}


def test_artist_weekday_listens_sum_spelling_variants_by_mbid(spark):
    items = [
        {
            "artist_mbid": "09720eec",
            "artist_name": "Jin",
            "listen_count": 3980,
            "time_unit": "Wednesday",
        },
        {
            "artist_mbid": "09720eec",
            "artist_name": "JIN",
            "listen_count": 2681,
            "time_unit": "Wednesday",
        },
        {"artist_mbid": None, "artist_name": "No ID", "listen_count": 5, "time_unit": "Wednesday"},
    ]
    rows = {
        r["artist_key"]: r
        for r in st.artist_weekday_listens(
            bronze(spark, "artist_evolution_activity", stats("artist_evolution_activity", items))
        ).collect()
    }

    jin = rows["09720eec"]
    assert (jin["listen_count"], jin["artist_name"], jin["name_variants"]) == (6661, "Jin", 2)
    assert rows["name:No ID"]["artist_mbid"] is None


def test_artist_country_listens(spark):
    items = [
        {
            "country": "USA",
            "artist_count": 521,
            "listen_count": 1921157,
            "artists": [{"artist_mbid": "x", "artist_name": "Linkin Park", "listen_count": 35631}],
        }
    ]
    row = st.artist_country_listens(
        bronze(spark, "artist_map", stats("artist_map", items))
    ).collect()[0]
    assert (row["country"], row["artist_count"], row["listen_count"]) == ("USA", 521, 1921157)


# ---- artists --------------------------------------------------------------------------

BTS_META = [
    {
        "artist_mbid": "0d79fe8e",
        "mbid": "0d79fe8e",
        "name": "BTS",
        "type": "Group",
        "area": "South Korea",
        "begin_year": 2013,
        "rels": {
            "free streaming": "https://www.deezer.com/artist/6982223",
            "wikidata": "https://www.wikidata.org/wiki/Q13580495",
        },
        "tag": {
            "artist": [
                {"artist_mbid": "0d79fe8e", "count": 11, "genre_mbid": "b74b3b6c", "tag": "k-pop"},
                {"artist_mbid": "0d79fe8e", "count": 5, "tag": "boy group"},
            ]
        },
    }
]


def test_artists_parse_metadata_including_keys_with_spaces(spark):
    row = st.artists(bronze(spark, "artists", BTS_META)).collect()[0]
    assert (row["artist_name"], row["artist_type"], row["area"], row["begin_year"]) == (
        "BTS",
        "Group",
        "South Korea",
        2013,
    )
    assert row["wikidata_url"].endswith("Q13580495")
    assert row["end_year"] is None


def test_artist_tags_mark_genres(spark):
    rows = {r["tag"]: r for r in st.artist_tags(bronze(spark, "artists", BTS_META)).collect()}
    assert rows["k-pop"]["is_genre"] is True and rows["k-pop"]["tag_votes"] == 11
    assert rows["boy group"]["is_genre"] is False


def test_tag_variants_are_merged_and_votes_added(spark):
    meta = [
        {
            "artist_mbid": "x",
            "name": "A",
            "tag": {
                "artist": [
                    {"tag": "K-Pop", "count": 3, "genre_mbid": "g"},
                    {"tag": "k-pop ", "count": 1},
                ]
            },
        }
    ]
    rows = st.artist_tags(bronze(spark, "artists", meta)).collect()
    assert [(r["tag"], r["tag_votes"], r["is_genre"]) for r in rows] == [("k-pop", 4, True)]


def test_artist_without_tags_produces_no_tag_rows(spark):
    meta = [{"artist_mbid": "x", "name": "Quiet", "tag": {"artist": []}}]
    assert st.artist_tags(bronze(spark, "artists", meta)).count() == 0
    assert st.artists(bronze(spark, "artists", meta)).count() == 1


# ---- dedupe ---------------------------------------------------------------------------


def test_latest_per_key_keeps_newest_snapshot(spark):
    df = spark.createDataFrame(
        [("2026-12-01", 100, 1), ("2026-12-01", 150, 2), ("2026-12-02", 90, 1)],
        "listen_date string, listen_count int, snapshot int",
    )
    rows = st.latest_per_key(df, ["listen_date"], ["snapshot"]).collect()
    assert sorted((r["listen_date"], r["listen_count"]) for r in rows) == [
        ("2026-12-01", 150),
        ("2026-12-02", 90),
    ]


def test_malformed_payload_yields_no_rows(spark):
    df = spark.createDataFrame(
        [("top_artists", "not json", datetime(2026, 12, 7))],
        "entity string, payload string, bronze_loaded_at timestamp",
    )
    assert st.chart_entries(df, "top_artists").count() == 0
