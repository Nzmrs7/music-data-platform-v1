"""Gold models end to end on local Spark: bronze-shaped data → silver transforms → gold SQL.

Needs PySpark and Java (`pip install -e ".[spark]"`); skipped otherwise.
"""

import json
from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")

import gold_models as gm  # noqa: E402
import silver_transforms as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

CATALOG = "spark_catalog"
WEEK = 7 * 86400
W1, W2 = 1795392000, 1795392000 + WEEK  # two consecutive week periods (Mondays)


@pytest.fixture(scope="module")
def gold(tmp_path_factory):
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")  # Databricks default
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    for schema in ("silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

    def bronze(entity, payload):
        return spark.createDataFrame(
            [(entity, json.dumps(payload), datetime(2026, 12, 7))],
            "entity string, payload string, bronze_loaded_at timestamp",
        )

    def snap(start, list_key, items, **extra):
        return {
            "payload": {
                "range": "week",
                "from_ts": start,
                "to_ts": start + WEEK,
                "last_updated": start + WEEK + 3600,
                list_key: items,
                **extra,
            }
        }

    # Week 1: BTS #1, Radiohead #2. Week 2: Radiohead #1, BTS #2, plus an artist with no MBID.
    w1 = [
        {"artist_mbid": "bts", "artist_name": "BTS", "listen_count": 100},
        {"artist_mbid": "rh", "artist_name": "Radiohead", "listen_count": 50},
    ]
    w2 = [
        {"artist_mbid": "rh", "artist_name": "Radiohead", "listen_count": 90},
        {"artist_mbid": "bts", "artist_name": "BTS", "listen_count": 80},
        {"artist_mbid": None, "artist_name": "RM, Youjeen", "listen_count": 10},
    ]
    charts = st.chart_entries(
        bronze("top_artists", snap(W1, "artists", w1, offset=0)), "top_artists"
    ).unionByName(
        st.chart_entries(bronze("top_artists", snap(W2, "artists", w2, offset=0)), "top_artists")
    )
    recs = st.chart_entries(
        bronze(
            "top_recordings",
            snap(
                W2,
                "recordings",
                [
                    {
                        "artist_mbids": ["bts", "jin"],
                        "artist_name": "BTS & Jin",
                        "track_name": "SWIM",
                        "recording_mbid": "r1",
                        "listen_count": 30,
                    }
                ],
            ),
        ),
        "top_recordings",
    )

    day = 86400
    daily = st.daily_listens(
        bronze(
            "listening_activity",
            snap(
                W1,
                "listening_activity",
                [
                    {
                        "from_ts": W1 + i * day,
                        "to_ts": W1 + (i + 1) * day - 1,
                        "listen_count": 1000 + i,
                        "time_range": f"day {i}",
                    }
                    for i in range(7)
                ],
            ),
        )
    )
    era = st.era_listens(
        bronze(
            "era_activity",
            snap(
                W1,
                "era_activity",
                [
                    {"year": 1994, "listen_count": 30},
                    {"year": 1999, "listen_count": 10},
                    {"year": 2025, "listen_count": 60},
                    {"year": 2029, "listen_count": 5},
                ],
            ),
        )
    )
    weekday = st.artist_weekday_listens(
        bronze(
            "artist_evolution_activity",
            snap(
                W1,
                "artist_evolution_activity",
                [
                    {
                        "artist_mbid": "jin",
                        "artist_name": "Jin",
                        "listen_count": 4,
                        "time_unit": "Monday",
                    },
                    {
                        "artist_mbid": "jin",
                        "artist_name": "JIN",
                        "listen_count": 2,
                        "time_unit": "Monday",
                    },
                    {
                        "artist_mbid": None,
                        "artist_name": "No ID",
                        "listen_count": 1,
                        "time_unit": "Sunday",
                    },
                ],
            ),
        )
    )
    country = st.artist_country_listens(
        bronze(
            "artist_map",
            snap(
                W1,
                "artist_map",
                [
                    {"country": "USA", "artist_count": 3, "listen_count": 75},
                    {"country": "KOR", "artist_count": 1, "listen_count": 25},
                ],
            ),
        )
    )
    meta = [
        {
            "artist_mbid": "bts",
            "name": "BTS",
            "type": "Group",
            "area": "South Korea",
            "tag": {
                "artist": [
                    {"tag": "k-pop", "count": 3, "genre_mbid": "g1"},
                    {"tag": "pop", "count": 1, "genre_mbid": "g2"},
                    {"tag": "boy group", "count": 9},
                ]
            },
        },
        {
            "artist_mbid": "rh",
            "name": "Radiohead",
            "type": "Group",
            "area": "United Kingdom",
            "tag": {"artist": [{"tag": "rock", "count": 5, "genre_mbid": "g3"}]},
        },
    ]
    silver = {
        "chart_entries": charts.unionByName(recs),
        "daily_listens": daily,
        "era_listens": era,
        "artist_weekday_listens": weekday,
        "artist_country_listens": country,
        "artists": st.artists(bronze("artists", meta)),
        "artist_tags": st.artist_tags(bronze("artists", meta)),
    }
    for name, df in silver.items():
        df.write.mode("overwrite").saveAsTable(f"{CATALOG}.silver.{name}")

    # Same order as the notebook. Locally: DROP + CREATE (no Delta for CREATE OR REPLACE TABLE).
    for m in gm.models(CATALOG):
        target = f"{CATALOG}.gold.{m.name}"
        if m.kind == "table":
            spark.sql(f"DROP TABLE IF EXISTS {target}")
            spark.sql(f"CREATE TABLE {target} AS {m.sql}")
        else:
            spark.sql(f"CREATE OR REPLACE VIEW {target} AS {m.sql}")

    yield lambda name: spark.table(f"{CATALOG}.gold.{name}")
    spark.stop()


def test_dimension_keys_are_unique(gold):
    for dim, key in gm.DIMENSION_KEYS.items():
        df = gold(dim)
        assert df.count() == df.select(key).distinct().count(), dim


def test_every_fact_key_has_a_dimension_row(gold):
    for fact, fk, dim, pk in gm.FOREIGN_KEYS:
        orphans = gold(fact).join(gold(dim), gold(fact)[fk] == gold(dim)[pk], "left_anti")
        assert orphans.count() == 0, f"{fact}.{fk} → {dim}.{pk}"


def test_dim_date_covers_full_years_with_iso_weekdays(gold):
    d = gold("dim_date")
    assert d.count() == 365  # all of 2026
    monday = d.where("date = DATE'2026-11-23'").first()
    assert (monday.day_of_week, monday.day_name, monday.is_weekend) == (1, "Monday", False)
    assert d.where("date = DATE'2026-11-29'").first().is_weekend


def test_dim_artist_has_unknown_member_name_only_artists_and_primary_genre(gold):
    rows = {r.artist_name: r for r in gold("dim_artist").collect()}
    assert rows["Unknown artist"].artist_key == gm.UNKNOWN_ARTIST_KEY
    assert rows["RM, Youjeen"].artist_mbid is None and not rows["RM, Youjeen"].is_enriched
    bts = rows["BTS"]
    assert bts.is_enriched and bts.area == "South Korea"
    assert bts.primary_genre == "k-pop"  # highest-voted *genre*; "boy group" isn't one


def test_chart_rank_movement_between_weeks(gold):
    rows = {
        (r.period_start_date_key, r.item_name): r
        for r in gold("fact_chart_entry").where("chart = 'artists'").collect()
    }
    rh_w2 = rows[(20261130, "Radiohead")]
    assert (rh_w2.rank, rh_w2.previous_rank, rh_w2.rank_change) == (1, 2, 1)  # up one
    bts_w2 = rows[(20261130, "BTS")]
    assert bts_w2.rank_change == -1  # down one
    assert rows[(20261130, "RM, Youjeen")].is_new_entry
    assert rows[(20261123, "BTS")].is_new_entry  # first week we have


def test_track_chart_uses_first_credited_artist(gold):
    swim = gold("fact_chart_entry").where("item_name = 'SWIM'").first()
    bts_key = gold("dim_artist").where("artist_mbid = 'bts'").first().artist_key
    assert swim.artist_key == bts_key


def test_genre_weights_sum_to_one_per_artist(gold):
    sums = gold("bridge_artist_genre").groupBy("artist_key").sum("weight").collect()
    assert all(abs(r[1] - 1) < 1e-9 for r in sums)


def test_era_shares_exclude_future_years(gold):
    rows = {r.release_year: r for r in gold("fact_era_listens").collect()}
    assert rows[2029].share_of_period is None
    assert abs(rows[2025].share_of_period - 0.6) < 1e-9  # 60 of 100 valid listens
    decades = {r.release_decade: r.listen_count for r in gold("mart_decade_listens").collect()}
    assert decades == {1990: 40, 2020: 60}


def test_daily_rolling_average(gold):
    last = gold("fact_daily_listens").orderBy("listen_date").collect()[-1]
    assert last.listen_count_7d_avg == pytest.approx(1003)  # mean of 1000..1006


def test_marts_return_rows(gold):
    top = gold("mart_latest_top_artists").orderBy("rank").collect()
    assert [r.artist_name for r in top] == ["Radiohead", "BTS", "RM, Youjeen"]
    shares = gold("mart_genre_share").where("period_start_date_key = 20261130").collect()
    assert abs(sum(r.share_of_top_artists for r in shares) - 1) < 1e-9
    assert gold("mart_weekday_pattern").count() == 7


def test_weekday_fact_merges_spellings_and_keeps_name_only_artists(gold):
    rows = gold("fact_artist_weekday_listens").collect()
    assert sorted((r.day_of_week, r.listen_count) for r in rows) == [(1, 6), (7, 1)]
