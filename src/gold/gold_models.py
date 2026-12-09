"""Gold layer: a star schema plus mart views, defined as SQL over the silver tables.

Kept out of the notebook so the SQL can be tested with local Spark. The notebook
(`build_gold`) runs each model in order with CREATE OR REPLACE.

Gold is rebuilt in full every run. It's small, and a full rebuild is always consistent
with silver; the incremental work happens in bronze and silver.

Star schema
- dim_date               one row per calendar day (full years covering all data)
- dim_artist             one row per artist; includes artists known only by name and an
                         "Unknown artist" member (key -1) so every fact row has a match
- dim_genre              one row per MusicBrainz genre
- bridge_artist_genre    artist ↔ genre (many-to-many), with a weight per artist summing to 1
- fact_chart_entry       one row per item in a ranked chart snapshot, with rank movement
- fact_daily_listens     one row per day, with a 7-day rolling average
- fact_era_listens       one row per release year per stats period
- fact_artist_weekday_listens   one row per artist per weekday per stats period
- fact_artist_country_listens   one row per artist country per stats period

Marts (views for dashboards and the API)
- mart_latest_top_artists, mart_genre_share, mart_weekday_pattern, mart_decade_listens

Surrogate keys are deterministic hashes (xxhash64) of natural keys, so they stay stable
across full rebuilds and facts can compute them without joining the dimension.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Model:
    name: str
    kind: str  # "table" or "view"
    sql: str


UNKNOWN_ARTIST_KEY = -1


def artist_key(mbid: str, name: str) -> str:
    """SQL for the artist surrogate key: hash of the MBID, or of the name if there's none."""
    return (
        f"CASE WHEN {mbid} IS NULL AND {name} IS NULL THEN {UNKNOWN_ARTIST_KEY} "
        f"ELSE xxhash64(coalesce({mbid}, concat('name:', lower(trim({name}))))) END"
    )


def date_key(expr: str) -> str:
    """SQL for a yyyymmdd integer date key."""
    return f"CAST(date_format({expr}, 'yyyyMMdd') AS INT)"


def models(catalog: str) -> list[Model]:
    s = f"{catalog}.silver"
    g = f"{catalog}.gold"
    return [
        # ---- dimensions -----------------------------------------------------------------
        Model(
            "dim_date",
            "table",
            f"""
            WITH dates AS (
                SELECT listen_date AS d FROM {s}.daily_listens
                UNION ALL SELECT to_date(period_start) FROM {s}.chart_entries
                UNION ALL SELECT to_date(snapshot_updated_at) FROM {s}.chart_entries
                UNION ALL SELECT to_date(period_start) FROM {s}.era_listens
                UNION ALL SELECT to_date(period_start) FROM {s}.artist_weekday_listens
                UNION ALL SELECT to_date(period_start) FROM {s}.artist_country_listens
            ),
            bounds AS (
                SELECT trunc(min(d), 'year') AS lo,
                       last_day(add_months(trunc(max(d), 'year'), 11)) AS hi
                FROM dates
            ),
            days AS (SELECT explode(sequence(lo, hi, INTERVAL 1 DAY)) AS d FROM bounds)
            SELECT
                {date_key("d")} AS date_key,
                d AS date,
                year(d) AS year,
                quarter(d) AS quarter,
                month(d) AS month,
                date_format(d, 'MMMM') AS month_name,
                weekofyear(d) AS iso_week,
                (dayofweek(d) + 5) % 7 + 1 AS day_of_week,
                date_format(d, 'EEEE') AS day_name,
                dayofweek(d) IN (1, 7) AS is_weekend
            FROM days
        """,
        ),
        Model(
            "dim_artist",
            "table",
            f"""
            WITH seen AS (
                SELECT {artist_key("artist_mbid", "artist_name")} AS artist_key,
                       artist_mbid, artist_name
                FROM (
                    SELECT try_element_at(artist_mbids, 1) AS artist_mbid, artist_name
                    FROM {s}.chart_entries
                    UNION ALL
                    SELECT artist_mbid, artist_name FROM {s}.artist_weekday_listens
                )
            ),
            seen_by_key AS (
                SELECT artist_key, max(artist_mbid) AS artist_mbid, min(artist_name) AS seen_name
                FROM seen
                WHERE artist_key <> {UNKNOWN_ARTIST_KEY}
                GROUP BY artist_key
            ),
            enriched AS (
                SELECT xxhash64(artist_mbid) AS artist_key, artist_mbid, artist_name,
                       artist_type, area, begin_year, end_year, gender, wikidata_url
                FROM {s}.artists
            ),
            top_genre AS (
                SELECT artist_mbid, tag AS primary_genre
                FROM (
                    SELECT artist_mbid, tag, row_number() OVER (
                        PARTITION BY artist_mbid ORDER BY tag_votes DESC, tag) AS rn
                    FROM {s}.artist_tags
                    WHERE is_genre
                )
                WHERE rn = 1
            )
            SELECT
                coalesce(e.artist_key, k.artist_key) AS artist_key,
                coalesce(e.artist_mbid, k.artist_mbid) AS artist_mbid,
                coalesce(e.artist_name, k.seen_name) AS artist_name,
                e.artist_type, e.area, e.begin_year, e.end_year, e.gender,
                g.primary_genre,
                e.wikidata_url,
                e.artist_mbid IS NOT NULL AS is_enriched
            FROM seen_by_key k
            FULL OUTER JOIN enriched e ON k.artist_key = e.artist_key
            LEFT JOIN top_genre g ON g.artist_mbid = coalesce(e.artist_mbid, k.artist_mbid)
            UNION ALL
            SELECT {UNKNOWN_ARTIST_KEY}, NULL, 'Unknown artist', NULL, NULL, NULL, NULL, NULL,
                   NULL, NULL, false
        """,
        ),
        Model(
            "dim_genre",
            "table",
            f"""
            SELECT xxhash64(tag) AS genre_key, tag AS genre_name, max(genre_mbid) AS genre_mbid
            FROM {s}.artist_tags
            WHERE is_genre
            GROUP BY tag
        """,
        ),
        Model(
            "bridge_artist_genre",
            "table",
            f"""
            SELECT
                xxhash64(artist_mbid) AS artist_key,
                xxhash64(tag) AS genre_key,
                tag_votes,
                tag_votes / sum(tag_votes) OVER (PARTITION BY artist_mbid) AS weight
            FROM {s}.artist_tags
            WHERE is_genre
        """,
        ),
        # ---- facts ----------------------------------------------------------------------
        Model(
            "fact_chart_entry",
            "table",
            f"""
            WITH base AS (
                SELECT
                    *,
                    coalesce(item_mbid, concat('name:', lower(trim(item_name)))) AS item_id,
                    snapshot_updated_at = max(snapshot_updated_at) OVER (
                        PARTITION BY chart, stats_range, period_start) AS is_final_for_period
                FROM {s}.chart_entries
            ),
            moves AS (
                SELECT
                    *,
                    lag(rank) OVER (
                        PARTITION BY chart, stats_range, item_id, is_final_for_period
                        ORDER BY period_start, rank) AS lag_rank
                FROM base
            )
            SELECT
                chart,
                stats_range,
                {date_key("snapshot_updated_at")} AS snapshot_date_key,
                snapshot_updated_at,
                {date_key("period_start")} AS period_start_date_key,
                {date_key("period_end")} AS period_end_date_key,
                {artist_key("try_element_at(artist_mbids, 1)", "artist_name")} AS artist_key,
                item_mbid,
                item_name,
                rank,
                listen_count,
                is_final_for_period,
                CASE WHEN is_final_for_period THEN lag_rank END AS previous_rank,
                CASE WHEN is_final_for_period THEN lag_rank - rank END AS rank_change,
                is_final_for_period AND lag_rank IS NULL AS is_new_entry
            FROM moves
        """,
        ),
        Model(
            "fact_daily_listens",
            "table",
            f"""
            SELECT
                {date_key("listen_date")} AS date_key,
                listen_date,
                listen_count,
                avg(listen_count) OVER (
                    ORDER BY listen_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                ) AS listen_count_7d_avg,
                is_provisional,
                snapshot_updated_at
            FROM {s}.daily_listens
        """,
        ),
        Model(
            "fact_era_listens",
            "table",
            f"""
            SELECT
                stats_range,
                {date_key("period_start")} AS period_start_date_key,
                release_year,
                CAST(floor(release_year / 10) * 10 AS INT) AS release_decade,
                listen_count,
                is_future_year,
                CASE WHEN NOT is_future_year THEN
                    listen_count / sum(CASE WHEN NOT is_future_year THEN listen_count END)
                        OVER (PARTITION BY stats_range, period_start)
                END AS share_of_period
            FROM {s}.era_listens
        """,
        ),
        Model(
            "fact_artist_weekday_listens",
            "table",
            f"""
            SELECT
                stats_range,
                {date_key("period_start")} AS period_start_date_key,
                {artist_key("artist_mbid", "artist_name")} AS artist_key,
                time_unit,
                CASE time_unit
                    WHEN 'Monday' THEN 1 WHEN 'Tuesday' THEN 2 WHEN 'Wednesday' THEN 3
                    WHEN 'Thursday' THEN 4 WHEN 'Friday' THEN 5 WHEN 'Saturday' THEN 6
                    WHEN 'Sunday' THEN 7
                END AS day_of_week,
                listen_count,
                name_variants
            FROM {s}.artist_weekday_listens
        """,
        ),
        Model(
            "fact_artist_country_listens",
            "table",
            f"""
            SELECT
                stats_range,
                {date_key("period_start")} AS period_start_date_key,
                country,
                artist_count,
                listen_count,
                listen_count / sum(listen_count) OVER (
                    PARTITION BY stats_range, period_start) AS share_of_period
            FROM {s}.artist_country_listens
        """,
        ),
        # ---- marts ----------------------------------------------------------------------
        Model(
            "mart_latest_top_artists",
            "view",
            f"""
            SELECT f.stats_range, f.rank, a.artist_name, a.area, a.primary_genre,
                   f.listen_count, f.rank_change, f.is_new_entry, f.snapshot_updated_at
            FROM {g}.fact_chart_entry f
            JOIN {g}.dim_artist a ON a.artist_key = f.artist_key
            WHERE f.chart = 'artists'
              AND f.snapshot_updated_at = (
                  SELECT max(snapshot_updated_at) FROM {g}.fact_chart_entry
                  WHERE chart = 'artists' AND stats_range = f.stats_range)
        """,
        ),
        Model(
            "mart_genre_share",
            "view",
            f"""
            WITH genre_listens AS (
                SELECT f.stats_range, f.period_start_date_key, d.genre_name,
                       sum(f.listen_count * b.weight) AS weighted_listens
                FROM {g}.fact_chart_entry f
                JOIN {g}.bridge_artist_genre b ON b.artist_key = f.artist_key
                JOIN {g}.dim_genre d ON d.genre_key = b.genre_key
                WHERE f.chart = 'artists' AND f.is_final_for_period
                GROUP BY f.stats_range, f.period_start_date_key, d.genre_name
            )
            SELECT *,
                   weighted_listens / sum(weighted_listens) OVER (
                       PARTITION BY stats_range, period_start_date_key) AS share_of_top_artists
            FROM genre_listens
        """,
        ),
        Model(
            "mart_weekday_pattern",
            "view",
            f"""
            SELECT d.day_of_week, d.day_name, d.is_weekend,
                   avg(f.listen_count) AS avg_daily_listens,
                   count(*) AS days_observed
            FROM {g}.fact_daily_listens f
            JOIN {g}.dim_date d ON d.date_key = f.date_key
            WHERE NOT f.is_provisional
            GROUP BY d.day_of_week, d.day_name, d.is_weekend
        """,
        ),
        Model(
            "mart_decade_listens",
            "view",
            f"""
            SELECT stats_range, period_start_date_key, release_decade,
                   sum(listen_count) AS listen_count,
                   sum(share_of_period) AS share_of_period
            FROM {g}.fact_era_listens
            WHERE NOT is_future_year
            GROUP BY stats_range, period_start_date_key, release_decade
        """,
        ),
    ]


# Unique keys of each dimension, and fact → dimension links the notebook verifies.
DIMENSION_KEYS = {"dim_date": "date_key", "dim_artist": "artist_key", "dim_genre": "genre_key"}
FOREIGN_KEYS = [
    ("fact_chart_entry", "artist_key", "dim_artist", "artist_key"),
    ("fact_chart_entry", "snapshot_date_key", "dim_date", "date_key"),
    ("fact_chart_entry", "period_start_date_key", "dim_date", "date_key"),
    ("fact_daily_listens", "date_key", "dim_date", "date_key"),
    ("fact_era_listens", "period_start_date_key", "dim_date", "date_key"),
    ("fact_artist_weekday_listens", "artist_key", "dim_artist", "artist_key"),
    ("fact_artist_weekday_listens", "period_start_date_key", "dim_date", "date_key"),
    ("fact_artist_country_listens", "period_start_date_key", "dim_date", "date_key"),
    ("bridge_artist_genre", "artist_key", "dim_artist", "artist_key"),
    ("bridge_artist_genre", "genre_key", "dim_genre", "genre_key"),
]
