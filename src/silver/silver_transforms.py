"""Bronze → silver transformations: pure DataFrame functions, no I/O.

Kept out of the notebook so they can be unit-tested with local PySpark. The notebook
(`build_silver`) handles reading bronze incrementally and MERGE-ing into silver.

Every function takes bronze rows (one row per landed file, raw JSON in `payload`) and
returns silver rows with:
- columns parsed with an explicit schema (no inference)
- `_source_entity` and `_bronze_loaded_at` for lineage and incremental loading
- data-quality flags where the source has known issues

Stats payloads are the full API response, so their rows live at `$.payload.<list_key>`.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# ---- shared ---------------------------------------------------------------------------

_SNAPSHOT_FIELDS = "range: string, from_ts: long, to_ts: long, last_updated: long"


def _stats(bronze: DataFrame, list_key: str, item_schema: str, extra: str = "") -> DataFrame:
    """Parse a stats payload and explode its rows, keeping snapshot fields and lineage."""
    extra_fields = f", {extra}" if extra else ""
    schema = (
        f"struct<payload: struct<{_SNAPSHOT_FIELDS}{extra_fields}, "
        f"{list_key}: array<struct<{item_schema}>>>>"
    )
    parsed = bronze.select(
        F.from_json("payload", schema)["payload"].alias("p"),
        F.col("entity").alias("_source_entity"),
        F.col("bronze_loaded_at").alias("_bronze_loaded_at"),
    )
    return parsed.select("p.*", "_source_entity", "_bronze_loaded_at").select(
        F.col("range").alias("stats_range"),
        F.timestamp_seconds("from_ts").alias("period_start"),
        F.timestamp_seconds("to_ts").alias("period_end"),
        F.timestamp_seconds("last_updated").alias("snapshot_updated_at"),
        *([F.col(c.split(":")[0].strip()) for c in extra.split(",")] if extra else []),
        F.posexplode_outer(list_key).alias("_pos", "item"),
        "_source_entity",
        "_bronze_loaded_at",
    )


def latest_per_key(df: DataFrame, keys: list[str], order_by: list[str]) -> DataFrame:
    """Keep one row per key: the one with the greatest `order_by` values.

    Needed before MERGE, which fails if two source rows match the same target row
    (e.g. the same snapshot landed twice under at-least-once delivery).
    """
    window = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in order_by])
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


# ---- charts ---------------------------------------------------------------------------

# Union of the fields across the four ranked charts; fields a chart doesn't have parse as null.
_CHART_ITEM = (
    "artist_mbid: string, artist_mbids: array<string>, artist_name: string, "
    "recording_mbid: string, track_name: string, "
    "release_mbid: string, release_name: string, "
    "release_group_mbid: string, release_group_name: string, listen_count: long"
)

# entity -> (chart name, payload list key, item MBID field, item name field)
CHARTS = {
    "top_artists": ("artists", "artists", "artist_mbid", "artist_name"),
    "top_recordings": ("recordings", "recordings", "recording_mbid", "track_name"),
    "top_release_groups": (
        "release_groups",
        "release_groups",
        "release_group_mbid",
        "release_group_name",
    ),
    "top_releases": ("releases", "releases", "release_mbid", "release_name"),
}

CHART_ENTRY_KEYS = ["chart", "stats_range", "snapshot_updated_at", "rank"]


def chart_entries(bronze: DataFrame, entity: str) -> DataFrame:
    """One row per item per ranked-chart snapshot, with its rank."""
    chart, list_key, mbid_field, name_field = CHARTS[entity]
    rows = _stats(bronze, list_key, _CHART_ITEM, extra="offset: int")
    return rows.where(F.col("item").isNotNull()).select(
        F.lit(chart).alias("chart"),
        "stats_range",
        "period_start",
        "period_end",
        "snapshot_updated_at",
        (F.coalesce(F.col("offset"), F.lit(0)) + F.col("_pos") + 1).alias("rank"),
        F.col(f"item.{mbid_field}").alias("item_mbid"),
        F.col(f"item.{name_field}").alias("item_name"),
        F.col("item.artist_name").alias("artist_name"),
        F.coalesce(
            F.col("item.artist_mbids"),
            F.when(F.col("item.artist_mbid").isNotNull(), F.array(F.col("item.artist_mbid"))),
        ).alias("artist_mbids"),
        F.col("item.listen_count").alias("listen_count"),
        "_source_entity",
        "_bronze_loaded_at",
    )


# ---- activity stats -------------------------------------------------------------------

DAILY_LISTEN_KEYS = ["listen_date"]


def daily_listens(bronze: DataFrame) -> DataFrame:
    """Total sitewide listens per day.

    The same day appears in several snapshots (e.g. last week and this week); the latest
    snapshot wins at MERGE time. A day that hadn't ended when the stats were calculated is
    flagged provisional. Buckets that aren't single days (month/year ranges) are dropped.
    """
    rows = _stats(
        bronze,
        "listening_activity",
        "from_ts: long, to_ts: long, listen_count: long, time_range: string",
    )
    item = F.col("item")
    return rows.where(item.isNotNull() & ((item["to_ts"] - item["from_ts"] + 1) == 86400)).select(
        F.to_date(F.timestamp_seconds(item["from_ts"])).alias("listen_date"),
        item["listen_count"].alias("listen_count"),
        item["time_range"].alias("time_range_label"),
        (F.timestamp_seconds(item["to_ts"]) >= F.col("snapshot_updated_at")).alias(
            "is_provisional"
        ),
        "stats_range",
        "snapshot_updated_at",
        "_source_entity",
        "_bronze_loaded_at",
    )


ERA_LISTEN_KEYS = ["stats_range", "period_start", "release_year"]


def era_listens(bronze: DataFrame) -> DataFrame:
    """Listens by the original release year of the music, per stats period.

    Live data includes release years in the future (e.g. 2027, 2029); those rows are kept
    but flagged, so gold can exclude them and the count of bad rows stays visible.
    """
    rows = _stats(bronze, "era_activity", "year: int, listen_count: long")
    return rows.where(F.col("item").isNotNull()).select(
        "stats_range",
        "period_start",
        "period_end",
        F.col("item.year").alias("release_year"),
        F.col("item.listen_count").alias("listen_count"),
        (F.col("item.year") > F.year("snapshot_updated_at")).alias("is_future_year"),
        "snapshot_updated_at",
        "_source_entity",
        "_bronze_loaded_at",
    )


ARTIST_TIME_KEYS = ["stats_range", "period_start", "artist_key", "time_unit"]


def artist_weekday_listens(bronze: DataFrame) -> DataFrame:
    """An artist's listens per time unit (weekday for week ranges), per stats period.

    The same artist MBID appears under different spellings (e.g. "Jin" / "JIN"), so rows
    are summed per MBID. Rows without an MBID fall back to grouping by name.
    """
    rows = _stats(
        bronze,
        "artist_evolution_activity",
        "artist_mbid: string, artist_name: string, listen_count: long, time_unit: string",
    ).where(F.col("item").isNotNull())
    keyed = rows.select(
        "stats_range",
        "period_start",
        "period_end",
        "snapshot_updated_at",
        F.coalesce(
            F.col("item.artist_mbid"), F.concat(F.lit("name:"), F.col("item.artist_name"))
        ).alias("artist_key"),
        F.col("item.artist_mbid").alias("artist_mbid"),
        F.col("item.artist_name").alias("artist_name"),
        F.col("item.time_unit").alias("time_unit"),
        F.col("item.listen_count").alias("listen_count"),
        "_source_entity",
        "_bronze_loaded_at",
    )
    group = [
        "stats_range",
        "period_start",
        "period_end",
        "snapshot_updated_at",
        "artist_key",
        "artist_mbid",
        "time_unit",
        "_source_entity",
        "_bronze_loaded_at",
    ]
    return keyed.groupBy(*group).agg(
        F.sum("listen_count").alias("listen_count"),
        # The spelling with the most listens becomes the display name.
        F.max_by("artist_name", "listen_count").alias("artist_name"),
        F.count("*").alias("name_variants"),
    )


ARTIST_COUNTRY_KEYS = ["stats_range", "period_start", "country"]


def artist_country_listens(bronze: DataFrame) -> DataFrame:
    """Per artist country of origin: how many artists were played, and their listens."""
    rows = _stats(bronze, "artist_map", "country: string, artist_count: long, listen_count: long")
    return rows.where(F.col("item").isNotNull()).select(
        "stats_range",
        "period_start",
        "period_end",
        F.col("item.country").alias("country"),
        F.col("item.artist_count").alias("artist_count"),
        F.col("item.listen_count").alias("listen_count"),
        "snapshot_updated_at",
        "_source_entity",
        "_bronze_loaded_at",
    )


# ---- artists --------------------------------------------------------------------------

_ARTIST_META = (
    "array<struct<artist_mbid: string, name: string, type: string, area: string, "
    "begin_year: int, end_year: int, gender: string, rels: map<string, string>, "
    "tag: struct<artist: array<struct<tag: string, count: int, genre_mbid: string>>>>>"
)

ARTIST_KEYS = ["artist_mbid"]
ARTIST_TAG_KEYS = ["artist_mbid", "tag"]


def _artist_rows(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.explode_outer(F.from_json("payload", _ARTIST_META)).alias("a"),
        F.col("entity").alias("_source_entity"),
        F.col("bronze_loaded_at").alias("_bronze_loaded_at"),
    ).where(F.col("a").isNotNull())


def artists(bronze: DataFrame) -> DataFrame:
    """One row per artist with its MusicBrainz attributes (latest load wins at MERGE)."""
    a = F.col("a")
    return _artist_rows(bronze).select(
        a["artist_mbid"].alias("artist_mbid"),
        a["name"].alias("artist_name"),
        a["type"].alias("artist_type"),
        a["area"].alias("area"),
        a["begin_year"].alias("begin_year"),
        a["end_year"].alias("end_year"),
        a["gender"].alias("gender"),
        a["rels"]["wikidata"].alias("wikidata_url"),
        "_source_entity",
        "_bronze_loaded_at",
    )


def artist_tags(bronze: DataFrame) -> DataFrame:
    """One row per artist per tag. `is_genre` marks tags MusicBrainz recognises as genres.

    Tags are normalised (trimmed, lower-cased), so variants like "K-Pop" and "k-pop " become
    one tag; their votes are added together.
    """
    return (
        _artist_rows(bronze)
        .select(
            F.col("a.artist_mbid").alias("artist_mbid"),
            F.explode_outer("a.tag.artist").alias("t"),
            "_source_entity",
            "_bronze_loaded_at",
        )
        .where(F.col("t").isNotNull())
        .withColumn("tag", F.lower(F.trim(F.col("t.tag"))))
        .groupBy("artist_mbid", "tag", "_source_entity", "_bronze_loaded_at")
        .agg(
            F.sum("t.count").alias("tag_votes"),
            F.max("t.genre_mbid").alias("genre_mbid"),
        )
        .withColumn("is_genre", F.col("genre_mbid").isNotNull())
    )
