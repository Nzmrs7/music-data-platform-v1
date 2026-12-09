# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: parse, clean and de-duplicate bronze
# MAGIC
# MAGIC Turns the raw JSON in `<catalog>.bronze.*` into typed silver tables in `<catalog>.silver`.
# MAGIC The parsing logic lives in `silver_transforms.py` next to this notebook (unit-tested
# MAGIC locally); this notebook handles the loading.
# MAGIC
# MAGIC **How each table is loaded**
# MAGIC 1. **Incremental read:** only bronze rows loaded after the newest one this silver table
# MAGIC    already contains, tracked per source entity via `_bronze_loaded_at`.
# MAGIC 2. **Transform** with an explicit schema (no inference).
# MAGIC 3. **De-duplicate** within the batch: one row per natural key, newest snapshot wins.
# MAGIC 4. **MERGE** on the natural key: new keys are inserted, existing keys are updated only if
# MAGIC    the incoming row is newer. Rerunning never creates duplicates.
# MAGIC 5. **Checks:** no null or duplicate keys (fails the run), plus data-quality flags reported.

# COMMAND ----------

import silver_transforms as st
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "music")
catalog = dbutils.widgets.get("catalog")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.silver")

SNAPSHOT_ORDER = ["snapshot_updated_at", "_bronze_loaded_at"]
LOAD_ORDER = ["_bronze_loaded_at"]

# target table -> (source bronze entities, transform, natural key, "newer" ordering)
TABLES = {
    "chart_entries": (list(st.CHARTS), st.chart_entries, st.CHART_ENTRY_KEYS, SNAPSHOT_ORDER),
    "daily_listens": (
        ["listening_activity"],
        lambda b, _: st.daily_listens(b),
        st.DAILY_LISTEN_KEYS,
        SNAPSHOT_ORDER,
    ),
    "era_listens": (
        ["era_activity"],
        lambda b, _: st.era_listens(b),
        st.ERA_LISTEN_KEYS,
        SNAPSHOT_ORDER,
    ),
    "artist_weekday_listens": (
        ["artist_evolution_activity"],
        lambda b, _: st.artist_weekday_listens(b),
        st.ARTIST_TIME_KEYS,
        SNAPSHOT_ORDER,
    ),
    "artist_country_listens": (
        ["artist_map"],
        lambda b, _: st.artist_country_listens(b),
        st.ARTIST_COUNTRY_KEYS,
        SNAPSHOT_ORDER,
    ),
    "artists": (["artists"], lambda b, _: st.artists(b), st.ARTIST_KEYS, LOAD_ORDER),
    "artist_tags": (["artists"], lambda b, _: st.artist_tags(b), st.ARTIST_TAG_KEYS, LOAD_ORDER),
}

# COMMAND ----------


def new_bronze_rows(entity: str, target: str) -> DataFrame | None:
    """Bronze rows for `entity` that `target` hasn't seen yet (None if bronze table is missing)."""
    bronze_table = f"{catalog}.bronze.{entity}"
    if not spark.catalog.tableExists(bronze_table):
        return None
    rows = spark.table(bronze_table)
    if spark.catalog.tableExists(target):
        seen_up_to = (
            spark.table(target)
            .where(F.col("_source_entity") == entity)
            .agg(F.max("_bronze_loaded_at"))
            .first()[0]
        )
        if seen_up_to is not None:
            rows = rows.where(F.col("bronze_loaded_at") > F.lit(seen_up_to))
    return rows


def is_newer(order_by: list[str]) -> str:
    """SQL condition: source row sorts after target row on `order_by` (lexicographically)."""
    first, *rest = order_by
    if not rest:
        return f"s.{first} >= t.{first}"
    return f"s.{first} > t.{first} OR (s.{first} = t.{first} AND ({is_newer(rest)}))"


def upsert(target: str, rows: DataFrame, keys: list[str], order_by: list[str]) -> tuple[int, int]:
    """MERGE rows into target on its natural key.

    Returns (rows merged, rows dropped because a key column was null).
    """
    total = rows.count()
    valid = rows.dropna(subset=keys)
    dropped = total - valid.count()
    batch = st.latest_per_key(valid, keys, order_by)
    merged = batch.count()
    if merged == 0:
        return 0, dropped

    if not spark.catalog.tableExists(target):
        batch.write.saveAsTable(target)
        return merged, dropped

    view = "silver_batch_" + target.split(".")[-1]
    batch.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {target} AS t
        USING {view} AS s
        ON {on}
        WHEN MATCHED AND ({is_newer(order_by)}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return merged, dropped


# COMMAND ----------

for name, (entities, transform, keys, order_by) in TABLES.items():
    target = f"{catalog}.silver.{name}"
    batches = []
    for entity in entities:
        bronze_rows = new_bronze_rows(entity, target)
        if bronze_rows is not None:
            batches.append(transform(bronze_rows, entity))
    if not batches:
        print(f"  {name:<26} no bronze source yet")
        continue
    combined = batches[0]
    for b in batches[1:]:
        combined = combined.unionByName(b)
    merged, dropped = upsert(target, combined, keys, order_by)
    note = f"  ({dropped} dropped: null key)" if dropped else ""
    print(f"  {name:<26} merged={merged}{note}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC Keys must be complete and unique in every silver table; otherwise the run fails.
# MAGIC Known source issues are kept (flagged) and reported here rather than silently dropped.

# COMMAND ----------

problems = []
for name, (_, _, keys, _) in TABLES.items():
    table = f"{catalog}.silver.{name}"
    if not spark.catalog.tableExists(table):
        continue
    df = spark.table(table)
    null_keys = df.where(" OR ".join(f"{k} IS NULL" for k in keys)).count()
    dup_keys = df.groupBy(*keys).count().where("count > 1").count()
    print(f"  {table:<42} rows={df.count():<7} null_keys={null_keys} duplicate_keys={dup_keys}")
    if null_keys or dup_keys:
        problems.append(f"{table}: {null_keys} null key(s), {dup_keys} duplicate key(s)")

if problems:
    raise ValueError("Silver data-quality check failed:\n" + "\n".join(problems))
print("Silver key checks passed.\n")


def report(label: str, table: str, condition: str) -> None:
    if spark.catalog.tableExists(f"{catalog}.silver.{table}"):
        n = spark.table(f"{catalog}.silver.{table}").where(condition).count()
        print(f"  {label:<48} {n}")


print("Data-quality flags (kept, not dropped):")
report("era_listens with future release years", "era_listens", "is_future_year")
report("daily_listens still provisional", "daily_listens", "is_provisional")
report("chart_entries without an item MBID", "chart_entries", "item_mbid IS NULL")
report(
    "artist_weekday_listens merged from >1 spelling", "artist_weekday_listens", "name_variants > 1"
)
