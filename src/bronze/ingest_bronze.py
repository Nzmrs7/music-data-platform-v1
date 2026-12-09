# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bronze: raw ListenBrainz files → Delta tables
# MAGIC
# MAGIC Reads the JSON files the extractor uploaded to `/Volumes/<catalog>/raw/landing/<entity>/`
# MAGIC and appends them to one bronze Delta table per entity: `<catalog>.bronze.<entity>`.
# MAGIC
# MAGIC **Design**
# MAGIC - **Auto Loader** (`cloudFiles`) tracks which files it has already ingested in a checkpoint,
# MAGIC   so each file is loaded exactly once, however often this notebook runs.
# MAGIC - **`availableNow` trigger**: process everything new, then stop. Runs as a batch job.
# MAGIC - **Raw payload kept as a JSON string.** Payload shapes differ per entity and contain keys
# MAGIC   Delta can't use as column names (e.g. `"free streaming"` in artist metadata), so bronze
# MAGIC   doesn't infer a schema. Silver parses each entity with an explicit schema.
# MAGIC - **Lineage columns** on every row: run ID, extraction time, source file, ingest date.
# MAGIC - **Entities are discovered from the landing folders**, so a new entity in the extractor
# MAGIC   needs no change here.

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "music")
catalog = dbutils.widgets.get("catalog")

LANDING = f"/Volumes/{catalog}/raw/landing"
CHECKPOINTS = f"/Volumes/{catalog}/raw/checkpoints/bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.raw.checkpoints")

# COMMAND ----------

# The envelope the extractor writes around every API page (see extractor/writer.py).
ENVELOPE_SCHEMA = (
    "struct<_meta: struct<run_id: string, entity: string, page: int, extracted_at: string>>"
)


def landing_entities() -> list[str]:
    """Every entity folder in the landing volume (folders starting with _ or . are skipped)."""
    return sorted(
        f.name.rstrip("/")
        for f in dbutils.fs.ls(LANDING)
        if f.isDir() and not f.name.startswith(("_", "."))
    )


def to_bronze(raw: DataFrame) -> DataFrame:
    """One row per landed file: envelope metadata, raw payload, and file lineage."""
    meta = F.from_json("value", ENVELOPE_SCHEMA)["_meta"]
    return raw.select(
        meta["run_id"].alias("run_id"),
        meta["entity"].alias("entity"),
        meta["page"].alias("page"),
        F.to_timestamp(meta["extracted_at"]).alias("extracted_at"),
        F.get_json_object("value", "$.payload").alias("payload"),
        F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.file_modification_time").alias("source_modified_at"),
        F.to_date(
            F.regexp_extract("_metadata.file_path", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)
        ).alias("ingest_date"),
        F.current_timestamp().alias("bronze_loaded_at"),
    )


def ingest(entity: str) -> int:
    """Load any new files for one entity; returns the number of files ingested."""
    table = f"{catalog}.bronze.{entity}"
    before = spark.table(table).count() if spark.catalog.tableExists(table) else 0
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", "true")  # one row per file, not per line
        .load(f"{LANDING}/{entity}")
    )
    query = (
        to_bronze(raw)
        .writeStream.option("checkpointLocation", f"{CHECKPOINTS}/{entity}")
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()
    return spark.table(table).count() - before


# COMMAND ----------

entities = landing_entities()
print(f"Entities found in {LANDING}: {', '.join(entities)}")

summary = []
for entity in entities:
    files = ingest(entity)
    summary.append((entity, files))
    print(f"  {entity:<28} {files} new file(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC Every bronze row must have parsed envelope metadata and a payload. A row without
# MAGIC them means a file wasn't written by the extractor (or was corrupted), so the run
# MAGIC fails loudly instead of passing bad data on to silver.

# COMMAND ----------

problems = []
for entity, _ in summary:
    table = f"{catalog}.bronze.{entity}"
    bad = spark.table(table).where("run_id IS NULL OR payload IS NULL").count()
    total = spark.table(table).count()
    print(f"  {table:<40} rows={total:<6} invalid={bad}")
    if bad:
        problems.append(f"{table}: {bad} row(s) without envelope metadata or payload")

if problems:
    raise ValueError("Bronze data-quality check failed:\n" + "\n".join(problems))
print("Bronze checks passed.")
