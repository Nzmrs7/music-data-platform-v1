# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: star schema and marts
# MAGIC
# MAGIC Builds `<catalog>.gold` from silver. The SQL for every model lives in `gold_models.py`
# MAGIC next to this notebook (tested locally end to end); this notebook runs it in order.
# MAGIC
# MAGIC - **Dimensions:** `dim_date`, `dim_artist`, `dim_genre`, plus `bridge_artist_genre`
# MAGIC - **Facts:** `fact_chart_entry`, `fact_daily_listens`, `fact_era_listens`,
# MAGIC   `fact_artist_weekday_listens`, `fact_artist_country_listens`
# MAGIC - **Marts (views):** `mart_latest_top_artists`, `mart_genre_share`,
# MAGIC   `mart_weekday_pattern`, `mart_decade_listens`
# MAGIC
# MAGIC Gold is **rebuilt in full** each run with `CREATE OR REPLACE`: it's small, and a full
# MAGIC rebuild is always consistent with silver. Delta keeps the previous versions, so earlier
# MAGIC builds stay queryable with time travel.

# COMMAND ----------

import gold_models as gm

dbutils.widgets.text("catalog", "music")
catalog = dbutils.widgets.get("catalog")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")

# COMMAND ----------

for model in gm.models(catalog):
    target = f"{catalog}.gold.{model.name}"
    spark.sql(f"CREATE OR REPLACE {model.kind.upper()} {target} AS {model.sql}")
    if model.kind == "table":
        print(f"  {model.name:<30} table  rows={spark.table(target).count()}")
    else:
        print(f"  {model.name:<30} view")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC - Every dimension key is unique.
# MAGIC - Every fact (and bridge) key has a matching dimension row (referential integrity).
# MAGIC
# MAGIC Either failure stops the run, so broken joins never reach a dashboard.

# COMMAND ----------

problems = []
for dim, key in gm.DIMENSION_KEYS.items():
    df = spark.table(f"{catalog}.gold.{dim}")
    duplicates = df.count() - df.select(key).distinct().count()
    print(f"  {dim:<30} unique {key}: {'ok' if not duplicates else f'{duplicates} duplicate(s)'}")
    if duplicates:
        problems.append(f"{dim}.{key}: {duplicates} duplicate(s)")

for fact, fk, dim, pk in gm.FOREIGN_KEYS:
    f = spark.table(f"{catalog}.gold.{fact}")
    d = spark.table(f"{catalog}.gold.{dim}")
    orphans = f.join(d, f[fk] == d[pk], "left_anti").count()
    label = f"{fact}.{fk} → {dim}"
    print(f"  {label:<62} {'ok' if not orphans else f'{orphans} orphan(s)'}")
    if orphans:
        problems.append(f"{label}: {orphans} row(s) without a match")

if problems:
    raise ValueError("Gold integrity check failed:\n" + "\n".join(problems))
print("\nGold checks passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preview: this week's top artists

# COMMAND ----------

display(spark.table(f"{catalog}.gold.mart_latest_top_artists").orderBy("rank").limit(20))
