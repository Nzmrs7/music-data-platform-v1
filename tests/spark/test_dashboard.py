"""Runs every dashboard dataset query against the gold tables built from test data, and checks
each widget only uses columns its dataset returns. Catches broken SQL before Databricks does.
"""

import json
import re
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from tests.spark.test_gold_models import gold  # noqa: E402, F401  (shared fixture)

DASHBOARD = Path(__file__).resolve().parents[2] / "dashboards" / "music_listening.lvdash.json"


def load():
    return json.loads(DASHBOARD.read_text(encoding="utf-8"))


def run(dataset):
    sql = "".join(dataset["queryLines"]).replace("music.gold.", "spark_catalog.gold.")
    return SparkSession.getActiveSession().sql(sql)


@pytest.mark.parametrize("dataset", load()["datasets"], ids=lambda d: d["name"])
def test_dataset_query_runs(gold, dataset):  # noqa: F811
    run(dataset).collect()


def test_widgets_use_existing_columns(gold):  # noqa: F811
    dashboard = load()
    columns = {d["name"]: set(run(d).columns) for d in dashboard["datasets"]}
    for item in dashboard["pages"][0]["layout"]:
        for q in item["widget"].get("queries", []):
            used = {
                ref
                for f in q["query"]["fields"]
                for ref in re.findall(r"`([^`]+)`", f["expression"])
            }
            missing = used - columns[q["query"]["datasetName"]]
            assert not missing, f"{item['widget']['name']}: {missing}"


def test_top_artists_dataset_is_ranked(gold):  # noqa: F811
    top = next(d for d in load()["datasets"] if d["name"] == "top_artists")
    rows = run(top).collect()
    assert [r.rank for r in rows] == sorted(r.rank for r in rows)
    # Test data: Radiohead rose to #1, BTS fell to #2, RM, Youjeen is new this week.
    assert [(r.artist_name, r.movement) for r in rows] == [
        ("Radiohead", "▲ 1"),
        ("BTS", "▼ 1"),
        ("RM, Youjeen", "NEW"),
    ]
