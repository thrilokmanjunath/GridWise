"""Serving mart: Spark exports bounded Gold tables (and the JSON reports) from the lake
to a local directory that the API reads. The lake (HDFS) stays the system of record;
the API never runs Spark inside a request."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

from pyspark.sql import SparkSession

from config.logging_config import get_logger
from config.settings import get_settings
from data_engine.lake import LakeFS, lake_paths

log = get_logger(__name__)

EXPORTS = {  # table -> partition column (None = single small file)
    "meter_hourly": "meter_id",
    "meter_daily": None,
    "meter_summary": None,
    "meter_monthly": None,
    "peak_summary": None,
    "load_profiles": None,
    "portfolio_hourly": None,
    "group_hourly": None,
    "group_daily": None,
}


def serving_dir(dataset_id: str) -> Path:
    return get_settings().serving_dir / dataset_id


def export_tables(spark: SparkSession, dataset_id: str, tables: dict[str, str | None] | None = None) -> dict:
    paths = lake_paths()
    fs = LakeFS(spark, paths.root)
    out = serving_dir(dataset_id)
    out.mkdir(parents=True, exist_ok=True)
    exported = {}
    for table, part in (tables or EXPORTS).items():
        src = paths.gold(dataset_id, table)
        if not fs.exists(src):
            continue
        df = spark.read.parquet(src)
        dest = out / table
        if dest.exists():
            shutil.rmtree(dest)
        if part:
            df.repartition(part).write.partitionBy(part).parquet("file://" + str(dest))
        else:
            df.coalesce(1).write.parquet("file://" + str(dest))
        exported[table] = str(dest)
    for name, src in (("quality_report.json", f"{paths.silver_quality(dataset_id)}/quality_report.json"),
                      ("gold_meta.json", f"{paths.gold(dataset_id, '_meta')}/gold_meta.json")):
        if fs.exists(src):
            (out / name).write_text(fs.read_text(src))
    log.info("serving export complete", extra={"dataset_id": dataset_id, "tables": list(exported)})
    return exported


def write_json(dataset_id: str, name: str, payload: dict | list) -> Path:
    p = serving_dir(dataset_id) / name
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2, default=str))
    tmp.replace(p)  # atomic: the API never reads a half-written file
    return p
