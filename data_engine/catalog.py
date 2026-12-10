"""Hive-compatible catalog over the lake: external tables registered in the embedded
(Derby) Hive metastore, pointing at Silver/Gold Parquet. Dropping a table never
deletes data (EXTERNAL / LOCATION tables)."""
from __future__ import annotations

import re

from pyspark.sql import SparkSession

from config.logging_config import get_logger
from data_engine.lake import LakeFS, lake_paths

log = get_logger(__name__)
DB = "gridwise"
GOLD_TABLES = ("meter_hourly", "meter_daily", "meter_summary", "meter_monthly", "peak_summary",
               "load_profiles", "portfolio_hourly", "group_hourly", "group_daily", "anomaly_alerts",
               "forecast_features")
_SAFE = re.compile(r"^[A-Za-z0-9_=:/.\-]+$")


def register_tables(spark: SparkSession, dataset_id: str) -> list[str]:
    paths = lake_paths()
    fs = LakeFS(spark, paths.root)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    created = []
    targets = {"silver_readings": paths.silver_readings(dataset_id)}
    targets.update({t: paths.gold(dataset_id, t) for t in GOLD_TABLES})
    for name, loc in targets.items():
        if not fs.exists(loc):
            continue
        if not _SAFE.match(loc):  # locations are generated, but never interpolate unchecked text
            raise ValueError(f"unsafe location {loc}")
        spark.sql(f"DROP TABLE IF EXISTS {DB}.{name}")
        spark.sql(f"CREATE TABLE {DB}.{name} USING PARQUET LOCATION '{loc}'")
        if name in ("silver_readings", "meter_hourly"):
            spark.sql(f"MSCK REPAIR TABLE {DB}.{name}")  # register year/month partitions
        created.append(f"{DB}.{name}")
    log.info("catalog registered", extra={"tables": created})
    return created


SAMPLE_QUERIES = {
    "top_meters_by_energy": f"""
        SELECT meter_id, ROUND(total_energy_kwh/1000, 1) AS total_mwh, ROUND(peak_kw, 1) AS peak_kw,
               ROUND(load_factor, 3) AS load_factor
        FROM {DB}.meter_summary ORDER BY total_energy_kwh DESC LIMIT 10""",
    "monthly_portfolio_energy": f"""
        SELECT year(hour_start) AS year, month(hour_start) AS month,
               ROUND(SUM(energy_kwh)/1000, 1) AS energy_mwh, ROUND(MAX(avg_kw), 1) AS peak_hourly_kw
        FROM {DB}.portfolio_hourly GROUP BY 1, 2 ORDER BY 1, 2""",
    "weekday_vs_weekend": f"""
        SELECT CASE WHEN is_holiday THEN 'holiday' WHEN is_weekend THEN 'weekend' ELSE 'weekday' END AS day_type,
               ROUND(AVG(energy_kwh), 1) AS mean_daily_kwh, ROUND(AVG(load_factor), 3) AS mean_load_factor,
               COUNT(*) AS meter_days
        FROM {DB}.meter_daily GROUP BY 1 ORDER BY 1""",
    "partition_pruned_month": f"""
        SELECT meter_id, ROUND(SUM(energy_kwh), 1) AS kwh
        FROM {DB}.silver_readings WHERE year = 2014 AND month = 1 AND is_analysable
        GROUP BY meter_id ORDER BY kwh DESC LIMIT 5""",
    "rank_within_group": f"""
        SELECT meter_id, year, month, ROUND(energy_kwh, 0) AS kwh,
               RANK() OVER (PARTITION BY year, month ORDER BY energy_kwh DESC) AS rank_in_month
        FROM {DB}.meter_monthly WHERE year = 2014 AND month = 12
        ORDER BY rank_in_month LIMIT 5""",
}


def run_sample_queries(spark: SparkSession, dataset_id: str) -> dict:
    """Execute the viva sample queries against the Hive catalog; store results + plans."""
    from data_engine.benchmarks.bench import explain_string
    from data_engine.registry import now_iso
    from data_engine.serving import write_json
    import time as _t

    register_tables(spark, dataset_id)
    out = []
    for name, sql in SAMPLE_QUERIES.items():
        df = spark.sql(sql)
        t = _t.perf_counter()
        rows = [r.asDict() for r in df.limit(50).collect()]  # bounded result sets
        out.append({"name": name, "sql": " ".join(sql.split()), "seconds": round(_t.perf_counter() - t, 3),
                    "rows": rows, "plan": explain_string(df, "simple")})
    tables = [{"table": r["tableName"], "database": r["namespace"]} for r in spark.sql(f"SHOW TABLES IN {DB}").collect()]
    write_json(dataset_id, "sql_samples.json", {"generated_at": now_iso(), "catalog": spark.conf.get("spark.sql.catalogImplementation"),
                                                "tables": tables, "queries": out})
    return {"queries": len(out), "tables": len(tables)}
