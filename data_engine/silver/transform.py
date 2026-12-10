"""Silver layer: Bronze file -> validated, typed, long-format readings.

Steps (all Spark DataFrame operations, nothing collected to the driver except
small per-meter / per-reason summaries):

1. Distributed CSV read with an explicit (string) schema.
2. Unpivot wide meter columns to long rows (meter_id, interval_end, raw value).
3. Type enforcement: timestamp -> TIMESTAMP (wall clock, session TZ UTC), decimal-comma string -> DOUBLE.
4. Record-level validation with reason codes; invalid rows go to ``silver/rejected``.
5. Duplicate detection (identical duplicates collapse to one; conflicting duplicates
   are all rejected).
6. Activity window per meter (first/last non-zero reading) -> quality flags for
   pre-commissioning / post-decommissioning zeros (kept, flagged, excluded from KPIs).
7. DST-transition flags, missing-interval detection, data-quality report.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from config.logging_config import get_logger
from config.settings import get_settings
from data_engine.lake import LakeFS, lake_paths
from data_engine.registry import Registry, now_iso
from data_engine.transformations.calendar import dst_transition_days

log = get_logger(__name__)

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
METER_ID_PATTERN = r"^[A-Za-z0-9_\-]{1,64}$"

SILVER_COLUMNS = ["meter_id", "interval_start", "interval_end", "date", "hour", "demand_kw",
                  "energy_kwh", "quality_flag", "is_analysable", "demand_reliable", "year", "month"]


@dataclass
class SilverResult:
    dataset_id: str
    report: dict
    readings_path: str
    rejected_path: str


def read_source(spark: SparkSession, path: str, source_format: str,
                columns: list[str]) -> tuple[DataFrame, DataFrame | None]:
    """Return (long frame with string columns ts_raw, meter_id, raw_value; wide frame
    for the UCI layout or None)."""
    if source_format == "uci_wide":
        meter_cols = columns[1:]
        schema = T.StructType([T.StructField("ts_raw", T.StringType(), True)] +
                              [T.StructField(m, T.StringType(), True) for m in meter_cols])
        wide = (spark.read.option("sep", ";").option("header", True).option("quote", '"')
                .option("mode", "PERMISSIVE").schema(schema).csv(path))
        long = wide.unpivot(ids=["ts_raw"], values=meter_cols, variableColumnName="meter_id",
                            valueColumnName="raw_value")
        return long, wide
    if source_format == "long_csv":
        schema = T.StructType([T.StructField(c, T.StringType(), True) for c in columns])
        df = spark.read.option("header", True).schema(schema).csv(path)
        return df.select(F.col("timestamp").alias("ts_raw"), F.col("meter_id"),
                         F.col("demand_kw").alias("raw_value")), None
    if source_format == "long_parquet":
        df = spark.read.parquet(path)
        return df.select(F.col("timestamp").cast("string").alias("ts_raw"),
                         F.col("meter_id").cast("string"),
                         F.col("demand_kw").cast("string").alias("raw_value")), None
    raise ValueError(f"unsupported source format {source_format}")


def classify(long: DataFrame, interval_minutes: int) -> DataFrame:
    """Parse and attach a reject_reason (NULL when the record is valid)."""
    ts = F.expr(f"try_to_timestamp(trim(ts_raw), '{TS_FORMAT}')")
    ts_short = F.expr("try_to_timestamp(trim(ts_raw), 'yyyy-MM-dd HH:mm')")
    value = F.expr("try_cast(regexp_replace(trim(raw_value), ',', '.') AS DOUBLE)")
    df = (long.withColumn("meter_id", F.trim("meter_id"))
          .withColumn("interval_end", F.coalesce(ts, ts_short))
          .withColumn("demand_kw", value))
    on_grid = ((F.minute("interval_end") % interval_minutes == 0) & (F.second("interval_end") == 0))
    reason = (F.when(F.col("interval_end").isNull(), F.lit("invalid_timestamp"))
              .when(F.col("meter_id").isNull() | ~F.col("meter_id").rlike(METER_ID_PATTERN), F.lit("invalid_meter_id"))
              .when(F.col("raw_value").isNull() | (F.trim("raw_value") == ""), F.lit("missing_value"))
              .when(F.col("demand_kw").isNull(), F.lit("invalid_value"))
              .when(F.isnan("demand_kw"), F.lit("invalid_value"))
              .when(F.col("demand_kw") < 0, F.lit("negative_demand"))
              .when(~on_grid, F.lit("off_grid_timestamp")))
    return df.withColumn("reject_reason", reason)


def mark_duplicates(df: DataFrame) -> DataFrame:
    """Identical duplicates: keep one, reject the rest as 'duplicate'.
    Conflicting duplicates (same meter+timestamp, different values): reject all."""
    key = Window.partitionBy("meter_id", "interval_end")
    ordered = key.orderBy(F.col("demand_kw").asc_nulls_last())
    valid = df.filter(F.col("reject_reason").isNull())
    flagged = (valid
               .withColumn("_n", F.count(F.lit(1)).over(key))
               .withColumn("_nvals", F.size(F.collect_set("demand_kw").over(key)))
               .withColumn("_rn", F.row_number().over(ordered))
               .withColumn("reject_reason",
                           F.when((F.col("_n") > 1) & (F.col("_nvals") > 1), F.lit("conflicting_duplicate"))
                           .when((F.col("_n") > 1) & (F.col("_rn") > 1), F.lit("duplicate")))
               .drop("_n", "_nvals", "_rn"))
    return flagged.unionByName(df.filter(F.col("reject_reason").isNotNull()))


def build_silver(spark: SparkSession, registry: Registry, dataset_id: str) -> SilverResult:
    settings = get_settings()
    t0 = time.perf_counter()
    ds = registry.get_dataset(dataset_id)
    if ds is None or not ds.get("bronze_path"):
        raise RuntimeError(f"dataset {dataset_id} has not been ingested into Bronze")
    paths = lake_paths()
    fs = LakeFS(spark, paths.root)
    schema = ds["schema"]
    columns = [f["name"] for f in schema["fields"]] if ds["source_format"] != "uci_wide" else \
        ["ts_raw"] + [f["name"] for f in schema["fields"][1:]]
    if ds["source_format"] == "long_csv":
        columns = _long_csv_columns(spark, ds["bronze_path"])
    interval = settings.interval_minutes

    long, wide = read_source(spark, ds["bronze_path"], ds["source_format"], columns)
    classified = classify(long, interval)
    # Duplicates. In the wide UCI layout meter columns are unique (checked at upload), so
    # a duplicate (meter, timestamp) can only come from a repeated timestamp ROW. Checking
    # 140k wide rows avoids shuffling ~52M long rows through a window; the generic
    # long-level check runs only if repeated rows exist (and always for long formats).
    dup_rows = 0
    if wide is not None:
        dup_rows = wide.groupBy("ts_raw").count().filter("count > 1").count()
    if wide is None or dup_rows > 0:
        classified = mark_duplicates(classified)
    # Reused by several outputs below -> persist once instead of re-reading the CSV.
    classified = classified.persist(StorageLevel.MEMORY_AND_DISK)

    rejected = classified.filter(F.col("reject_reason").isNotNull())
    valid = classified.filter(F.col("reject_reason").isNull()).drop("reject_reason", "ts_raw", "raw_value")

    # ---- activity window per meter (small: one row per meter) -> broadcast join
    activity = (valid.groupBy("meter_id")
                .agg(F.min(F.when(F.col("demand_kw") > 0, F.col("interval_end"))).alias("first_active"),
                     F.max(F.when(F.col("demand_kw") > 0, F.col("interval_end"))).alias("last_active"),
                     F.min("interval_end").alias("first_ts"), F.max("interval_end").alias("last_ts"),
                     F.count(F.lit(1)).alias("n_readings")))
    years = _year_range(valid)
    dst = dst_transition_days(years)
    dst_dates = [d["date"] for d in dst]

    step = F.expr(f"INTERVAL {interval} MINUTES")
    silver = (valid.join(F.broadcast(activity.select("meter_id", "first_active", "last_active")), "meter_id", "left")
              .withColumn("interval_start", F.col("interval_end") - step)
              .withColumn("date", F.to_date("interval_start"))
              .withColumn("hour", F.hour("interval_start"))
              .withColumn("energy_kwh", F.col("demand_kw") * F.lit(interval / 60.0))
              .withColumn("quality_flag",
                          F.when(F.col("first_active").isNull(), F.lit("never_active"))
                          .when(F.col("interval_end") < F.col("first_active"), F.lit("pre_commissioning"))
                          .when(F.col("interval_end") > F.col("last_active"), F.lit("post_decommissioning"))
                          .when(F.col("date").isin(dst_dates) & (F.col("hour") == 1), F.lit("dst_transition_hour"))
                          .when(F.col("demand_kw") == 0, F.lit("zero_reading"))
                          .otherwise(F.lit("ok")))
              # Energy is usable for every reading inside the active window. Demand (kW) is not
              # reliable in the DST-transition hour (spring: mostly artefact zeros; autumn: two
              # hours of consumption folded into one) -> excluded from peak/baseload/ML targets.
              .withColumn("is_analysable", F.col("quality_flag").isin("ok", "zero_reading", "dst_transition_hour"))
              .withColumn("demand_reliable", F.col("quality_flag").isin("ok", "zero_reading"))
              .withColumn("year", F.year("interval_start"))
              .withColumn("month", F.month("interval_start"))
              .select(*SILVER_COLUMNS))

    readings_path = paths.silver_readings(dataset_id)
    rejected_path = paths.silver_rejected(dataset_id)
    # year/month partitioning: 12 x n_years directories; sorted within partitions by meter/time
    (silver.repartition("year", "month").sortWithinPartitions("meter_id", "interval_start")
     .write.mode("overwrite").partitionBy("year", "month").parquet(readings_path))
    (rejected.select("ts_raw", "meter_id", "raw_value", "reject_reason")
     .withColumn("dataset_id", F.lit(dataset_id))
     .coalesce(1).write.mode("overwrite").parquet(rejected_path))

    report = quality_report(spark, dataset_id, ds, classified, readings_path, activity, interval, dst)
    classified.unpersist()
    report["duration_seconds"] = round(time.perf_counter() - t0, 2)
    fs.write_text(f"{paths.silver_quality(dataset_id)}/quality_report.json", json.dumps(report, indent=2, default=str))
    registry.update_dataset(dataset_id, status="silver_ready")
    log.info("silver complete", extra={"dataset_id": dataset_id, "valid": report["valid_readings"],
                                       "rejected": report["rejected_readings"]})
    return SilverResult(dataset_id, report, readings_path, rejected_path)


def quality_report(spark: SparkSession, dataset_id: str, ds: dict, classified: DataFrame,
                   readings_path: str, activity: DataFrame, interval: int, dst: list[dict]) -> dict:
    by_reason = {r["reject_reason"] or "valid": int(r["n"]) for r in
                 classified.groupBy("reject_reason").agg(F.count(F.lit(1)).alias("n")).collect()}
    total = sum(by_reason.values())
    valid_n = by_reason.pop("valid", 0)
    silver = spark.read.parquet(readings_path)
    flags = {r["quality_flag"]: int(r["n"]) for r in
             silver.groupBy("quality_flag").agg(F.count(F.lit(1)).alias("n")).collect()}

    # Missing intervals inside each meter's active window (expected grid vs present readings)
    act = (silver.filter("is_analysable").groupBy("meter_id")
           .agg(F.min("interval_end").alias("t0"), F.max("interval_end").alias("t1"),
                F.countDistinct("interval_end").alias("present")))
    act = act.withColumn("expected", ((F.unix_timestamp("t1") - F.unix_timestamp("t0")) / (interval * 60) + 1).cast("long"))
    act = act.withColumn("missing", F.col("expected") - F.col("present"))
    miss = act.agg(F.sum("missing").alias("missing"), F.sum("expected").alias("expected"),
                   F.count(F.lit(1)).alias("meters"),
                   F.sum(F.when(F.col("missing") > 0, 1).otherwise(0)).alias("meters_with_gaps")).first()
    worst = [r.asDict() for r in act.orderBy(F.desc("missing")).limit(10).collect() if r["missing"] > 0]

    meters = activity.agg(F.count(F.lit(1)).alias("n"),
                          F.sum(F.when(F.col("first_active").isNull(), 1).otherwise(0)).alias("never_active")).first()
    late_start = activity.filter(F.col("first_active") > F.col("first_ts") + F.expr("INTERVAL 1 DAY")).count()
    early_end = activity.filter(F.col("last_active") < F.col("last_ts") - F.expr("INTERVAL 1 DAY")).count()

    dst_analysis = dst_zero_analysis(silver, dst)

    warnings = []
    if meters["never_active"]:
        warnings.append(f"{meters['never_active']} meter(s) report only zeros; excluded from analytics")
    if late_start:
        warnings.append(f"{late_start} meter(s) start with >1 day of zeros (treated as pre-commissioning, not consumption)")
    if early_end:
        warnings.append(f"{early_end} meter(s) end with >1 day of zeros (treated as post-decommissioning)")
    if flags.get("zero_reading"):
        warnings.append(f"{flags['zero_reading']} zero readings inside active windows kept (could be outages or no load)")
    if miss["missing"]:
        warnings.append(f"{miss['missing']} missing intervals inside active windows")

    span = silver.agg(F.min("interval_end").alias("first"), F.max("interval_end").alias("last")).first()
    return {
        "dataset_id": dataset_id,
        "generated_at": now_iso(),
        "source_filename": ds["source_filename"],
        "source_format": ds["source_format"],
        "original_records": ds.get("record_count"),
        "original_records_unit": "source rows",
        "long_readings_total": total,
        "valid_readings": valid_n,
        "invalid_readings": sum(v for k, v in by_reason.items() if k not in ("duplicate", "conflicting_duplicate")),
        "duplicate_readings": by_reason.get("duplicate", 0) + by_reason.get("conflicting_duplicate", 0),
        "rejected_readings": sum(by_reason.values()),
        "rejected_by_reason": by_reason,
        "quality_flags": flags,
        "analysable_readings": sum(v for k, v in flags.items() if k in ("ok", "zero_reading", "dst_transition_hour")),
        "meters_total": int(meters["n"]),
        "meters_never_active": int(meters["never_active"]),
        "meters_late_start": late_start,
        "meters_early_end": early_end,
        "missing_intervals": int(miss["missing"] or 0),
        "expected_intervals": int(miss["expected"] or 0),
        "meters_with_gaps": int(miss["meters_with_gaps"] or 0),
        "worst_gap_meters": worst,
        "interval_minutes": interval,
        "first_interval_end": span["first"],
        "last_interval_end": span["last"],
        "timestamp_convention": "source timestamps label the END of each interval; stored as local wall-clock values (Spark TIMESTAMP, session TZ UTC)",
        "unit_convention": "demand_kw = mean kW over interval; energy_kwh = demand_kw * interval_hours",
        "dst_analysis": dst_analysis,
        "warnings": warnings,
    }


def dst_zero_analysis(silver: DataFrame, dst: list[dict]) -> list[dict]:
    """Empirically test UCI's DST statement: compare the share of zero readings among
    active meters in local hour 01:00 on DST days with the same hour one week earlier."""
    rows = []
    for d in dst:
        ref = d["date"].toordinal() - 7
        from datetime import date as _date
        ref_date = _date.fromordinal(ref)
        stats = (silver.filter(F.col("quality_flag").isin("ok", "zero_reading", "dst_transition_hour"))
                 .filter(F.col("date").isin([d["date"], ref_date]) & (F.col("hour") == 1))
                 .groupBy("date").agg(F.avg(F.when(F.col("demand_kw") == 0, 1.0).otherwise(0.0)).alias("zero_share"),
                                      F.avg("demand_kw").alias("mean_kw"), F.count(F.lit(1)).alias("n"))
                 .collect())
        by = {r["date"]: r for r in stats}
        if d["date"] in by:
            rows.append({"date": d["date"], "kind": d["kind"],
                         "zero_share_dst_hour": round(by[d["date"]]["zero_share"], 4),
                         "zero_share_week_before": round(by[ref_date]["zero_share"], 4) if ref_date in by else None,
                         "mean_kw_dst_hour": round(by[d["date"]]["mean_kw"], 3),
                         "mean_kw_week_before": round(by[ref_date]["mean_kw"], 3) if ref_date in by else None})
    return rows


def _year_range(df: DataFrame) -> range:
    r = df.agg(F.min(F.year("interval_end")).alias("a"), F.max(F.year("interval_end")).alias("b")).first()
    if r["a"] is None:
        return range(2000, 2000)
    return range(int(r["a"]) - 1, int(r["b"]) + 1)


def _long_csv_columns(spark: SparkSession, path: str) -> list[str]:
    header = spark.read.text(path).limit(1).first()["value"]
    return [c.strip().strip('"').lower() for c in header.split(",")]
