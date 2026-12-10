"""Gold layer: reusable analytical datasets built from Silver with Spark.

Every table is written as Parquet under ``gold/dataset_id=<id>/<table>``.
Metric definitions (units are part of the column names):

* energy_kwh      - sum of interval energy (kWh)
* avg_kw          - energy_kwh / hours covered (kW)
* peak_kw         - maximum 15-minute mean demand (kW)
* baseload_kw     - 10th percentile of 15-minute demand in the window (kW)
* load_factor     - avg_kw / peak_kw (dimensionless, 0..1)
* cv_hourly       - std / mean of hourly mean demand (dimensionless)
* peak_hour_share - share of hours whose mean demand >= 90 % of the window's peak hourly demand

Only ``is_analysable`` readings (meter active, valid) are aggregated. Demand statistics
(peak, baseload, min, std) additionally exclude readings with ``demand_reliable = false``
(the DST-transition hour), while energy totals include them."""
from __future__ import annotations

import json
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.logging_config import get_logger
from config.settings import get_settings
from data_engine.lake import LakeFS, lake_paths
from data_engine.registry import Registry, now_iso
from data_engine.transformations.calendar import HOLIDAY_SOURCE, holiday_frame

log = get_logger(__name__)

BASELOAD_PERCENTILE = 0.10
PEAK_HOUR_THRESHOLD = 0.90
NIGHT_HOURS = (0, 1, 2, 3, 4)  # interval-start hours 00:00-04:59


def load_silver(spark: SparkSession, dataset_id: str) -> DataFrame:
    return spark.read.parquet(lake_paths().silver_readings(dataset_id))


def _reliable_kw():
    """15-min demand, NULL where the reading is not a reliable demand value (DST hour)."""
    return F.when(F.col("demand_reliable"), F.col("demand_kw"))


def build_meter_hourly(silver: DataFrame) -> DataFrame:
    return (silver.filter("is_analysable")
            .withColumn("hour_start", F.date_trunc("hour", "interval_start"))
            .groupBy("meter_id", "hour_start")
            .agg(F.sum("energy_kwh").alias("energy_kwh"),
                 F.max(_reliable_kw()).alias("peak_15min_kw"),
                 F.count(F.lit(1)).alias("n_intervals"),
                 F.max(F.when(~F.col("demand_reliable"), 1).otherwise(0)).cast("boolean").alias("dst_affected"))
            # mean kW over the hour = energy / covered hours (robust to a missing interval)
            .withColumn("avg_kw", F.col("energy_kwh") / (F.col("n_intervals") * F.lit(0.25)))
            .withColumn("date", F.to_date("hour_start"))
            .withColumn("hour", F.hour("hour_start"))
            .withColumn("year", F.year("hour_start")))


def build_meter_daily(spark: SparkSession, silver: DataFrame, holidays: DataFrame) -> DataFrame:
    night = F.col("hour").isin(*NIGHT_HOURS)
    daily = (silver.filter("is_analysable")
             .groupBy("meter_id", "date")
             .agg(F.sum("energy_kwh").alias("energy_kwh"),
                  F.max(_reliable_kw()).alias("peak_kw"),
                  F.max_by("interval_start", _reliable_kw()).alias("peak_time"),
                  F.min(_reliable_kw()).alias("min_kw"),
                  F.percentile_approx(_reliable_kw(), BASELOAD_PERCENTILE, 1000).alias("baseload_kw"),
                  F.stddev_pop(_reliable_kw()).alias("std_kw"),
                  F.sum(F.when(night, F.col("energy_kwh"))).alias("night_kwh"),
                  F.count(F.lit(1)).alias("n_intervals"),
                  F.sum(F.when(F.col("demand_kw") == 0, 1).otherwise(0)).alias("n_zero_intervals")))
    daily = (daily.withColumn("avg_kw", F.col("energy_kwh") / (F.col("n_intervals") * F.lit(0.25)))
             .withColumn("load_factor", F.when(F.col("peak_kw") > 0, F.col("avg_kw") / F.col("peak_kw")))
             .withColumn("day_of_week", F.dayofweek("date"))  # 1=Sunday .. 7=Saturday
             .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
             .withColumn("year", F.year("date"))
             .withColumn("month", F.month("date")))
    # Broadcast join with the (tiny) holiday calendar
    return (daily.join(F.broadcast(holidays), "date", "left")
            .withColumn("is_holiday", F.col("holiday_name").isNotNull()))


def build_meter_summary(spark: SparkSession, silver: DataFrame, hourly: DataFrame) -> DataFrame:
    """Whole-period KPIs per meter, expressed in Spark SQL to demonstrate SQL + window functions."""
    silver.filter("is_analysable").createOrReplaceTempView("v_silver")
    hourly.createOrReplaceTempView("v_hourly")
    return spark.sql(f"""
        WITH interval_stats AS (
            SELECT meter_id,
                   SUM(energy_kwh)                                AS total_energy_kwh,
                   MAX(IF(demand_reliable, demand_kw, NULL))      AS peak_kw,
                   MAX_BY(interval_start, IF(demand_reliable, demand_kw, NULL)) AS peak_time,
                   PERCENTILE_APPROX(IF(demand_reliable, demand_kw, NULL), {BASELOAD_PERCENTILE}, 1000) AS baseload_kw,
                   COUNT(*)                                       AS n_intervals,
                   MIN(interval_start)                            AS active_from,
                   MAX(interval_end)                              AS active_to,
                   SUM(CASE WHEN demand_kw = 0 THEN 1 ELSE 0 END) AS n_zero_intervals
            FROM v_silver GROUP BY meter_id
        ),
        hourly_stats AS (
            SELECT meter_id,
                   AVG(avg_kw)       AS mean_hourly_kw,
                   STDDEV_POP(avg_kw) AS std_hourly_kw,
                   MAX(avg_kw)       AS peak_hourly_kw
            FROM v_hourly WHERE NOT dst_affected GROUP BY meter_id
        ),
        peak_hours AS (
            SELECT h.meter_id,
                   AVG(CASE WHEN h.avg_kw >= {PEAK_HOUR_THRESHOLD} * s.peak_hourly_kw THEN 1.0 ELSE 0.0 END) AS peak_hour_share
            FROM v_hourly h JOIN hourly_stats s ON h.meter_id = s.meter_id
            WHERE NOT h.dst_affected
            GROUP BY h.meter_id
        )
        SELECT i.meter_id,
               i.total_energy_kwh,
               i.total_energy_kwh / (i.n_intervals * 0.25)          AS avg_kw,
               i.peak_kw, i.peak_time, i.baseload_kw,
               (i.total_energy_kwh / (i.n_intervals * 0.25)) / NULLIF(i.peak_kw, 0) AS load_factor,
               h.std_hourly_kw / NULLIF(h.mean_hourly_kw, 0)        AS cv_hourly,
               h.peak_hourly_kw,
               p.peak_hour_share,
               i.n_intervals, i.n_zero_intervals, i.active_from, i.active_to,
               RANK() OVER (ORDER BY i.total_energy_kwh DESC)       AS energy_rank
        FROM interval_stats i
        JOIN hourly_stats h ON i.meter_id = h.meter_id
        JOIN peak_hours  p ON i.meter_id = p.meter_id
    """)


def build_meter_monthly(daily: DataFrame) -> DataFrame:
    w = Window.partitionBy("meter_id").orderBy("year", "month")
    monthly = (daily.groupBy("meter_id", "year", "month")
               .agg(F.sum("energy_kwh").alias("energy_kwh"), F.max("peak_kw").alias("peak_kw"),
                    F.sum("n_intervals").alias("n_intervals"),
                    F.avg("baseload_kw").alias("mean_daily_baseload_kw")))
    return (monthly.withColumn("avg_kw", F.col("energy_kwh") / (F.col("n_intervals") * F.lit(0.25)))
            .withColumn("load_factor", F.try_divide(F.col("avg_kw"), F.col("peak_kw")))
            # month-over-month change via a window function (lag); NULL when previous month is 0
            .withColumn("energy_change_pct",
                        100 * (F.try_divide(F.col("energy_kwh"), F.lag("energy_kwh").over(w)) - 1)))


def build_peak_summary(hourly: DataFrame) -> DataFrame:
    """Monthly peak-demand summary: monthly peak hour and how often the meter is near it."""
    m = hourly.filter(~F.col("dst_affected")).withColumn("month", F.month("hour_start"))
    w = Window.partitionBy("meter_id", "year", "month")
    return (m.withColumn("month_peak_kw", F.max("avg_kw").over(w))
            .groupBy("meter_id", "year", "month")
            .agg(F.max("month_peak_kw").alias("peak_hourly_kw"),
                 F.max_by("hour_start", "avg_kw").alias("peak_hour_start"),
                 F.sum(F.when(F.col("avg_kw") >= PEAK_HOUR_THRESHOLD * F.col("month_peak_kw"), 1)
                       .otherwise(0)).alias("hours_near_peak"),
                 F.count(F.lit(1)).alias("hours")))


def build_profiles(daily: DataFrame, hourly: DataFrame) -> DataFrame:
    """Average hourly load profile per meter, split by day type (weekday/weekend/holiday)."""
    day_type = (daily.select("meter_id", "date", "is_weekend", "is_holiday")
                .withColumn("day_type", F.when(F.col("is_holiday"), "holiday")
                            .when(F.col("is_weekend"), "weekend").otherwise("weekday")))
    return (hourly.filter(~F.col("dst_affected"))
            .join(day_type.select("meter_id", "date", "day_type"), ["meter_id", "date"])
            .groupBy("meter_id", "day_type", "hour")
            .agg(F.avg("avg_kw").alias("mean_kw"), F.expr("percentile_approx(avg_kw, 0.5)").alias("median_kw"),
                 F.count(F.lit(1)).alias("n_hours")))


def build_portfolio_hourly(hourly: DataFrame) -> DataFrame:
    return (hourly.groupBy("hour_start")
            .agg(F.sum("energy_kwh").alias("energy_kwh"), F.countDistinct("meter_id").alias("active_meters"))
            .withColumn("avg_kw", F.col("energy_kwh"))  # 1-hour buckets: kWh in one hour == mean kW
            .withColumn("date", F.to_date("hour_start")))


def build_group_tables(spark: SparkSession, hourly: DataFrame, daily: DataFrame) -> tuple[DataFrame, DataFrame] | None:
    """Join meters to groups when a mapping file exists. The shipped mapping is SYNTHETIC
    (declared in its own columns) because the UCI data has no building information."""
    mapping_path = get_settings().reference_dir / "meter_groups.csv"
    if not mapping_path.exists():
        return None
    mapping = (spark.read.option("header", True).csv("file://" + str(mapping_path))
               .select("meter_id", "group_id", "group_name", "is_synthetic"))
    gh = (hourly.join(F.broadcast(mapping), "meter_id")
          .groupBy("group_id", "group_name", "is_synthetic", "hour_start")
          .agg(F.sum("energy_kwh").alias("energy_kwh"), F.countDistinct("meter_id").alias("meters"))
          .withColumn("avg_kw", F.col("energy_kwh")))
    gd = (daily.join(F.broadcast(mapping), "meter_id")
          .groupBy("group_id", "group_name", "is_synthetic", "date")
          .agg(F.sum("energy_kwh").alias("energy_kwh"), F.countDistinct("meter_id").alias("meters")))
    return gh, gd


def build_gold(spark: SparkSession, registry: Registry, dataset_id: str) -> dict:
    t0 = time.perf_counter()
    paths = lake_paths()
    fs = LakeFS(spark, paths.root)
    silver = load_silver(spark, dataset_id)
    years = silver.agg(F.min("year").alias("a"), F.max("year").alias("b")).first()
    holidays = holiday_frame(spark, range(int(years["a"]), int(years["b"]) + 1))

    timings: dict[str, float] = {}

    def write(df: DataFrame, table: str, partition_by: list[str] | None = None, coalesce: int | None = None) -> None:
        t = time.perf_counter()
        out = df.coalesce(coalesce) if coalesce else df
        w = out.write.mode("overwrite")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.parquet(paths.gold(dataset_id, table))
        timings[table] = round(time.perf_counter() - t, 2)

    hourly = build_meter_hourly(silver)
    write(hourly.repartition("year"), "meter_hourly", ["year"])
    hourly = spark.read.parquet(paths.gold(dataset_id, "meter_hourly"))  # reuse the materialised table
    daily = build_meter_daily(spark, silver, holidays)
    write(daily, "meter_daily", coalesce=4)
    daily = spark.read.parquet(paths.gold(dataset_id, "meter_daily"))
    write(build_meter_summary(spark, silver, hourly), "meter_summary", coalesce=1)
    write(build_meter_monthly(daily), "meter_monthly", coalesce=1)
    write(build_peak_summary(hourly), "peak_summary", coalesce=1)
    write(build_profiles(daily, hourly), "load_profiles", coalesce=1)
    write(build_portfolio_hourly(hourly), "portfolio_hourly", coalesce=1)
    groups = build_group_tables(spark, hourly, daily)
    if groups:
        write(groups[0], "group_hourly", coalesce=2)
        write(groups[1], "group_daily", coalesce=1)

    checks = conservation_checks(spark, dataset_id)
    meta = {"dataset_id": dataset_id, "built_at": now_iso(), "table_write_seconds": timings,
            "holiday_source": HOLIDAY_SOURCE, "energy_conservation": checks,
            "duration_seconds": round(time.perf_counter() - t0, 2),
            "definitions": {"baseload_kw": f"p{int(BASELOAD_PERCENTILE*100)} of 15-min demand",
                            "load_factor": "avg_kw / peak_kw",
                            "peak_hour_share": f"share of hours >= {PEAK_HOUR_THRESHOLD:.0%} of peak hourly kW"}}
    fs.write_text(f"{paths.gold(dataset_id, '_meta')}/gold_meta.json", json.dumps(meta, indent=2, default=str))
    if not all(c["conserved"] for c in checks["comparisons"]):
        raise RuntimeError(f"energy conservation check failed: {checks}")
    registry.update_dataset(dataset_id, status="gold_ready")
    log.info("gold complete", extra={"dataset_id": dataset_id, "seconds": meta["duration_seconds"]})
    return meta


def conservation_checks(spark: SparkSession, dataset_id: str, tol_rel: float = 1e-9) -> dict:
    """Total energy must be identical across aggregation levels."""
    p = lake_paths()
    silver_total = (spark.read.parquet(p.silver_readings(dataset_id)).filter("is_analysable")
                    .agg(F.sum("energy_kwh")).first()[0])
    totals = {"silver_intervals": silver_total}
    for table, col in (("meter_hourly", "energy_kwh"), ("meter_daily", "energy_kwh"),
                       ("meter_monthly", "energy_kwh"), ("meter_summary", "total_energy_kwh"),
                       ("portfolio_hourly", "energy_kwh")):
        totals[table] = spark.read.parquet(p.gold(dataset_id, table)).agg(F.sum(col)).first()[0]
    comps = []
    for k, v in totals.items():
        if k == "silver_intervals":
            continue
        rel = abs(v - silver_total) / silver_total if silver_total else 0.0
        comps.append({"table": k, "total_kwh": v, "relative_difference": rel, "conserved": rel <= tol_rel})
    return {"silver_total_kwh": silver_total, "comparisons": comps, "tolerance_relative": tol_rel}
