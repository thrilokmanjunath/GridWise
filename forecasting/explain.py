"""Descriptive explainability with Spark: time-of-day, weekday/weekend, seasonal and
holiday patterns per meter. These are observed associations in historical data,
not causal effects. Weather and occupancy are NOT analysed: the dataset has neither."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from data_engine.lake import lake_paths
from data_engine.registry import now_iso
from data_engine.serving import serving_dir, write_json


def run_descriptive_explainability(spark: SparkSession, dataset_id: str) -> dict:
    p = lake_paths()
    daily = spark.read.parquet(p.gold(dataset_id, "meter_daily"))
    # Holiday effect: holiday energy vs the mean of NON-holiday days with the same weekday
    # in the same month (controls for weekday and season, not for anything else).
    base = (daily.filter(~F.col("is_holiday"))
            .groupBy("meter_id", "year", "month", "day_of_week")
            .agg(F.avg("energy_kwh").alias("ref_kwh")))
    hol = (daily.filter("is_holiday").join(base, ["meter_id", "year", "month", "day_of_week"])
           .filter(F.col("ref_kwh") > 0)
           .withColumn("ratio", F.col("energy_kwh") / F.col("ref_kwh")))
    holiday_effect = (hol.groupBy("meter_id").agg(F.avg("ratio").alias("holiday_to_same_weekday_ratio"),
                                                  F.count(F.lit(1)).alias("holidays_compared")))
    # Weekend effect and seasonality (monthly index relative to the meter's mean)
    dtype = (daily.filter(~F.col("is_holiday")).groupBy("meter_id")
             .agg(F.avg(F.when(F.col("is_weekend"), F.col("energy_kwh"))).alias("weekend_kwh"),
                  F.avg(F.when(~F.col("is_weekend"), F.col("energy_kwh"))).alias("weekday_kwh"))
             .withColumn("weekend_to_weekday_ratio", F.try_divide(F.col("weekend_kwh"), F.col("weekday_kwh"))))
    w = Window.partitionBy("meter_id")
    seasonal = (daily.groupBy("meter_id", "month").agg(F.avg("energy_kwh").alias("kwh"))
                .withColumn("seasonal_index", F.try_divide(F.col("kwh"), F.avg("kwh").over(w))))
    season_amp = seasonal.groupBy("meter_id").agg(
        (F.max("seasonal_index") - F.min("seasonal_index")).alias("seasonal_amplitude"),
        F.max_by("month", "seasonal_index").alias("peak_month"),
        F.min_by("month", "seasonal_index").alias("lowest_month"))
    prof = spark.read.parquet(p.gold(dataset_id, "load_profiles")).filter(F.col("day_type") == "weekday")
    tod = (prof.groupBy("meter_id")
           .agg(F.max_by("hour", "mean_kw").alias("weekday_peak_hour"),
                F.min_by("hour", "mean_kw").alias("weekday_min_hour"),
                F.try_divide(F.max("mean_kw"), F.min("mean_kw")).alias("weekday_peak_to_trough")))
    table = (dtype.join(holiday_effect, "meter_id", "left").join(season_amp, "meter_id", "left")
             .join(tod, "meter_id", "left"))
    table.coalesce(1).write.mode("overwrite").parquet("file://" + str(serving_dir(dataset_id) / "patterns"))
    seasonal.coalesce(1).write.mode("overwrite").parquet("file://" + str(serving_dir(dataset_id) / "seasonal_index"))
    agg = table.agg(F.expr("percentile_approx(weekend_to_weekday_ratio, 0.5)").alias("median_weekend_ratio"),
                    F.expr("percentile_approx(holiday_to_same_weekday_ratio, 0.5)").alias("median_holiday_ratio"),
                    F.expr("percentile_approx(seasonal_amplitude, 0.5)").alias("median_seasonal_amplitude"),
                    F.count(F.lit(1)).alias("meters")).first().asDict()
    payload = {"generated_at": now_iso(), "portfolio_medians": agg,
               "not_analysed": ["weather (no weather data in source)", "occupancy (no occupancy data in source)"],
               "method_notes": {
                   "holiday_effect": "holiday daily kWh / mean non-holiday kWh for same meter, weekday, month",
                   "weekend_effect": "mean weekend daily kWh / mean weekday daily kWh (holidays excluded)",
                   "seasonal_index": "monthly mean daily kWh / meter's mean of monthly means"},
               "interpretation": "Observed associations only; they do not establish causes of consumption."}
    write_json(dataset_id, "patterns_summary.json", payload)
    return {"meters": agg["meters"]}
