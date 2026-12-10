"""Unsupervised anomaly detection, executed in Spark.

There are no ground-truth labels in the dataset, so no precision/recall is claimed.
Every alert is a *candidate for investigation*, never a confirmed fault.

Methods
-------
1. ``hourly_robust_z`` - each reliable hour is compared with the same hour-of-week in
   the previous 8 weeks: robust z = (x - median) / max(IQR/1.349, floor).
   Consecutive hours of the same meter/day/direction are merged into one event.
2. ``baseload_shift`` - daily baseload vs the trailing 28-day median (robust z).
3. ``overnight_excess`` - 00:00-05:00 energy vs the median of the previous 4 same weekdays.
4. ``sudden_drop`` - daily energy < 20 % of the trailing 28-day median (meter active).
5. ``isolation_forest`` - per-meter Isolation Forest over a normalised daily feature
   vector, trained in parallel per meter with ``groupBy().applyInPandas``.
"""
from __future__ import annotations

import time

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from config.logging_config import get_logger
from config.settings import get_settings
from data_engine.lake import lake_paths
from data_engine.registry import now_iso
from data_engine.serving import serving_dir, write_json

log = get_logger(__name__)

Z_LOW, Z_MED, Z_HIGH = 6.0, 9.0, 15.0
MIN_REL_DEVIATION = 0.50   # practical significance: |x - ref| >= 50 % of reference
MIN_EVENT_HOURS = 2        # hourly events need >= 2 anomalous hours unless severity is high
IQR_TO_SIGMA = 1.349
IF_CONTAMINATION = 0.002

ALERT_COLUMNS = ["alert_id", "meter_id", "detected_at", "date", "alert_type", "method", "observed_value",
                 "expected_value", "unit", "deviation", "deviation_pct", "score", "severity", "hours_affected",
                 "reference", "day_context", "explanation"]


def _severity(z):
    a = F.abs(z)
    return F.when(a >= Z_HIGH, "high").when(a >= Z_MED, "medium").otherwise("low")


def hourly_robust_z(hourly: DataFrame) -> DataFrame:
    h = (hourly.filter(~F.col("dst_affected"))
         .withColumn("how_dow", F.dayofweek("hour_start")).withColumn("hod", F.hour("hour_start")))
    w = Window.partitionBy("meter_id", "how_dow", "hod").orderBy("hour_start").rowsBetween(-8, -1)
    h = (h.withColumn("ref_median", F.percentile_approx("avg_kw", 0.5, 100).over(w))
         .withColumn("ref_q1", F.percentile_approx("avg_kw", 0.25, 100).over(w))
         .withColumn("ref_q3", F.percentile_approx("avg_kw", 0.75, 100).over(w))
         .withColumn("ref_n", F.count("avg_kw").over(w))
         .filter(F.col("ref_n") == 8))
    meter_scale = h.groupBy("meter_id").agg(F.avg("avg_kw").alias("meter_mean_kw"))
    h = (h.join(F.broadcast(meter_scale), "meter_id")
         .withColumn("scale", F.greatest((F.col("ref_q3") - F.col("ref_q1")) / IQR_TO_SIGMA,
                                         0.05 * F.col("ref_median"), 0.05 * F.col("meter_mean_kw"), F.lit(0.1)))
         .withColumn("z", (F.col("avg_kw") - F.col("ref_median")) / F.col("scale"))
         .withColumn("dev", F.col("avg_kw") - F.col("ref_median")))
    flagged = h.filter((F.abs("z") >= Z_LOW) &
                       (F.abs("dev") >= MIN_REL_DEVIATION * F.greatest(F.col("ref_median"), 0.1 * F.col("meter_mean_kw"))))
    flagged = flagged.withColumn("alert_type", F.when(F.col("z") > 0, "consumption_spike").otherwise("consumption_drop"))
    # merge hours into one event per meter / day / direction; representative = max |z| hour
    ev = (flagged.groupBy("meter_id", "date", "alert_type")
          .agg(F.max_by(F.struct("hour_start", "avg_kw", "ref_median", "z", "dev"), F.abs("z")).alias("top"),
               F.count(F.lit(1)).alias("hours_affected")))
    ev = ev.filter((F.col("hours_affected") >= MIN_EVENT_HOURS) | (F.abs(F.col("top.z")) >= Z_HIGH))
    return ev.select(
        "meter_id", F.col("top.hour_start").alias("detected_at"), "date", "alert_type",
        F.lit("hourly_robust_z").alias("method"), F.col("top.avg_kw").alias("observed_value"),
        F.col("top.ref_median").alias("expected_value"), F.lit("kW (hourly mean)").alias("unit"),
        F.col("top.dev").alias("deviation"),
        (100 * F.try_divide(F.col("top.dev"), F.col("top.ref_median"))).alias("deviation_pct"),
        F.col("top.z").alias("score"), _severity(F.col("top.z")).alias("severity"), "hours_affected",
        F.lit("median of the same hour-of-week over the previous 8 weeks").alias("reference"))


def daily_rules(daily: DataFrame) -> DataFrame:
    w28 = Window.partitionBy("meter_id").orderBy("date").rowsBetween(-28, -1)
    w_dow = Window.partitionBy("meter_id", "day_of_week").orderBy("date").rowsBetween(-4, -1)
    d = (daily.withColumn("bl_med", F.percentile_approx("baseload_kw", 0.5, 100).over(w28))
         .withColumn("bl_q1", F.percentile_approx("baseload_kw", 0.25, 100).over(w28))
         .withColumn("bl_q3", F.percentile_approx("baseload_kw", 0.75, 100).over(w28))
         .withColumn("e_med", F.percentile_approx("energy_kwh", 0.5, 100).over(w28))
         .withColumn("n28", F.count("energy_kwh").over(w28))
         .withColumn("night_med", F.percentile_approx("night_kwh", 0.5, 100).over(w_dow))
         .withColumn("night_q3", F.percentile_approx("night_kwh", 0.75, 100).over(w_dow))
         .withColumn("night_q1", F.percentile_approx("night_kwh", 0.25, 100).over(w_dow))
         .withColumn("n_dow", F.count("night_kwh").over(w_dow))
         .filter((F.col("n28") == 28) & (F.col("n_intervals") >= 92)))  # complete days with full history
    bl_scale = F.greatest((F.col("bl_q3") - F.col("bl_q1")) / IQR_TO_SIGMA, 0.05 * F.col("bl_med"), F.lit(0.1))
    d = d.withColumn("bl_z", (F.col("baseload_kw") - F.col("bl_med")) / bl_scale)
    n_scale = F.greatest((F.col("night_q3") - F.col("night_q1")) / IQR_TO_SIGMA, 0.05 * F.col("night_med"), F.lit(0.5))
    d = d.withColumn("night_z", (F.col("night_kwh") - F.col("night_med")) / n_scale)
    peak_ts = F.coalesce(F.col("peak_time"), F.col("date").cast("timestamp"))

    def sel(cond, atype, method, obs, exp, unit, z, ref):
        dev = obs - exp
        return d.filter(cond).select(
            "meter_id", peak_ts.alias("detected_at") if atype == "sudden_drop" else F.col("date").cast("timestamp").alias("detected_at"),
            "date", F.lit(atype).alias("alert_type"), F.lit(method).alias("method"), obs.alias("observed_value"),
            exp.alias("expected_value"), F.lit(unit).alias("unit"), dev.alias("deviation"),
            (100 * F.try_divide(dev, exp)).alias("deviation_pct"), z.alias("score"), _severity(z).alias("severity"),
            F.lit(None).cast("long").alias("hours_affected"), F.lit(ref).alias("reference"))

    rel = MIN_REL_DEVIATION
    baseload = sel((F.abs("bl_z") >= Z_LOW) & (F.abs(F.col("baseload_kw") - F.col("bl_med")) >= rel * F.col("bl_med")),
                   "baseload_change", "baseload_shift", F.col("baseload_kw"), F.col("bl_med"), "kW (daily p10 demand)",
                   F.col("bl_z"), "median daily baseload over the previous 28 days")
    overnight = sel((F.col("n_dow") == 4) & (F.col("night_z") >= Z_LOW) &
                    (F.col("night_kwh") - F.col("night_med") >= rel * F.col("night_med")),
                    "overnight_consumption", "overnight_excess", F.col("night_kwh"), F.col("night_med"),
                    "kWh (00:00-05:00)", F.col("night_z"), "median 00:00-05:00 energy of the previous 4 same weekdays")
    drop_z = -(1 - F.try_divide(F.col("energy_kwh"), F.col("e_med"))) * 10  # 0..-10 scale for severity
    drop = sel((F.col("e_med") > 0) & (F.col("energy_kwh") < 0.2 * F.col("e_med")),
               "sudden_drop", "sudden_drop", F.col("energy_kwh"), F.col("e_med"), "kWh (day)", drop_z,
               "median daily energy over the previous 28 days")
    return baseload.unionByName(overnight).unionByName(drop)


IF_SCHEMA = T.StructType([T.StructField("meter_id", T.StringType()), T.StructField("date", T.DateType()),
                          T.StructField("if_score", T.DoubleType()), T.StructField("is_outlier", T.BooleanType()),
                          T.StructField("energy_kwh", T.DoubleType()), T.StructField("ref_energy_kwh", T.DoubleType()),
                          T.StructField("top_feature", T.StringType())])
IF_FEATURES = ["energy_kwh", "peak_kw", "baseload_kw", "night_share", "load_factor"]


def _iforest_per_meter(pdf: pd.DataFrame) -> pd.DataFrame:
    """Runs inside Spark executors (one call per meter)."""
    from sklearn.ensemble import IsolationForest

    pdf = pdf.dropna(subset=IF_FEATURES).sort_values("date")
    if len(pdf) < 120:
        return pd.DataFrame(columns=[f.name for f in IF_SCHEMA.fields])
    X = pdf[IF_FEATURES].to_numpy(float)
    med = np.median(X, axis=0)
    iqr = np.subtract(*np.percentile(X, [75, 25], axis=0))
    Z = (X - med) / np.where(iqr > 1e-9, iqr, 1.0)
    model = IsolationForest(n_estimators=200, contamination=IF_CONTAMINATION, random_state=42).fit(Z)
    score = -model.score_samples(Z)  # higher = more anomalous
    out = pd.DataFrame({"meter_id": pdf["meter_id"].values, "date": pdf["date"].values, "if_score": score,
                        "is_outlier": model.predict(Z) == -1, "energy_kwh": pdf["energy_kwh"].values,
                        "ref_energy_kwh": float(med[0]),
                        "top_feature": [IF_FEATURES[i] for i in np.abs(Z).argmax(axis=1)]})
    return out[out["is_outlier"]]


def isolation_forest(daily: DataFrame) -> DataFrame:
    feats = (daily.filter(F.col("n_intervals") >= 92)
             .withColumn("night_share", F.try_divide(F.col("night_kwh"), F.col("energy_kwh")))
             .select("meter_id", "date", *[c for c in IF_FEATURES if c != "night_share"], "night_share"))
    res = feats.groupBy("meter_id").applyInPandas(_iforest_per_meter, schema=IF_SCHEMA)
    return res.select(
        "meter_id", F.col("date").cast("timestamp").alias("detected_at"), "date",
        F.lit("multivariate_daily_pattern").alias("alert_type"), F.lit("isolation_forest").alias("method"),
        F.col("energy_kwh").alias("observed_value"), F.col("ref_energy_kwh").alias("expected_value"),
        F.lit("kWh (day)").alias("unit"), (F.col("energy_kwh") - F.col("ref_energy_kwh")).alias("deviation"),
        (100 * F.try_divide(F.col("energy_kwh") - F.col("ref_energy_kwh"), F.col("ref_energy_kwh"))).alias("deviation_pct"),
        F.col("if_score").alias("score"),
        F.when(F.col("if_score") >= 0.75, "high").when(F.col("if_score") >= 0.65, "medium").otherwise("low").alias("severity"),
        F.lit(None).cast("long").alias("hours_affected"),
        F.concat(F.lit("meter's own daily history (Isolation Forest, contamination "), F.lit(str(IF_CONTAMINATION)),
                 F.lit("); most unusual feature: "), F.col("top_feature")).alias("reference"))


EXPLAIN = {
    "consumption_spike": "Hourly demand far above what this meter normally uses at this hour of the week.",
    "consumption_drop": "Hourly demand far below what this meter normally uses at this hour of the week.",
    "baseload_change": "The always-on (baseload) demand changed sharply compared with the previous 4 weeks.",
    "overnight_consumption": "Night-time (00:00-05:00) energy is unusually high compared with the same weekday in recent weeks.",
    "sudden_drop": "Daily energy fell below 20% of the recent typical day; possible outage, closure or metering issue.",
    "multivariate_daily_pattern": "The day's combination of energy, peak, baseload, night share and load factor is rare for this meter.",
}


def run_anomaly_detection(spark: SparkSession, dataset_id: str) -> dict:
    t0 = time.perf_counter()
    p = lake_paths()
    hourly = spark.read.parquet(p.gold(dataset_id, "meter_hourly"))
    daily = spark.read.parquet(p.gold(dataset_id, "meter_daily"))
    alerts = hourly_robust_z(hourly).unionByName(daily_rules(daily)).unionByName(isolation_forest(daily))
    # Calendar context. Drops on public holidays are expected behaviour (closures), so
    # drop-type alerts on holidays are suppressed; other holiday alerts are labelled.
    ctx = daily.select("meter_id", "date", "is_holiday", "is_weekend", "holiday_name")
    alerts = (alerts.join(ctx, ["meter_id", "date"], "left")
              .filter(~(F.coalesce(F.col("is_holiday"), F.lit(False)) &
                        F.col("alert_type").isin("consumption_drop", "sudden_drop")))
              .withColumn("day_context", F.when(F.col("is_holiday"), F.concat(F.lit("public holiday: "), F.col("holiday_name")))
                          .when(F.col("is_weekend"), F.lit("weekend")).otherwise(F.lit("weekday"))))
    expl = F.create_map(*[x for k, v in EXPLAIN.items() for x in (F.lit(k), F.lit(v))])
    alerts = (alerts.withColumn("explanation", expl[F.col("alert_type")])
              .withColumn("alert_id", F.substring(F.sha2(F.concat_ws("|", "meter_id", "date", "alert_type", "method"), 256), 1, 16))
              .select(*ALERT_COLUMNS))
    path = p.gold(dataset_id, "anomaly_alerts")
    alerts.coalesce(2).write.mode("overwrite").parquet(path)
    alerts = spark.read.parquet(path)
    alerts.coalesce(1).write.mode("overwrite").parquet("file://" + str(serving_dir(dataset_id) / "anomaly_alerts"))
    by_method = {f"{r['method']}|{r['severity']}": r["n"] for r in
                 alerts.groupBy("method", "severity").agg(F.count(F.lit(1)).alias("n")).collect()}
    # Method agreement (meter-days flagged by >1 method). Not an accuracy measure.
    md = alerts.select("meter_id", "date", "method").distinct().groupBy("meter_id", "date").agg(
        F.collect_set("method").alias("methods"))
    agreement = {",".join(sorted(r["methods"])): r["n"] for r in
                 md.groupBy("methods").agg(F.count(F.lit(1)).alias("n")).collect() if len(r["methods"]) > 1}
    summary = {"generated_at": now_iso(), "total_alerts": int(alerts.count()), "by_method_severity": by_method,
               "multi_method_meter_days": agreement,
               "parameters": {"z_thresholds": [Z_LOW, Z_MED, Z_HIGH], "min_relative_deviation": MIN_REL_DEVIATION,
                              "min_event_hours": MIN_EVENT_HOURS, "holiday_drops_suppressed": True,
                              "isolation_forest_contamination": IF_CONTAMINATION},
               "limitations": ["No labelled faults exist: precision/recall cannot be measured.",
                               "An alert indicates unusual consumption requiring investigation, not a confirmed fault.",
                               "Isolation Forest flags a fixed share of days per meter by construction.",
                               "Seasonal regime changes (e.g. summer, December) can trigger rule-based alerts "
                               "because references cover only the previous 4-8 weeks."],
               "duration_seconds": round(time.perf_counter() - t0, 1)}
    write_json(dataset_id, "anomaly_summary.json", summary)
    log.info("anomaly detection complete", extra={"alerts": summary["total_alerts"]})
    return {"total_alerts": summary["total_alerts"], "by_method_severity": by_method}
