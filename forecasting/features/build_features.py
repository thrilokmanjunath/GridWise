"""Leakage-safe forecasting features, computed in Spark with window functions.

For a forecast horizon H hours, the feature row for target hour t may only use
observations at or before t - H. All lags and rolling windows are expressed as
*time ranges* (rangeBetween on epoch seconds), so missing hours can never shift a
window into the future the way row-based windows could.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from data_engine.lake import lake_paths
from data_engine.transformations.calendar import holiday_frame

HOUR = 3600
HORIZONS = (24, 168)

CALENDAR_FEATURES = ["hour", "day_of_week", "month", "is_weekend", "is_holiday"]


def lag_names(h: int) -> list[str]:
    """Lags available at horizon h: h, h+24 and the most recent same-hour-of-week lag >= h."""
    weekly = 168 if h <= 168 else 168 * -(-h // 168)
    if weekly == h:
        weekly = h + 168
    return [f"lag_{h}", f"lag_{h + 24}", f"lag_{weekly}"]


def feature_columns(h: int) -> list[str]:
    return CALENDAR_FEATURES + lag_names(h) + ["roll_mean_168", "roll_std_168", "roll_mean_24", "hist_peak_28d"]


def select_meters(spark: SparkSession, dataset_id: str, n: int, train_start: str = "2012-01-01") -> list[str]:
    """Deterministic, documented selection: meters active for the whole modelling period
    (first activity before train_start, active until the end), with < 1 % zero intervals and
    hourly coefficient of variation >= 0.05 (flat-lined meters excluded),
    ranked by total energy and picked at evenly spaced ranks so that small and large
    consumers are both represented."""
    summ = spark.read.parquet(lake_paths().gold(dataset_id, "meter_summary"))
    end = summ.agg(F.max("active_to")).first()[0]
    eligible = (summ.filter(F.col("active_from") <= F.lit(train_start).cast("timestamp"))
                .filter(F.col("active_to") >= F.lit(end) - F.expr("INTERVAL 1 DAY"))
                .filter(F.col("n_zero_intervals") / F.col("n_intervals") < 0.01)
                .filter(F.col("cv_hourly") >= 0.05)  # exclude flat-lined meters (nothing to forecast)
                .orderBy(F.desc("total_energy_kwh"), "meter_id")
                .select("meter_id").collect())  # <= 370 rows
    ids = [r["meter_id"] for r in eligible]
    if len(ids) <= n:
        return ids
    step = (len(ids) - 1) / (n - 1)
    return sorted({ids[round(i * step)] for i in range(n)})


def build_features(spark: SparkSession, dataset_id: str, meters: list[str], horizon: int) -> DataFrame:
    if horizon < 1:
        raise ValueError("horizon must be >= 1 hour")
    hourly = (spark.read.parquet(lake_paths().gold(dataset_id, "meter_hourly"))
              .filter(F.col("meter_id").isin(meters))
              .select("meter_id", "hour_start", "avg_kw", "dst_affected"))
    return features_from_frame(spark, hourly, horizon)


def build_future_frame(spark: SparkSession, dataset_id: str, meters: list[str], horizon: int) -> DataFrame:
    """Feature rows for the `horizon` hours AFTER the last observation: only possible
    because every feature uses data at or before t - horizon."""
    hourly = spark.read.parquet(lake_paths().gold(dataset_id, "meter_hourly")).filter(F.col("meter_id").isin(meters))
    last = hourly.agg(F.max("hour_start")).first()[0]
    future = (spark.range(1, horizon + 1).withColumn("hour_start", F.lit(last) + F.expr("make_interval(0,0,0,0,CAST(id AS INT),0,0)"))
              .crossJoin(spark.createDataFrame([(m,) for m in meters], "meter_id string"))
              .withColumn("avg_kw", F.lit(None).cast("double")).withColumn("dst_affected", F.lit(False))
              .drop("id"))
    base = hourly.select("meter_id", "hour_start", "avg_kw", "dst_affected").unionByName(future)
    df = features_from_frame(spark, base, horizon)
    return df.filter(F.col("hour_start") > F.lit(last))


def features_from_frame(spark: SparkSession, hourly: DataFrame, horizon: int) -> DataFrame:
    """Feature logic shared by training (build_features) and inference (future frame).
    Input columns: meter_id, hour_start, avg_kw, dst_affected."""
    hourly = hourly.withColumn("t", F.unix_timestamp("hour_start"))
    years = hourly.agg(F.min(F.year("hour_start")), F.max(F.year("hour_start"))).first()
    hol = holiday_frame(spark, range(int(years[0]), int(years[1]) + 2)).select("date").withColumn("is_holiday", F.lit(1))
    w = Window.partitionBy("meter_id").orderBy("t")
    h = horizon
    lags = lag_names(h)

    def at(offset_h: int):
        return F.first("avg_kw").over(w.rangeBetween(-offset_h * HOUR, -offset_h * HOUR))

    df = (hourly
          .withColumn(lags[0], at(h)).withColumn(lags[1], at(h + 24))
          .withColumn(lags[2], at(int(lags[2].split("_")[1])))
          .withColumn("roll_mean_168", F.avg("avg_kw").over(w.rangeBetween(-(h + 167) * HOUR, -h * HOUR)))
          .withColumn("roll_std_168", F.stddev_pop("avg_kw").over(w.rangeBetween(-(h + 167) * HOUR, -h * HOUR)))
          .withColumn("roll_mean_24", F.avg("avg_kw").over(w.rangeBetween(-(h + 23) * HOUR, -h * HOUR)))
          .withColumn("hist_peak_28d", F.max("avg_kw").over(w.rangeBetween(-(h + 28 * 24 - 1) * HOUR, -h * HOUR)))
          .withColumn("n_hist", F.count("avg_kw").over(w.rangeBetween(-(h + 167) * HOUR, -h * HOUR)))
          .withColumn("hour", F.hour("hour_start")).withColumn("day_of_week", F.dayofweek("hour_start"))
          .withColumn("month", F.month("hour_start"))
          .withColumn("is_weekend", F.dayofweek("hour_start").isin(1, 7).cast("int"))
          .withColumn("date", F.to_date("hour_start"))
          .join(F.broadcast(hol), "date", "left")
          .withColumn("is_holiday", F.coalesce("is_holiday", F.lit(0)))
          .withColumn("horizon_h", F.lit(h))
          .withColumnRenamed("avg_kw", "target_kw"))
    return df.filter(F.col("n_hist") == 168).dropna(subset=lags).drop("t", "n_hist")
