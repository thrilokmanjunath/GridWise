"""Leakage tests: features at time t must not change when data after t - horizon changes."""
import pandas as pd
import pytest
from pyspark.sql import functions as F

from forecasting.features.build_features import features_from_frame


def _frame(spark, values):
    hs = pd.date_range("2014-01-01", periods=len(values), freq="h")
    pdf = pd.DataFrame({"meter_id": "M", "hour_start": hs, "avg_kw": values, "dst_affected": False})
    return spark.createDataFrame(pdf)


@pytest.mark.parametrize("h", [24, 168])
def test_lags_and_rolling_use_only_past(spark, h):
    n = 24 * 40
    vals = [float(i) for i in range(n)]
    f = features_from_frame(spark, _frame(spark, vals), h).toPandas().sort_values("hour_start")
    row = f.iloc[100]
    t = int(row["target_kw"])  # value == index
    assert row[f"lag_{h}"] == t - h
    assert row[f"lag_{h + 24}"] == t - h - 24
    assert row["roll_mean_24"] == pytest.approx(sum(range(t - h - 23, t - h + 1)) / 24)
    assert row["hist_peak_28d"] == t - h


@pytest.mark.parametrize("h", [24, 168])
def test_future_perturbation_does_not_change_features(spark, h):
    n = 24 * 40
    base = [float(i % 24) for i in range(n)]
    pert = list(base)
    k = 24 * 30
    for i in range(k - h + 1, n):  # change everything after t - h for target index k
        pert[i] = 999.0
    cols = [c for c in features_from_frame(spark, _frame(spark, base), h).columns
            if c not in ("target_kw", "meter_id", "hour_start", "date", "dst_affected")]
    a = features_from_frame(spark, _frame(spark, base), h).filter(F.col("hour_start") == pd.Timestamp("2014-01-01") + pd.Timedelta(hours=k)).toPandas()
    b = features_from_frame(spark, _frame(spark, pert), h).filter(F.col("hour_start") == pd.Timestamp("2014-01-01") + pd.Timedelta(hours=k)).toPandas()
    assert len(a) == 1
    pd.testing.assert_frame_equal(a[cols], b[cols])
