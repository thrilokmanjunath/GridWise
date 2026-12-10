import numpy as np
import pandas as pd
import pytest

from data_engine.aggregations import metrics as M
from forecasting.evaluation import metrics as FM


def test_energy_is_power_times_duration():
    kw = np.array([4.0, 8.0, 0.0, 12.0])  # 15-min mean kW
    assert M.energy_kwh(kw, 0.25) == pytest.approx(6.0)  # (4+8+0+12) * 0.25


def test_kpis_hand_calculated():
    kw = np.arange(1, 11, dtype=float)  # 1..10 kW
    k = M.kpis(kw, 1.0)
    assert k["energy_kwh"] == 55
    assert k["avg_kw"] == 5.5
    assert k["peak_kw"] == 10
    assert k["load_factor"] == pytest.approx(0.55)
    assert k["baseload_kw"] == pytest.approx(np.percentile(kw, 10))
    assert k["peak_hour_share"] == pytest.approx(0.2)  # 9 and 10 are >= 0.9 * 10


def test_load_factor_zero_peak():
    assert M.load_factor(np.zeros(5)) is None


def test_mae_rmse():
    y, p = np.array([1.0, 2, 3]), np.array([2.0, 2, 1])
    assert FM.mae(y, p) == pytest.approx(1.0)
    assert FM.rmse(y, p) == pytest.approx(np.sqrt(5 / 3))


def test_mape_excludes_near_zero_actuals():
    y, p = np.array([0.0, 0.5, 10.0, 20.0]), np.array([1.0, 1.0, 11.0, 18.0])
    m = FM.mape(y, p)
    assert m["hours_excluded"] == 2 and m["hours_used"] == 2
    assert m["value_pct"] == pytest.approx((0.1 + 0.1) / 2 * 100)


def test_peak_metrics():
    hs = pd.date_range("2014-01-01", periods=48, freq="h")
    y = np.ones(48)
    y[10], y[24 + 15] = 9, 7
    p = np.ones(48)
    p[11], p[24 + 3] = 8, 6
    df = pd.DataFrame({"hour_start": hs, "target_kw": y, "pred": p})
    r = FM.peak_metrics(df, "pred")
    assert r["days"] == 2
    assert r["daily_peak_mae_kw"] == pytest.approx(1.0)
    assert r["peak_hour_within_1h_pct"] == pytest.approx(50.0)
