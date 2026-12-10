"""Forecast evaluation metrics (pure NumPy, unit-tested against hand calculations)."""
from __future__ import annotations

import numpy as np
import pandas as pd

MAPE_MIN_ACTUAL_KW = 1.0  # MAPE is undefined/unstable near zero demand


def mae(y: np.ndarray, p: np.ndarray) -> float:
    return float(np.mean(np.abs(y - p)))


def rmse(y: np.ndarray, p: np.ndarray) -> float:
    return float(np.sqrt(np.mean((y - p) ** 2)))


def mape(y: np.ndarray, p: np.ndarray, min_actual: float = MAPE_MIN_ACTUAL_KW) -> dict:
    """MAPE over hours with actual >= min_actual. Reports how many hours were excluded."""
    mask = y >= min_actual
    if mask.sum() == 0:
        return {"value_pct": None, "hours_used": 0, "hours_excluded": int(len(y))}
    return {"value_pct": float(np.mean(np.abs((y[mask] - p[mask]) / y[mask])) * 100),
            "hours_used": int(mask.sum()), "hours_excluded": int((~mask).sum())}


def peak_metrics(df: pd.DataFrame, pred_col: str) -> dict:
    """Daily peak evaluation: error in the daily maximum hourly demand and whether the
    predicted peak hour is within +/-1 h of the actual peak hour."""
    d = df.assign(date=df["hour_start"].dt.date)
    actual = d.loc[d.groupby("date")["target_kw"].idxmax(), ["date", "hour_start", "target_kw"]]
    pred = d.loc[d.groupby("date")[pred_col].idxmax(), ["date", "hour_start", pred_col]]
    m = actual.merge(pred, on="date", suffixes=("_a", "_p"))
    hour_diff = (m["hour_start_a"] - m["hour_start_p"]).abs().dt.total_seconds() / 3600
    err = m[pred_col] - m["target_kw"]
    return {"daily_peak_mae_kw": float(err.abs().mean()),
            "daily_peak_bias_kw": float(err.mean()),
            "daily_peak_mape_pct": float((err.abs() / m["target_kw"].clip(lower=MAPE_MIN_ACTUAL_KW)).mean() * 100),
            "peak_hour_within_1h_pct": float((hour_diff <= 1).mean() * 100),
            "days": int(len(m))}


def evaluate(df: pd.DataFrame, pred_col: str) -> dict:
    y = df["target_kw"].to_numpy(float)
    p = df[pred_col].to_numpy(float)
    return {"mae_kw": mae(y, p), "rmse_kw": rmse(y, p), "mape": mape(y, p), "n_hours": int(len(y)),
            **peak_metrics(df, pred_col)}
