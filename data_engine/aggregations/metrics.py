"""Energy KPI definitions for in-memory series (NumPy). The Spark Gold build uses the same
definitions and constants (see data_engine/gold/build.py); tests check both agree.

Units: demand in kW (mean over an interval), energy in kWh.
"""
from __future__ import annotations

import numpy as np

BASELOAD_PERCENTILE = 10  # percent
PEAK_HOUR_THRESHOLD = 0.90


def energy_kwh(demand_kw: np.ndarray, interval_hours: float) -> float:
    """Energy = mean demand (kW) x interval duration (h), summed."""
    return float(np.nansum(demand_kw) * interval_hours)


def average_kw(demand_kw: np.ndarray) -> float:
    return float(np.nanmean(demand_kw))


def peak_kw(demand_kw: np.ndarray) -> float:
    return float(np.nanmax(demand_kw))


def baseload_kw(demand_kw: np.ndarray) -> float:
    return float(np.nanpercentile(demand_kw, BASELOAD_PERCENTILE))


def load_factor(demand_kw: np.ndarray) -> float | None:
    p = peak_kw(demand_kw)
    return None if p <= 0 else average_kw(demand_kw) / p


def coefficient_of_variation(demand_kw: np.ndarray) -> float | None:
    m = average_kw(demand_kw)
    return None if m == 0 else float(np.nanstd(demand_kw) / m)


def peak_hour_share(hourly_kw: np.ndarray) -> float:
    p = peak_kw(hourly_kw)
    return float(np.mean(hourly_kw >= PEAK_HOUR_THRESHOLD * p))


def kpis(demand_kw: np.ndarray, interval_hours: float) -> dict:
    d = np.asarray(demand_kw, dtype=float)
    return {"energy_kwh": energy_kwh(d, interval_hours), "avg_kw": average_kw(d), "peak_kw": peak_kw(d),
            "baseload_kw": baseload_kw(d), "load_factor": load_factor(d), "cv": coefficient_of_variation(d),
            "peak_hour_share": peak_hour_share(d)}
