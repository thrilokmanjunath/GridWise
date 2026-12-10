"""Read-side analytics over the serving mart (Gold exports). Heavy aggregation already
happened in Spark; this layer only filters bounded tables and applies the shared KPI
definitions from data_engine.aggregations.metrics."""
from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pyarrow.dataset as pads

from backend.services import serving_reader as sr
from data_engine.aggregations import metrics as M


def _clean(v):
    if v is None:
        return None
    if isinstance(v, (float, np.floating)):
        return None if np.isnan(v) else float(v)
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (pd.Timestamp,)):
        return v.isoformat()
    return v


def records(df: pd.DataFrame) -> list[dict]:
    return [{k: _clean(v) for k, v in r.items()} for r in df.to_dict(orient="records")]


def hourly_series(ds: str, scope: str, entity_id: str | None, start: date | None, end: date | None) -> pd.DataFrame:
    """Hourly mean kW for a meter, a group or the portfolio. Columns: hour_start, avg_kw (+extras)."""
    if scope == "meter":
        df = sr.read_filtered(ds, "meter_hourly", pads.field("meter_id") == entity_id)
        if df.empty:
            raise sr.NotFound(f"meter {entity_id} not found")
        df = df[["hour_start", "avg_kw", "energy_kwh", "peak_15min_kw", "dst_affected"]]
    elif scope == "group":
        g = sr.read_table(ds, "group_hourly")
        df = g[g["group_id"] == entity_id][["hour_start", "avg_kw", "energy_kwh", "meters"]]
        if df.empty:
            raise sr.NotFound(f"group {entity_id} not found")
    else:
        df = sr.read_table(ds, "portfolio_hourly")[["hour_start", "avg_kw", "energy_kwh", "active_meters"]]
    if start:
        df = df[df["hour_start"] >= pd.Timestamp(start)]
    if end:
        df = df[df["hour_start"] < pd.Timestamp(end) + pd.Timedelta(days=1)]
    return df.sort_values("hour_start").reset_index(drop=True)


def overview(ds: str, meter_id: str | None, registry_statuses: dict) -> dict:
    summ = sr.read_table(ds, "meter_summary")
    alerts = sr.read_table(ds, "anomaly_alerts")
    if meter_id:
        row = summ[summ["meter_id"] == meter_id]
        if row.empty:
            raise sr.NotFound(f"meter {meter_id} not found")
        r = row.iloc[0]
        h = hourly_series(ds, "meter", meter_id, None, None)
        trend = h.assign(month=h["hour_start"].dt.to_period("M").dt.to_timestamp()).groupby("month")["energy_kwh"].sum()
        a = alerts[alerts["meter_id"] == meter_id]
        kpi = {"scope": f"meter {meter_id}", "total_energy_kwh": r["total_energy_kwh"], "avg_kw": r["avg_kw"],
               "peak_kw": r["peak_kw"], "peak_time": r["peak_time"], "baseload_kw": r["baseload_kw"],
               "load_factor": r["load_factor"], "period_start": r["active_from"], "period_end": r["active_to"],
               "peak_definition": "max 15-min mean demand", "baseload_definition": "p10 of 15-min demand"}
        latest = h.iloc[-1]
    else:
        h = hourly_series(ds, "portfolio", None, None, None)
        reliable = h["avg_kw"].to_numpy()
        trend = h.assign(month=h["hour_start"].dt.to_period("M").dt.to_timestamp()).groupby("month")["energy_kwh"].sum()
        a = alerts
        k = M.kpis(reliable, 1.0)
        kpi = {"scope": "portfolio (all meters)", "total_energy_kwh": float(summ["total_energy_kwh"].sum()),
               "avg_kw": k["avg_kw"], "peak_kw": k["peak_kw"],
               "peak_time": h.loc[h["avg_kw"].idxmax(), "hour_start"], "baseload_kw": k["baseload_kw"],
               "load_factor": k["load_factor"], "period_start": h["hour_start"].min(), "period_end": h["hour_start"].max(),
               "peak_definition": "max hourly mean demand of the summed portfolio",
               "baseload_definition": "p10 of portfolio hourly demand",
               "caveat": "Portfolio totals include meters commissioned during the period; growth partly reflects new meters."}
        latest = h.iloc[-1]
    open_alerts = a[[registry_statuses.get(i, {}).get("status", "open") in ("open", "investigating") for i in a["alert_id"]]]
    fc = _forecast_peak(ds, meter_id)
    return {"kpis": {k: _clean(v) for k, v in kpi.items()},
            "latest_demand": {"hour_start": _clean(latest["hour_start"]), "avg_kw": _clean(latest["avg_kw"]),
                              "note": "latest hour available in the dataset (historical data, not live)"},
            "anomalies": {"total": int(len(a)), "open": int(len(open_alerts)),
                          "high_severity": int((a["severity"] == "high").sum())},
            "forecast_peak": fc,
            "monthly_trend": [{"month": m.isoformat(), "energy_kwh": float(v)} for m, v in trend.items()]}


def _forecast_peak(ds: str, meter_id: str | None) -> dict:
    try:
        fut = sr.read_parquet_file(ds, "forecast/future.parquet")
    except sr.NotReady:
        return {"available": False, "reason": "forecasting has not been run"}
    fut = fut[fut["horizon_h"] == 24]
    if meter_id is None:
        return {"available": False, "reason": "forecasts are produced per meter; select a forecast meter",
                "forecast_meters": sorted(fut["meter_id"].unique().tolist())}
    f = fut[fut["meter_id"] == meter_id]
    if f.empty:
        return {"available": False, "reason": f"{meter_id} is not in the forecast meter set",
                "forecast_meters": sorted(fut["meter_id"].unique().tolist())}
    i = f["pred_kw"].idxmax()
    return {"available": True, "peak_kw": float(f.loc[i, "pred_kw"]), "at": f.loc[i, "hour_start"].isoformat(),
            "interval_kw": [float(f.loc[i, "lower_kw"]), float(f.loc[i, "upper_kw"])],
            "model": f.loc[i, "model"], "horizon": "next 24 h after the last observation"}


def load_curve(ds: str, scope: str, entity_id: str | None, start: date | None, end: date | None,
               resolution: str, max_points: int = 20_000) -> dict:
    h = hourly_series(ds, scope, entity_id, start, end)
    if resolution == "daily":
        d = h.assign(date=h["hour_start"].dt.floor("D")).groupby("date").agg(
            energy_kwh=("energy_kwh", "sum"), peak_hourly_kw=("avg_kw", "max"), avg_kw=("avg_kw", "mean")).reset_index()
        pts = d.rename(columns={"date": "t"})
    else:
        if len(h) > max_points:
            raise ValueError(f"{len(h)} hourly points requested; narrow the period or use daily resolution")
        pts = h.rename(columns={"hour_start": "t"})
    k = M.kpis(h["avg_kw"].to_numpy(), 1.0) if len(h) else {}
    return {"scope": scope, "entity_id": entity_id, "resolution": resolution, "points": records(pts),
            "kpis_hourly_basis": {kk: _clean(v) for kk, v in k.items()},
            "units": {"avg_kw": "kW (hourly mean)", "energy_kwh": "kWh"}}


def weekday_weekend(ds: str, meter_id: str | None) -> dict:
    prof = sr.read_table(ds, "load_profiles")
    if meter_id:
        prof = prof[prof["meter_id"] == meter_id]
        if prof.empty:
            raise sr.NotFound(f"meter {meter_id} not found")
        out = prof[["day_type", "hour", "mean_kw", "median_kw", "n_hours"]]
    else:
        out = prof.groupby(["day_type", "hour"], as_index=False).agg(mean_kw=("mean_kw", "sum"), n_hours=("n_hours", "sum"))
        out["note"] = "sum of meter mean profiles"
    return {"meter_id": meter_id, "profile": records(out.sort_values(["day_type", "hour"]))}
