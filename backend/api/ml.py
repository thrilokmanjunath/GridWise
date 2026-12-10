"""Forecast, anomaly and optimisation endpoints."""
from __future__ import annotations

from datetime import date
from typing import Literal

import pandas as pd
from fastapi import APIRouter, Depends, Query

from backend.api.deps import ApiError, get_registry
from backend.schemas.models import AlertStatusUpdate, SimulationRequest
from backend.services import analytics as A
from backend.services import serving_reader as sr
from data_engine.registry import Registry
from optimisation.impact import estimate_impact
from optimisation.simulator import ScenarioParams, simulate

router = APIRouter(tags=["ml"])
ID = r"^[A-Za-z0-9_\-]{1,64}$"


# ------------------------------------------------------------------ forecast
@router.get("/api/forecast")
def forecast(meter_id: str | None = Query(None, pattern=ID), horizon_h: int = Query(24),
             start: date | None = None, end: date | None = None, reg: Registry = Depends(get_registry)):
    if horizon_h not in (24, 168):
        raise ApiError(422, "invalid_request", "horizon_h must be 24 or 168")
    ds = sr.active_dataset_id(reg)
    m = sr.read_json(ds, "forecast/forecast_metrics.json")
    if meter_id is None:
        return {"meters": m["meters"], "horizons_h": m["horizons_h"], "split": m["split"],
                "selected_models": [{"meter_id": r["meter_id"], "horizon_h": r["horizon_h"], "model": r["selected_model"]}
                                    for r in m["models"]],
                "selection_rule": m["selection_rule"], "interval_method": m["interval_method"]}
    if meter_id not in m["meters"]:
        raise ApiError(404, "not_found", f"{meter_id} is not a forecast meter; choose one of {m['meters']}")
    preds = sr.read_parquet_file(ds, "forecast/predictions.parquet")
    p = preds[(preds["meter_id"] == meter_id) & (preds["horizon_h"] == horizon_h)]
    test_period = [str(p["hour_start"].min()), str(p["hour_start"].max())] if len(p) else None
    explicit = start is not None or end is not None
    if start:
        p = p[p["hour_start"] >= pd.Timestamp(start)]
    if end:
        p = p[p["hour_start"] < pd.Timestamp(end) + pd.Timedelta(days=1)]
    max_points = 24 * 92
    truncated = False
    if len(p) > max_points:
        if explicit:
            raise ApiError(422, "too_many_points", "select at most 92 days of the test period")
        p, truncated = p.sort_values("hour_start").head(max_points), True  # default window, flagged below
    model = next(r for r in m["models"] if r["meter_id"] == meter_id and r["horizon_h"] == horizon_h)
    model = {k: v for k, v in model.items() if k != "model_path"}  # never expose server paths
    metrics = [r for r in m["metrics"] if r["meter_id"] == meter_id and r["horizon_h"] == horizon_h]
    try:
        fut = sr.read_parquet_file(ds, "forecast/future.parquet")
        fut = fut[(fut["meter_id"] == meter_id) & (fut["horizon_h"] == horizon_h)]
    except sr.NotReady:
        fut = pd.DataFrame()
    shap = [s for s in sr.read_json(ds, "forecast/shap.json") if s["meter_id"] == meter_id and s["horizon_h"] == horizon_h]
    resid = [r for r in m["residual_checks"] if r["meter_id"] == meter_id and r["horizon_h"] == horizon_h]
    return {"meter_id": meter_id, "horizon_h": horizon_h, "model": model, "metrics": metrics,
            "test_predictions": A.records(p), "future": A.records(fut), "shap": shap[0] if shap else None,
            "residuals": resid[0] if resid else None, "split": m["split"], "test_period": test_period,
            "window": {"start": str(p["hour_start"].min()) if len(p) else None, "end": str(p["hour_start"].max()) if len(p) else None,
                       "truncated": truncated, "max_days": 92},
            "units": {"target_kw": "kW (hourly mean)"}}


# ------------------------------------------------------------------ anomalies
@router.get("/api/anomalies")
def anomalies(meter_id: str | None = Query(None, pattern=ID),
              severity: list[Literal["low", "medium", "high"]] | None = Query(None),
              method: str | None = Query(None, pattern=r"^[a-z_]{1,40}$"),
              status: str | None = Query(None, pattern=r"^[a-z_]{1,30}$"),
              start: date | None = None, end: date | None = None,
              limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0),
              reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    a = sr.read_table(ds, "anomaly_alerts")
    st = reg.alert_statuses()
    a["status"] = [st.get(i, {}).get("status", "open") for i in a["alert_id"]]
    a["status_note"] = [st.get(i, {}).get("note") for i in a["alert_id"]]
    if meter_id:
        a = a[a["meter_id"] == meter_id]
    if severity:
        a = a[a["severity"].isin(severity)]
    if method:
        a = a[a["method"] == method]
    if status:
        a = a[a["status"] == status]
    if start:
        a = a[a["date"] >= start]
    if end:
        a = a[a["date"] <= end]
    sev_rank = a["severity"].map({"high": 0, "medium": 1, "low": 2})
    a = a.assign(_r=sev_rank).sort_values(["_r", "detected_at"], ascending=[True, False]).drop(columns="_r")
    summary = sr.read_json(ds, "anomaly_summary.json")
    return {"total": int(len(a)), "limit": limit, "offset": offset, "items": A.records(a.iloc[offset:offset + limit]),
            "counts_by_severity": a["severity"].value_counts().to_dict(),
            "counts_by_type": a["alert_type"].value_counts().to_dict(), "summary": summary}


@router.get("/api/anomalies/{alert_id}")
def anomaly_detail(alert_id: str, reg: Registry = Depends(get_registry)):
    if not alert_id.isalnum() or len(alert_id) > 32:
        raise ApiError(422, "invalid_request", "invalid alert id")
    ds = sr.active_dataset_id(reg)
    a = sr.read_table(ds, "anomaly_alerts")
    row = a[a["alert_id"] == alert_id]
    if row.empty:
        raise ApiError(404, "not_found", "alert not found")
    r = row.iloc[0]
    day = pd.Timestamp(r["date"])
    h = A.hourly_series(ds, "meter", r["meter_id"], (day - pd.Timedelta(days=28)).date(), (day + pd.Timedelta(days=7)).date())
    same_dow = h[h["hour_start"].dt.dayofweek == day.dayofweek]
    comp = same_dow.assign(date=same_dow["hour_start"].dt.date, hour=same_dow["hour_start"].dt.hour)
    st = reg.alert_statuses().get(alert_id, {})
    return {"alert": {**A.records(row)[0], "status": st.get("status", "open"), "status_note": st.get("note")},
            "context_hourly": A.records(h), "same_weekday_comparison": A.records(comp[["date", "hour", "avg_kw"]]),
            "disclaimer": "An anomaly is unusual consumption that needs investigation. It is not a confirmed fault."}


@router.patch("/api/anomalies/{alert_id}")
def update_anomaly(alert_id: str, body: AlertStatusUpdate, reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    a = sr.read_table(ds, "anomaly_alerts")
    if alert_id not in set(a["alert_id"]):
        raise ApiError(404, "not_found", "alert not found")
    reg.set_alert_status(alert_id, body.status, body.note)
    return {"alert_id": alert_id, **reg.alert_statuses()[alert_id]}


# ------------------------------------------------------------------ optimisation
@router.post("/api/optimisation/simulate")
def simulate_scenario(req: SimulationRequest, reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    h = A.hourly_series(ds, req.scope, req.entity_id, req.start_date, req.end_date)
    if h.empty:
        raise ApiError(422, "no_data", "no data for the selected entity and period")
    counts = h.groupby(h["hour_start"].dt.date).size()
    incomplete = counts[counts != 24].index.tolist()
    h = h[~h["hour_start"].dt.date.isin(incomplete)]
    if h.empty:
        raise ApiError(422, "no_data", "no complete days in the selected period")
    params = ScenarioParams(flexible_share=req.flexible_share, source_hours=req.source_hours,
                            target_hours=req.target_hours, prohibited_hours=req.prohibited_hours,
                            peak_cap_kw=req.peak_cap_kw, max_added_kw=req.max_added_kw, method=req.method)
    try:
        result = simulate(h.set_index("hour_start")["avg_kw"], params)
    except ValueError as e:
        raise ApiError(422, "invalid_scenario", str(e)) from e
    series = result["series"]
    impact = estimate_impact(series, req.tariff.model_dump(mode="json") if req.tariff else None,
                             req.emission_factor.model_dump(mode="json") if req.emission_factor else None)
    return {"dataset_id": ds, "scope": req.scope, "entity_id": req.entity_id,
            "skipped_incomplete_days": [str(d) for d in incomplete], **{k: v for k, v in result.items() if k != "series"},
            "series": A.records(series.drop(columns=["date"])), "impact": impact,
            "assumptions": ["Flexible share applies uniformly to every source hour (scenario assumption; "
                            "no equipment-level flexibility data exists in the dataset).",
                            "Energy is shifted within the same day only.", "Hourly resolution."]}
