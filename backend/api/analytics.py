"""Energy analytics endpoints (read-only over the serving mart)."""
from __future__ import annotations

from datetime import date
from typing import Literal

from fastapi import APIRouter, Depends, Query

from backend.api.deps import ApiError, get_registry
from backend.services import analytics as A
from backend.services import serving_reader as sr
from data_engine.registry import Registry

router = APIRouter(prefix="/api/analytics", tags=["analytics"])
ID = r"^[A-Za-z0-9_\-]{1,64}$"


@router.get("/overview")
def overview(meter_id: str | None = Query(None, pattern=ID), reg: Registry = Depends(get_registry)):
    return {"dataset_id": (ds := sr.active_dataset_id(reg)), **A.overview(ds, meter_id, reg.alert_statuses())}


@router.get("/meters")
def meters(limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0),
           sort: Literal["energy", "peak", "load_factor", "meter_id"] = "energy",
           reg: Registry = Depends(get_registry)):
    df = sr.read_table(sr.active_dataset_id(reg), "meter_summary")
    col = {"energy": "total_energy_kwh", "peak": "peak_kw", "load_factor": "load_factor", "meter_id": "meter_id"}[sort]
    df = df.sort_values(col, ascending=sort == "meter_id")
    return {"total": int(len(df)), "limit": limit, "offset": offset, "items": A.records(df.iloc[offset:offset + limit])}


@router.get("/groups")
def groups(reg: Registry = Depends(get_registry)):
    g = sr.read_table(sr.active_dataset_id(reg), "group_daily")
    out = g.groupby(["group_id", "group_name", "is_synthetic"], as_index=False).agg(
        energy_kwh=("energy_kwh", "sum"), meters=("meters", "max"))
    return {"items": A.records(out), "note": "Groups are SYNTHETIC (meter-number ranges); the source has no buildings."}


@router.get("/load-curves")
def load_curves(scope: Literal["meter", "group", "portfolio"] = "portfolio", entity_id: str | None = Query(None, pattern=ID),
                start: date | None = None, end: date | None = None,
                resolution: Literal["hourly", "daily"] = "hourly", reg: Registry = Depends(get_registry)):
    if scope != "portfolio" and not entity_id:
        raise ApiError(422, "invalid_request", "entity_id is required for meter/group scope")
    if start and end and end < start:
        raise ApiError(422, "invalid_request", "end must not be before start")
    try:
        return A.load_curve(sr.active_dataset_id(reg), scope, entity_id, start, end, resolution)
    except ValueError as e:
        raise ApiError(422, "too_many_points", str(e)) from e


@router.get("/daily")
def daily(meter_id: str = Query(..., pattern=ID), start: date | None = None, end: date | None = None,
          reg: Registry = Depends(get_registry)):
    d = sr.read_table(sr.active_dataset_id(reg), "meter_daily")
    d = d[d["meter_id"] == meter_id]
    if d.empty:
        raise ApiError(404, "not_found", f"meter {meter_id} not found")
    if start:
        d = d[d["date"] >= start]
    if end:
        d = d[d["date"] <= end]
    return {"meter_id": meter_id, "items": A.records(d.sort_values("date"))}


@router.get("/peaks")
def peaks(meter_id: str | None = Query(None, pattern=ID), reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    p = sr.read_table(ds, "peak_summary")
    m = sr.read_table(ds, "meter_monthly")
    if meter_id:
        p, m = p[p["meter_id"] == meter_id], m[m["meter_id"] == meter_id]
        if p.empty:
            raise ApiError(404, "not_found", f"meter {meter_id} not found")
        return {"meter_id": meter_id, "monthly_peaks": A.records(p.sort_values(["year", "month"])),
                "monthly": A.records(m.sort_values(["year", "month"]))}
    top = p.sort_values("peak_hourly_kw", ascending=False).head(50)
    return {"meter_id": None, "top_monthly_peaks": A.records(top)}


@router.get("/profiles")
def profiles(meter_id: str | None = Query(None, pattern=ID), reg: Registry = Depends(get_registry)):
    return A.weekday_weekend(sr.active_dataset_id(reg), meter_id)


@router.get("/baseload")
def baseload(meter_id: str = Query(..., pattern=ID), reg: Registry = Depends(get_registry)):
    d = sr.read_table(sr.active_dataset_id(reg), "meter_daily")
    d = d[d["meter_id"] == meter_id][["date", "baseload_kw", "min_kw", "avg_kw", "peak_kw", "night_kwh", "energy_kwh"]]
    if d.empty:
        raise ApiError(404, "not_found", f"meter {meter_id} not found")
    return {"meter_id": meter_id, "items": A.records(d.sort_values("date")),
            "definition": "baseload_kw = 10th percentile of the day's 15-min demand"}


@router.get("/patterns")
def patterns(meter_id: str | None = Query(None, pattern=ID), reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    summary = sr.read_json(ds, "patterns_summary.json")
    t = sr.read_table(ds, "patterns")
    s = sr.read_table(ds, "seasonal_index")
    if meter_id:
        t, s = t[t["meter_id"] == meter_id], s[s["meter_id"] == meter_id]
    return {"summary": summary, "meters": A.records(t), "seasonal_index": A.records(s.sort_values(["meter_id", "month"]))}
