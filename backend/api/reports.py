"""Report export endpoints."""
from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends
from fastapi.responses import Response

from backend.api.deps import ApiError, get_registry
from backend.api.ml import simulate_scenario
from backend.schemas.models import SimulationRequest
from backend.services import serving_reader as sr
from data_engine.registry import Registry
from reporting import reports as R

router = APIRouter(prefix="/api/reports", tags=["reports"])
EXT = {"csv": "csv", "json": "json", "md": "md"}


@router.get("")
def list_reports(reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    return {"dataset_id": ds, "reports": [{"type": k, "title": v, "formats": list(EXT)} for k, v in R.REPORT_TYPES.items()]
            + [{"type": "optimisation", "title": "Optimisation scenario (POST with scenario)", "formats": list(EXT)}]}


@router.get("/{kind}")
def export(kind: str, format: Literal["csv", "json", "md"] = "csv", reg: Registry = Depends(get_registry)):
    if kind not in R.REPORT_TYPES:
        raise ApiError(404, "not_found", f"unknown report '{kind}'")
    ds = sr.active_dataset_id(reg)
    df, meta = R.frame_for(ds, kind, reg.alert_statuses())
    body, media = R.render(df, meta, kind, format, ds)
    return Response(body, media_type=media,
                    headers={"Content-Disposition": f'attachment; filename="gridwise_{kind}_{ds}.{EXT[format]}"'})


@router.post("/optimisation")
def export_scenario(req: SimulationRequest, format: Literal["csv", "json", "md"] = "md", reg: Registry = Depends(get_registry)):
    result = simulate_scenario(req, reg)
    body, media = R.scenario_report(result, format)
    return Response(body, media_type=media,
                    headers={"Content-Disposition": f'attachment; filename="gridwise_scenario_{req.entity_id}.{EXT[format]}"'})
