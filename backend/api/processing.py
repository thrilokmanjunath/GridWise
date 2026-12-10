"""Job control and Big Data processing information."""
from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from backend.api.deps import ApiError, get_registry
from backend.schemas.models import Job, JobRequest, Page
from backend.services import jobs as job_service
from backend.services import serving_reader as sr
from data_engine.registry import Registry

router = APIRouter(prefix="/api/processing", tags=["processing"])


@router.post("/jobs", response_model=Job, status_code=202)
def create_job(req: JobRequest, reg: Registry = Depends(get_registry)):
    ds = reg.get_dataset(req.dataset_id)
    if not ds:
        raise ApiError(404, "not_found", "dataset not found")
    try:
        job_id = job_service.submit(reg, req.job_type, req.dataset_id, req.steps)
    except job_service.JobRejected as e:
        raise ApiError(409, "job_conflict", str(e)) from e
    return Job(**reg.get_job(job_id))


@router.get("/jobs", response_model=Page)
def list_jobs(limit: int = Query(20, ge=1, le=200), offset: int = Query(0, ge=0), reg: Registry = Depends(get_registry)):
    items = reg.list_jobs(limit=limit, offset=offset)
    return Page(total=len(reg.list_jobs(limit=10_000)), limit=limit, offset=offset, items=items)


@router.get("/jobs/{job_id}")
def get_job(job_id: str, reg: Registry = Depends(get_registry)):
    j = reg.get_job(job_id)
    if not j:
        raise ApiError(404, "not_found", "job not found")
    return {**Job(**j).model_dump(), "log_tail": job_service.tail_log(j)}


@router.get("/runs")
def pipeline_runs(reg: Registry = Depends(get_registry)):
    ds = sr.active_dataset_id(reg)
    return {"dataset_id": ds, "runs": sr.latest_pipeline_runs(ds)}


@router.get("/benchmarks")
def benchmarks(reg: Registry = Depends(get_registry)):
    return sr.read_json(sr.active_dataset_id(reg), "benchmarks.json")


@router.get("/spark-demo")
def spark_demo(reg: Registry = Depends(get_registry)):
    return sr.read_json(sr.active_dataset_id(reg), "spark_demo.json")


@router.get("/sql-samples")
def sql_samples(reg: Registry = Depends(get_registry)):
    return sr.read_json(sr.active_dataset_id(reg), "sql_samples.json")
