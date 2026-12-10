"""Dataset upload, listing, schema, preview and data-quality endpoints."""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from fastapi import APIRouter, Depends, File, Form, UploadFile

from backend.api.deps import ApiError, get_registry
from backend.schemas.models import Dataset
from backend.services import serving_reader as sr
from config.settings import get_settings
from data_engine.bronze.ingest import register_local_file
from data_engine.registry import Registry
from data_engine.validation.file_validator import (ValidationError, check_extension, inspect_file,
                                                   safe_original_name)

router = APIRouter(prefix="/api/datasets", tags=["datasets"])
CHUNK = 1024 * 1024


def _with_active(ds: dict, active: str | None) -> Dataset:
    return Dataset(**ds, is_active=ds["dataset_id"] == active)


@router.get("", response_model=list[Dataset])
def list_datasets(reg: Registry = Depends(get_registry)):
    active = (reg.get_active_dataset() or {}).get("dataset_id")
    return [_with_active(d, active) for d in reg.list_datasets()]


@router.post("", response_model=Dataset, status_code=201)
async def upload_dataset(file: UploadFile = File(...), source_description: str = Form("user upload", max_length=300),
                         reg: Registry = Depends(get_registry)):
    s = get_settings()
    try:
        name = safe_original_name(file.filename or "")
        ext = check_extension(name)
    except ValidationError as e:
        raise ApiError(422, "invalid_file", str(e)) from e
    limit = s.max_upload_mb * 1024 * 1024
    tmp_dir = Path(tempfile.mkdtemp(dir=s.landing_dir))
    tmp = tmp_dir / f"upload{ext}"
    size = 0
    try:
        with tmp.open("wb") as out:
            while chunk := await file.read(CHUNK):
                size += len(chunk)
                if size > limit:
                    raise ApiError(413, "file_too_large", f"file exceeds {s.max_upload_mb} MB limit")
                out.write(chunk)
        try:
            inspect_file(tmp, ext)  # fail fast before registering anything
            dataset_id = register_local_file(reg, tmp, {"source": source_description, "uploaded_via": "api"},
                                             original_name=name)
        except ValidationError as e:
            raise ApiError(422, "invalid_file", str(e)) from e
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return _with_active(reg.get_dataset(dataset_id), None)


@router.get("/{dataset_id}", response_model=Dataset)
def get_dataset(dataset_id: str, reg: Registry = Depends(get_registry)):
    ds = reg.get_dataset(dataset_id)
    if not ds:
        raise ApiError(404, "not_found", "dataset not found")
    return _with_active(ds, (reg.get_active_dataset() or {}).get("dataset_id"))


@router.post("/{dataset_id}/activate", response_model=Dataset)
def activate(dataset_id: str, reg: Registry = Depends(get_registry)):
    ds = reg.get_dataset(dataset_id)
    if not ds:
        raise ApiError(404, "not_found", "dataset not found")
    if ds["status"] != "ready":
        raise ApiError(409, "not_ready", f"dataset status is '{ds['status']}'; run the pipeline first")
    reg.set_active_dataset(dataset_id)
    return _with_active(reg.get_dataset(dataset_id), dataset_id)


@router.get("/{dataset_id}/preview")
def preview(dataset_id: str, reg: Registry = Depends(get_registry)):
    """Schema + first rows, sniffed from the landing copy (no Spark needed)."""
    ds = reg.get_dataset(dataset_id)
    if not ds:
        raise ApiError(404, "not_found", "dataset not found")
    s = get_settings()
    path = (s.landing_dir / ds["stored_filename"]).resolve()
    if s.landing_dir.resolve() not in path.parents or not path.exists():
        raise ApiError(410, "gone", "landing copy no longer available; the Bronze copy is preserved in the lake")
    insp = inspect_file(path, Path(ds["stored_filename"]).suffix)
    return {"dataset_id": dataset_id, "schema": insp.schema_dict(), "columns_shown": insp.columns[:8],
            "preview_rows": insp.preview_rows, "note": "first 5 data rows, first 8 columns"}


@router.get("/{dataset_id}/quality")
def quality(dataset_id: str, reg: Registry = Depends(get_registry)):
    if not reg.get_dataset(dataset_id):
        raise ApiError(404, "not_found", "dataset not found")
    return sr.read_json(dataset_id, "quality_report.json")
