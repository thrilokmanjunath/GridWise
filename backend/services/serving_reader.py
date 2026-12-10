"""Read-only access to the serving mart of the active dataset. Only files below
settings.serving_dir are ever opened (paths are built from validated identifiers)."""
from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path

import pandas as pd
import pyarrow.dataset as pads

from config.settings import get_settings
from data_engine.registry import Registry

_ID = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")


class NotReady(Exception):
    """Requested analytical output has not been produced yet."""


class NotFound(Exception):
    pass


def _safe(identifier: str) -> str:
    if not _ID.match(identifier):
        raise ValueError("invalid identifier")
    return identifier


def active_dataset_id(registry: Registry) -> str:
    a = registry.get_active_dataset()
    if not a:
        raise NotReady("no dataset has been processed yet - upload a dataset and run the pipeline")
    return a["dataset_id"]


def base_dir(dataset_id: str) -> Path:
    root = get_settings().serving_dir.resolve()
    p = (root / _safe(dataset_id)).resolve()
    if root not in p.parents:
        raise PermissionError("path outside serving directory")
    return p


def _path(dataset_id: str, name: str) -> Path:
    p = (base_dir(dataset_id) / name).resolve()
    if base_dir(dataset_id) not in p.parents and p != base_dir(dataset_id):
        raise PermissionError("path outside serving directory")
    return p


def _mtime(p: Path) -> float:
    if not p.exists():
        return -1.0
    if p.is_dir():
        return max((f.stat().st_mtime for f in p.rglob("*") if f.is_file()), default=p.stat().st_mtime)
    return p.stat().st_mtime


@lru_cache(maxsize=64)
def _read_table_cached(path: str, mtime: float) -> pd.DataFrame:  # mtime is part of the cache key
    return pads.dataset(path, format="parquet", partitioning="hive").to_table().to_pandas()


def read_table(dataset_id: str, table: str) -> pd.DataFrame:
    p = _path(dataset_id, _safe(table))
    if not p.exists():
        raise NotReady(f"table '{table}' not available for dataset {dataset_id}; run the pipeline")
    return _naive(_read_table_cached(str(p), _mtime(p)).copy())


def read_filtered(dataset_id: str, table: str, filter_expr) -> pd.DataFrame:
    """Predicate pushdown into the partitioned Parquet (e.g. one meter of meter_hourly)."""
    p = _path(dataset_id, _safe(table))
    if not p.exists():
        raise NotReady(f"table '{table}' not available for dataset {dataset_id}; run the pipeline")
    return _naive(pads.dataset(str(p), format="parquet", partitioning="hive").to_table(filter=filter_expr).to_pandas())


def read_json(dataset_id: str, name: str) -> dict | list:
    p = _path(dataset_id, name)
    if not p.exists():
        raise NotReady(f"'{name}' not available for dataset {dataset_id}; run the pipeline")
    return json.loads(p.read_text())


def read_parquet_file(dataset_id: str, name: str) -> pd.DataFrame:
    p = _path(dataset_id, name)
    if not p.exists():
        raise NotReady(f"'{name}' not available for dataset {dataset_id}; run the pipeline")
    return _naive(pd.read_parquet(p))


def latest_pipeline_runs(dataset_id: str) -> list[dict]:
    d = base_dir(dataset_id)
    if not d.exists():
        return []
    runs = sorted(d.glob("pipeline_run_*.json"))
    return [{"file": r.name, **json.loads(r.read_text())} for r in runs]


def _naive(df: pd.DataFrame) -> pd.DataFrame:
    """Spark writes TIMESTAMP as UTC-adjusted; the stored UTC rendering IS the local wall
    clock (see spark_session.py), so drop the tz marker without shifting."""
    for c in df.columns:
        if isinstance(df[c].dtype, pd.DatetimeTZDtype):
            df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None)
        if c == "meter_id" and isinstance(df[c].dtype, pd.CategoricalDtype):
            df[c] = df[c].astype(str)
    return df
