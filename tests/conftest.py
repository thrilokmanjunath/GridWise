"""Test configuration. All tests run against an isolated temporary workspace (local
file-system lake, separate registry/metastore), never the real project data."""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

_TMP = Path(tempfile.mkdtemp(prefix="gridwise_test_"))
os.environ.update({
    "GRIDWISE_ENVIRONMENT": "test",
    "GRIDWISE_LAKE_ROOT": f"file://{_TMP}/lake",
    "GRIDWISE_VAR_DIR": str(_TMP),
    "GRIDWISE_LANDING_DIR": str(_TMP / "landing"),
    "GRIDWISE_SERVING_DIR": str(_TMP / "serving"),
    "GRIDWISE_MODELS_DIR": str(_TMP / "models"),
    "GRIDWISE_LOGS_DIR": str(_TMP / "logs"),
    "GRIDWISE_METASTORE_DIR": str(_TMP / "metastore"),
    "GRIDWISE_REGISTRY_DB": str(_TMP / "registry.sqlite3"),
    "GRIDWISE_SPARK_MASTER": "local[2]",
    "GRIDWISE_SPARK_DRIVER_MEMORY": "2g",
    "GRIDWISE_SPARK_SHUFFLE_PARTITIONS": "4",
    "GRIDWISE_SPARK_UI_PORT": "4060",
    "GRIDWISE_FORECAST_METERS": "2",
    "GRIDWISE_MAX_UPLOAD_MB": "50",
})


@pytest.fixture(scope="session")
def tmp_root() -> Path:
    return _TMP


@pytest.fixture(scope="session")
def spark():
    from data_engine.spark_session import build_spark

    s = build_spark("gridwise-tests")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def registry():
    from data_engine.registry import Registry

    return Registry()


@pytest.fixture(scope="session")
def processed_dataset(spark, registry, tmp_root):
    """Synthetic 3-meter, 4-year dataset (with injected errors) run through the whole
    Spark pipeline once per test session. Returns (dataset_id, truth_dataframe)."""
    from data_engine.bronze.ingest import register_local_file
    from data_engine.pipeline import FULL_PIPELINE, run_steps
    from tests.fixtures import synthetic_uci_file

    src = tmp_root / "synthetic_uci.txt"
    truth = synthetic_uci_file(src, meters=3, inject_errors=True)
    ds = register_local_file(registry, src, {"source": "TEST FIXTURE (synthetic)"}, dataset_id="ds_test")
    run_steps(spark, registry, ds, FULL_PIPELINE)
    return ds, truth
