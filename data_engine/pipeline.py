"""Pipeline orchestration. Each step is a function of (spark, registry, dataset_id)
and records its duration and Spark execution metrics. Run via ``scripts/run_job.py``
(directly or from the API's job runner)."""
from __future__ import annotations

import time
from typing import Callable

from pyspark.sql import SparkSession

from config.logging_config import get_logger
from data_engine import catalog, serving
from data_engine.bronze.ingest import ingest_to_bronze
from data_engine.gold.build import build_gold
from data_engine.lake import LakeFS, lake_paths
from data_engine.registry import Registry
from data_engine.silver.transform import build_silver
from data_engine.spark_metrics import collect_execution_summary, last_job_id

log = get_logger(__name__)


def _step_bronze(spark, reg, ds):
    return ingest_to_bronze(spark, reg, ds)


def _step_silver(spark, reg, ds):
    return build_silver(spark, reg, ds).report


def _step_gold(spark, reg, ds):
    return build_gold(spark, reg, ds)


def _step_catalog(spark, reg, ds):
    return {"tables": catalog.register_tables(spark, ds)}


def _step_sql(spark, reg, ds):
    return catalog.run_sample_queries(spark, ds)


def _step_serving(spark, reg, ds):
    return {"exported": serving.export_tables(spark, ds)}


def _step_forecast(spark, reg, ds):
    from forecasting.train import run_forecasting
    return run_forecasting(spark, ds)


def _step_anomalies(spark, reg, ds):
    from anomaly_detection.detect import run_anomaly_detection
    return run_anomaly_detection(spark, ds)


def _step_profiles(spark, reg, ds):
    from forecasting.explain import run_descriptive_explainability
    return run_descriptive_explainability(spark, ds)


def _step_spark_demo(spark, reg, ds):
    from data_engine.spark_demo import run_demo
    return run_demo(spark, ds)


def _step_benchmark(spark, reg, ds):
    from data_engine.benchmarks.bench import run_benchmarks
    return run_benchmarks(spark, ds)


STEPS: dict[str, Callable] = {
    "bronze": _step_bronze,
    "silver": _step_silver,
    "gold": _step_gold,
    "catalog": _step_catalog,
    "sql_samples": _step_sql,
    "serving": _step_serving,
    "anomalies": _step_anomalies,
    "forecast": _step_forecast,
    "explain": _step_profiles,
    "spark_demo": _step_spark_demo,
    "benchmark": _step_benchmark,
}
FULL_PIPELINE = ["bronze", "silver", "gold", "anomalies", "catalog", "serving", "forecast", "explain", "sql_samples", "spark_demo"]


def run_steps(spark: SparkSession, registry: Registry, dataset_id: str, steps: list[str]) -> dict:
    unknown = [s for s in steps if s not in STEPS]
    if unknown:
        raise ValueError(f"unknown steps {unknown}")
    results = {}
    for step in steps:
        t0 = time.perf_counter()
        before = last_job_id(spark)
        log.info("step start", extra={"step": step, "dataset_id": dataset_id})
        output = STEPS[step](spark, registry, dataset_id)
        results[step] = {"seconds": round(time.perf_counter() - t0, 2),
                         "spark": collect_execution_summary(spark, before),
                         "output_summary": _summarise(output)}
        log.info("step done", extra={"step": step, "seconds": results[step]["seconds"]})
    if "serving" in steps or "forecast" in steps or "anomalies" in steps:
        registry.set_active_dataset(dataset_id)
        registry.update_dataset(dataset_id, status="ready")
    results["storage"] = storage_summary(spark, dataset_id)
    serving.write_json(dataset_id, f"pipeline_run_{int(time.time())}.json", results)
    return results


def storage_summary(spark: SparkSession, dataset_id: str) -> dict:
    p = lake_paths()
    fs = LakeFS(spark, p.root)
    out = {"lake_root": p.root, "filesystem": fs.scheme(), "layers": {}}
    for name, path in (("bronze", p.bronze_dataset(dataset_id)), ("silver", p.silver_readings(dataset_id)),
                       ("silver_rejected", p.silver_rejected(dataset_id)),
                       ("gold", f"{p.root}/gold/dataset_id={dataset_id}")):
        out["layers"][name] = fs.du(path)
    try:
        out["capacity"] = fs.status()
    except Exception as e:  # noqa: BLE001 - capacity is informational; report why it is missing
        out["capacity"] = {"error": type(e).__name__}
    return out


def _summarise(output) -> dict:
    if isinstance(output, dict):
        keep = {}
        for k, v in output.items():
            if isinstance(v, (int, float, str, bool)) or v is None:
                keep[k] = v
            elif isinstance(v, list) and len(v) <= 20:
                keep[k] = v
            elif isinstance(v, dict) and len(str(v)) < 4000:
                keep[k] = v
        return keep
    return {"value": str(output)[:500]}
