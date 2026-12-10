"""CLI entry point for pipeline jobs. The API job runner launches this as a separate
process so long Spark work never blocks API requests.

Examples:
  python -m scripts.run_job register --file var/datasets/LD2011_2014.txt
  python -m scripts.run_job pipeline --dataset-id ds_x --steps bronze,silver,gold
  python -m scripts.run_job benchmark --dataset-id ds_x
"""
from __future__ import annotations

import argparse
import json
import sys
import traceback
from pathlib import Path

from config.logging_config import get_logger
from data_engine.registry import Registry, now_iso

log = get_logger("run_job")

UCI_METADATA = {
    "source": "UCI Machine Learning Repository - ElectricityLoadDiagrams20112014",
    "url": "https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014",
    "doi": "10.24432/C58C86",
    "license": "CC BY 4.0",
    "measurement": "mean kW per 15-min interval; timestamp = interval end; Portuguese local time",
}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("register")
    r.add_argument("--file", type=Path, required=True)
    r.add_argument("--dataset-id")
    r.add_argument("--uci", action="store_true", help="attach UCI provenance metadata")
    p = sub.add_parser("pipeline")
    p.add_argument("--dataset-id", required=True)
    p.add_argument("--steps", default="full")
    p.add_argument("--job-id")
    b = sub.add_parser("benchmark")
    b.add_argument("--dataset-id", required=True)
    b.add_argument("--job-id")
    b.add_argument("--repeats", type=int, default=3)
    a = ap.parse_args(argv)

    reg = Registry()
    if a.cmd == "register":
        from data_engine.bronze.ingest import register_local_file
        ds = register_local_file(reg, a.file, UCI_METADATA if a.uci else {"source": "local file"},
                                 dataset_id=a.dataset_id)
        print(ds)
        return 0

    job_id = a.job_id
    if job_id:
        reg.update_job(job_id, status="running", started_at=now_iso())
    from data_engine.spark_session import build_spark
    spark = build_spark(f"gridwise-{a.cmd}")
    try:
        if a.cmd == "pipeline":
            from data_engine.pipeline import FULL_PIPELINE, run_steps
            steps = FULL_PIPELINE if a.steps == "full" else [s.strip() for s in a.steps.split(",") if s.strip()]
            result = run_steps(spark, reg, a.dataset_id, steps)
        else:
            from data_engine.benchmarks.bench import run_benchmarks
            result = run_benchmarks(spark, a.dataset_id, repeats=a.repeats)
        if job_id:
            reg.update_job(job_id, status="succeeded", finished_at=now_iso(), metrics_json=result)
        print(json.dumps({"status": "succeeded"}, default=str))
        return 0
    except Exception as e:  # noqa: BLE001 - top-level job boundary: record, log, non-zero exit
        log.error("job failed", extra={"job_id": job_id, "error": repr(e)})
        traceback.print_exc()
        if job_id:
            reg.update_job(job_id, status="failed", finished_at=now_iso(), error=f"{type(e).__name__}: {e}"[:2000])
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
