"""Collect real execution information from Spark's monitoring REST API
(the same data the Spark UI shows): jobs, stages, tasks, shuffle bytes, durations."""
from __future__ import annotations

import requests
from pyspark.sql import SparkSession


def _session() -> requests.Session:
    s = requests.Session()
    s.trust_env = False  # local UI, never through a proxy
    return s


def ui_base(spark: SparkSession) -> str | None:
    url = spark.sparkContext.uiWebUrl
    return url.rstrip("/") if url else None


def collect_execution_summary(spark: SparkSession, since_job_id: int = -1) -> dict:
    """Summarise jobs with id > since_job_id. Returns {} if the UI is disabled."""
    base = ui_base(spark)
    if not base:
        return {"available": False, "reason": "Spark UI disabled"}
    app_id = spark.sparkContext.applicationId
    http = _session()
    try:
        jobs = http.get(f"{base}/api/v1/applications/{app_id}/jobs", timeout=10).json()
        stages = http.get(f"{base}/api/v1/applications/{app_id}/stages", timeout=10).json()
    except (requests.RequestException, ValueError) as e:
        return {"available": False, "reason": f"Spark REST API unreachable: {type(e).__name__}"}
    jobs = [j for j in jobs if j["jobId"] > since_job_id]
    stage_ids = {sid for j in jobs for sid in j.get("stageIds", [])}
    st = [s for s in stages if s["stageId"] in stage_ids and s.get("status") == "COMPLETE"]
    return {
        "available": True,
        "application_id": app_id,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "jobs": len(jobs),
        "stages": len(st),
        "tasks": sum(s.get("numCompleteTasks", 0) for s in st),
        "failed_tasks": sum(s.get("numFailedTasks", 0) for s in st),
        "input_bytes": sum(s.get("inputBytes", 0) for s in st),
        "input_records": sum(s.get("inputRecords", 0) for s in st),
        "output_bytes": sum(s.get("outputBytes", 0) for s in st),
        "output_records": sum(s.get("outputRecords", 0) for s in st),
        "shuffle_read_bytes": sum(s.get("shuffleReadBytes", 0) for s in st),
        "shuffle_write_bytes": sum(s.get("shuffleWriteBytes", 0) for s in st),
        "spill_disk_bytes": sum(s.get("diskBytesSpilled", 0) for s in st),
        "executor_run_time_ms": sum(s.get("executorRunTime", 0) for s in st),
        "top_stages": sorted(
            [{"stage_id": s["stageId"], "name": s.get("name", "")[:120], "tasks": s.get("numTasks"),
              "executor_run_time_ms": s.get("executorRunTime"), "input_records": s.get("inputRecords"),
              "shuffle_read_bytes": s.get("shuffleReadBytes"), "shuffle_write_bytes": s.get("shuffleWriteBytes")}
             for s in st], key=lambda x: -(x["executor_run_time_ms"] or 0))[:8],
    }


def last_job_id(spark: SparkSession) -> int:
    ids = spark.sparkContext.statusTracker().getJobIdsForGroup(None)
    return max(ids) if ids else -1


def executor_info(spark: SparkSession) -> list[dict]:
    base = ui_base(spark)
    if not base:
        return []
    try:
        ex = _session().get(f"{base}/api/v1/applications/{spark.sparkContext.applicationId}/executors",
                            timeout=10).json()
    except (requests.RequestException, ValueError):
        return []
    return [{"id": e["id"], "host": e["hostPort"], "cores": e["totalCores"], "max_memory_bytes": e["maxMemory"],
             "completed_tasks": e["completedTasks"], "total_duration_ms": e["totalDuration"]} for e in ex]
