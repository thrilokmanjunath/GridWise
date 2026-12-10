"""Background job execution. Spark work runs in a separate OS process
(``python -m scripts.run_job``) so API requests never block on Spark. The job
registry records state; a watchdog thread enforces the configured timeout."""
from __future__ import annotations

import os
import subprocess
import sys
import threading
import time

from config.logging_config import get_logger
from config.settings import PROJECT_ROOT, get_settings
from data_engine.registry import Registry, now_iso

log = get_logger(__name__)
_lock = threading.Lock()


class JobRejected(Exception):
    pass


def _pid_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def reconcile_orphans(registry: Registry) -> int:
    """On API start-up: jobs left 'running'/'queued' by a dead process are marked failed."""
    n = 0
    for j in registry.list_jobs(limit=500):
        if j["status"] in ("running", "queued") and not _pid_alive(j.get("pid")):
            registry.update_job(j["job_id"], status="failed", finished_at=now_iso(),
                                error="job process no longer running (API restarted or process killed)")
            n += 1
    return n


def submit(registry: Registry, job_type: str, dataset_id: str, steps: list[str] | str) -> str:
    s = get_settings()
    with _lock:
        if registry.count_running_jobs() >= s.max_concurrent_jobs:
            raise JobRejected(f"a job is already running (limit {s.max_concurrent_jobs}); wait for it to finish")
        steps_arg = steps if isinstance(steps, str) else ",".join(steps)
        job_id = registry.create_job(job_type, dataset_id, {"steps": steps_arg})
        log_path = s.logs_dir / f"{job_id}.log"
        cmd = [sys.executable, "-m", "scripts.run_job", job_type, "--dataset-id", dataset_id, "--job-id", job_id]
        if job_type == "pipeline":
            cmd += ["--steps", steps_arg]
        with log_path.open("w") as logf:
            proc = subprocess.Popen(cmd, cwd=PROJECT_ROOT, stdout=logf, stderr=subprocess.STDOUT,  # noqa: S603
                                    env={**os.environ}, start_new_session=True)
        registry.update_job(job_id, pid=proc.pid, log_path=str(log_path))
    threading.Thread(target=_watch, args=(registry, job_id, proc, s.job_timeout_seconds), daemon=True).start()
    log.info("job submitted", extra={"job_id": job_id, "job_type": job_type, "dataset_id": dataset_id})
    return job_id


def _watch(registry: Registry, job_id: str, proc: subprocess.Popen, timeout: int) -> None:
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        registry.update_job(job_id, status="timeout", finished_at=now_iso(),
                            error=f"exceeded configured timeout of {timeout}s")
        return
    job = registry.get_job(job_id)
    if job and job["status"] in ("queued", "running"):
        # process ended without recording a final state (e.g. crashed before start-up finished)
        registry.update_job(job_id, status="failed" if rc else "succeeded", finished_at=now_iso(),
                            error=None if rc == 0 else f"process exited with code {rc}")


def tail_log(job: dict, max_lines: int = 60) -> list[str]:
    path = job.get("log_path")
    if not path or not os.path.exists(path):
        return []
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        f.seek(max(0, size - 64_000))
        lines = f.read().decode("utf-8", "replace").splitlines()
    # drop Spark's console progress bars; strip absolute paths from what the UI shows
    lines = [ln for ln in lines if not ln.startswith("[Stage")]
    root = str(PROJECT_ROOT)
    return [ln.replace(root, "<project>") for ln in lines[-max_lines:]]


def wait_for(registry: Registry, job_id: str, timeout: float = 3600, poll: float = 2.0) -> dict:
    """Helper for scripts/tests."""
    t = time.time()
    while time.time() - t < timeout:
        j = registry.get_job(job_id)
        if j and j["status"] not in ("queued", "running"):
            return j
        time.sleep(poll)
    raise TimeoutError(job_id)
