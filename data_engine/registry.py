"""Operational metadata store (SQLite): datasets, ingestion history, jobs, and alert
investigation status. Analytical data never lives here - only metadata.
All statements are parameterised."""
from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from config.settings import get_settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS datasets (
    dataset_id TEXT PRIMARY KEY,
    source_filename TEXT NOT NULL,
    stored_filename TEXT NOT NULL,
    source_format TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    uploaded_at TEXT NOT NULL,
    status TEXT NOT NULL,
    schema_json TEXT,
    source_metadata_json TEXT,
    bronze_path TEXT,
    record_count INTEGER,
    message TEXT
);
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    job_type TEXT NOT NULL,
    dataset_id TEXT,
    params_json TEXT,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    pid INTEGER,
    log_path TEXT,
    metrics_json TEXT,
    error TEXT
);
CREATE TABLE IF NOT EXISTS alert_status (
    alert_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    note TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS active_dataset (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    dataset_id TEXT NOT NULL,
    activated_at TEXT NOT NULL
);
"""

JOB_STATES = ("queued", "running", "succeeded", "failed", "timeout")
ALERT_STATES = ("open", "investigating", "explained", "confirmed_issue", "false_positive")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Registry:
    def __init__(self, db_path: Path | None = None):
        self.db_path = Path(db_path or get_settings().registry_db)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as c:
            c.executescript(SCHEMA)

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    # ---------------- datasets ----------------
    def add_dataset(self, *, source_filename: str, stored_filename: str, source_format: str,
                    sha256: str, size_bytes: int, schema: dict, source_metadata: dict,
                    dataset_id: str | None = None) -> str:
        dataset_id = dataset_id or f"ds_{datetime.now(timezone.utc):%Y%m%d%H%M%S}_{uuid.uuid4().hex[:6]}"
        with self._conn() as c:
            c.execute(
                "INSERT INTO datasets (dataset_id, source_filename, stored_filename, source_format, sha256,"
                " size_bytes, uploaded_at, status, schema_json, source_metadata_json)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (dataset_id, source_filename, stored_filename, source_format, sha256, size_bytes,
                 now_iso(), "uploaded", json.dumps(schema), json.dumps(source_metadata)))
        return dataset_id

    def update_dataset(self, dataset_id: str, **fields: Any) -> None:
        allowed = {"status", "bronze_path", "record_count", "message"}
        bad = set(fields) - allowed
        if bad:
            raise ValueError(f"cannot update dataset fields {bad}")
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)  # keys validated against allow-list
        with self._conn() as c:
            c.execute(f"UPDATE datasets SET {cols} WHERE dataset_id = ?", (*fields.values(), dataset_id))

    def get_dataset(self, dataset_id: str) -> dict | None:
        with self._conn() as c:
            row = c.execute("SELECT * FROM datasets WHERE dataset_id = ?", (dataset_id,)).fetchone()
        return _decode(dict(row)) if row else None

    def list_datasets(self) -> list[dict]:
        with self._conn() as c:
            rows = c.execute("SELECT * FROM datasets ORDER BY uploaded_at DESC").fetchall()
        return [_decode(dict(r)) for r in rows]

    def set_active_dataset(self, dataset_id: str) -> None:
        with self._conn() as c:
            c.execute("INSERT INTO active_dataset (id, dataset_id, activated_at) VALUES (1, ?, ?)"
                      " ON CONFLICT(id) DO UPDATE SET dataset_id = excluded.dataset_id,"
                      " activated_at = excluded.activated_at", (dataset_id, now_iso()))

    def get_active_dataset(self) -> dict | None:
        with self._conn() as c:
            row = c.execute("SELECT * FROM active_dataset WHERE id = 1").fetchone()
        return dict(row) if row else None

    # ---------------- jobs ----------------
    def create_job(self, job_type: str, dataset_id: str | None, params: dict) -> str:
        job_id = f"job_{uuid.uuid4().hex[:12]}"
        with self._conn() as c:
            c.execute("INSERT INTO jobs (job_id, job_type, dataset_id, params_json, status, created_at)"
                      " VALUES (?,?,?,?,?,?)",
                      (job_id, job_type, dataset_id, json.dumps(params), "queued", now_iso()))
        return job_id

    def update_job(self, job_id: str, **fields: Any) -> None:
        allowed = {"status", "started_at", "finished_at", "pid", "log_path", "metrics_json", "error"}
        bad = set(fields) - allowed
        if bad:
            raise ValueError(f"cannot update job fields {bad}")
        if "status" in fields and fields["status"] not in JOB_STATES:
            raise ValueError(f"invalid job status {fields['status']}")
        if "metrics_json" in fields and not isinstance(fields["metrics_json"], str):
            fields["metrics_json"] = json.dumps(fields["metrics_json"], default=str)
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._conn() as c:
            c.execute(f"UPDATE jobs SET {cols} WHERE job_id = ?", (*fields.values(), job_id))

    def get_job(self, job_id: str) -> dict | None:
        with self._conn() as c:
            row = c.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        return _decode(dict(row)) if row else None

    def list_jobs(self, limit: int = 50, offset: int = 0) -> list[dict]:
        with self._conn() as c:
            rows = c.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ? OFFSET ?",
                             (limit, offset)).fetchall()
        return [_decode(dict(r)) for r in rows]

    def count_running_jobs(self) -> int:
        with self._conn() as c:
            return int(c.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','running')").fetchone()[0])

    # ---------------- alert investigation status ----------------
    def set_alert_status(self, alert_id: str, status: str, note: str | None) -> None:
        if status not in ALERT_STATES:
            raise ValueError(f"invalid alert status {status}")
        with self._conn() as c:
            c.execute("INSERT INTO alert_status (alert_id, status, note, updated_at) VALUES (?,?,?,?)"
                      " ON CONFLICT(alert_id) DO UPDATE SET status = excluded.status, note = excluded.note,"
                      " updated_at = excluded.updated_at", (alert_id, status, note, now_iso()))

    def alert_statuses(self) -> dict[str, dict]:
        with self._conn() as c:
            rows = c.execute("SELECT * FROM alert_status").fetchall()
        return {r["alert_id"]: dict(r) for r in rows}


def _decode(row: dict) -> dict:
    for k in list(row):
        if k.endswith("_json") and row[k]:
            row[k.removesuffix("_json")] = json.loads(row.pop(k))
        elif k.endswith("_json"):
            row[k.removesuffix("_json")] = None
            row.pop(k)
    return row
