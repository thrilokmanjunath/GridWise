"""End-to-end workflow through the public API, with the pipeline executed as a real
background job (separate process running Spark), exactly as the dashboard does it."""
import time

import pytest
from fastapi.testclient import TestClient

from tests.fixtures import synthetic_uci_file


@pytest.mark.e2e
def test_full_workflow(tmp_root):
    from backend.main import create_app

    with TestClient(create_app()) as c:
        # 1. reject an invalid dataset
        assert c.post("/api/datasets", files={"file": ("bad.csv", b"foo;bar\n1;2\n")}).status_code == 422
        # 2. upload a valid dataset
        src = tmp_root / "e2e_upload.txt"
        synthetic_uci_file(src, meters=2, start="2012-06-01 00:15:00", seed=11, late_start_days=0)
        with src.open("rb") as f:
            r = c.post("/api/datasets", files={"file": ("e2e_upload.txt", f)}, data={"source_description": "e2e fixture"})
        assert r.status_code == 201, r.text
        ds = r.json()["dataset_id"]
        # 3. inspect schema
        pv = c.get(f"/api/datasets/{ds}/preview").json()
        assert pv["schema"]["source_format"] == "uci_wide" and pv["schema"]["n_meters_declared"] == 2
        # 4-10. Bronze, Silver, Gold, analytics, forecasting, anomalies as one background job
        job = c.post("/api/processing/jobs", json={"dataset_id": ds, "steps": "full"}).json()
        assert job["status"] == "queued"
        assert c.post("/api/processing/jobs", json={"dataset_id": ds}).status_code == 409  # concurrency limit
        t0 = time.time()
        while time.time() - t0 < 1800:
            j = c.get(f"/api/processing/jobs/{job['job_id']}").json()
            if j["status"] not in ("queued", "running"):
                break
            time.sleep(5)
        assert j["status"] == "succeeded", j.get("error") or "\n".join(j["log_tail"])
        assert c.get("/api/health").json()["active_dataset"] == ds  # dashboard switches to the new dataset
        q = c.get(f"/api/datasets/{ds}/quality").json()
        assert q["rejected_readings"] == 0 and q["meters_total"] == 2
        ov = c.get("/api/analytics/overview").json()
        assert ov["dataset_id"] == ds and ov["kpis"]["total_energy_kwh"] > 0
        assert c.get("/api/forecast").json()["meters"]
        assert c.get("/api/anomalies").status_code == 200
        sim = c.post("/api/optimisation/simulate", json={"scope": "meter", "entity_id": "MT_001",
                                                         "start_date": "2014-05-05", "end_date": "2014-05-11"}).json()
        assert sim["summary"]["peak_reduction_kw"] >= 0
        # 12. export reports
        for kind in ("data_quality", "energy_summary", "forecast_evaluation", "anomalies"):
            assert c.get(f"/api/reports/{kind}", params={"format": "md"}).status_code == 200
        rep = c.post("/api/reports/optimisation", params={"format": "md"},
                     json={"scope": "meter", "entity_id": "MT_001", "start_date": "2014-05-05", "end_date": "2014-05-11"})
        assert rep.status_code == 200 and b"Constraint checks" in rep.content
