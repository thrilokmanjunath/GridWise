"""API integration tests against the serving mart produced by the real Spark pipeline
(session fixture). Dashboard pages call exactly these endpoints."""
import pytest
from fastapi.testclient import TestClient


@pytest.fixture(scope="module")
def client(processed_dataset):
    from backend.main import create_app

    with TestClient(create_app()) as c:
        yield c


def test_health(client):
    h = client.get("/api/health").json()
    assert h["status"] == "ok" and h["active_dataset"] == "ds_test" and h["lake_mode"] == "local"


def test_overview_matches_gold(client, spark):
    from pyspark.sql import functions as F

    from data_engine.lake import lake_paths

    ov = client.get("/api/analytics/overview").json()
    gold_total = spark.read.parquet(lake_paths().gold("ds_test", "meter_summary")).agg(F.sum("total_energy_kwh")).first()[0]
    assert ov["kpis"]["total_energy_kwh"] == pytest.approx(gold_total, rel=1e-9)
    assert sum(m["energy_kwh"] for m in ov["monthly_trend"]) == pytest.approx(gold_total, rel=1e-9)
    m = client.get("/api/analytics/overview", params={"meter_id": "MT_001"}).json()
    assert 0 < m["kpis"]["load_factor"] <= 1


def test_load_curve_filters_affect_results(client):
    a = client.get("/api/analytics/load-curves", params={"scope": "meter", "entity_id": "MT_001",
                                                          "start": "2014-01-01", "end": "2014-01-07"}).json()
    b = client.get("/api/analytics/load-curves", params={"scope": "meter", "entity_id": "MT_001",
                                                          "start": "2014-01-01", "end": "2014-01-14"}).json()
    assert len(a["points"]) == 7 * 24 and len(b["points"]) == 14 * 24
    d = client.get("/api/analytics/load-curves", params={"scope": "portfolio", "resolution": "daily",
                                                          "start": "2014-01-01", "end": "2014-01-31"}).json()
    assert len(d["points"]) == 31


def test_validation_errors_are_consistent(client):
    r = client.get("/api/analytics/load-curves", params={"scope": "meter"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_request"
    r = client.get("/api/analytics/daily", params={"meter_id": "../etc"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"
    r = client.get("/api/analytics/daily", params={"meter_id": "MT_999"})
    assert r.status_code == 404


def test_forecast_endpoint(client):
    info = client.get("/api/forecast").json()
    m = info["meters"][0]
    f = client.get("/api/forecast", params={"meter_id": m, "horizon_h": 24, "start": "2014-08-01", "end": "2014-08-07"}).json()
    assert len(f["test_predictions"]) > 0
    assert all(p["hour_start"] > info["split"]["validation_end"] for p in f["test_predictions"])
    assert len(f["future"]) == 24
    assert client.get("/api/forecast", params={"meter_id": "MT_999"}).status_code == 404


def test_anomalies_pagination_filter_and_status(client):
    page = client.get("/api/anomalies", params={"limit": 5}).json()
    assert page["total"] >= len(page["items"])
    if not page["items"]:
        pytest.skip("fixture produced no alerts")
    a = page["items"][0]
    filtered = client.get("/api/anomalies", params={"severity": a["severity"], "limit": 1000}).json()
    assert all(x["severity"] == a["severity"] for x in filtered["items"])
    d = client.get(f"/api/anomalies/{a['alert_id']}").json()
    assert d["alert"]["meter_id"] == a["meter_id"] and len(d["context_hourly"]) > 0
    r = client.patch(f"/api/anomalies/{a['alert_id']}", json={"status": "investigating", "note": "checked"})
    assert r.status_code == 200
    assert client.get(f"/api/anomalies/{a['alert_id']}").json()["alert"]["status"] == "investigating"
    assert client.patch(f"/api/anomalies/{a['alert_id']}", json={"status": "fixed"}).status_code == 422


def test_simulation_endpoint_conserves_energy(client):
    body = {"scope": "meter", "entity_id": "MT_002", "start_date": "2014-03-03", "end_date": "2014-03-09",
            "flexible_share": 0.3, "peak_cap_kw": None}
    r = client.post("/api/optimisation/simulate", json=body).json()
    s = r["summary"]
    assert s["days"] == 7
    assert s["optimised_energy_kwh"] == pytest.approx(s["baseline_energy_kwh"], rel=1e-9)
    assert all(c["passed"] for c in r["constraint_checks"])
    assert r["impact"]["cost"]["available"] is False
    bad = dict(body, target_hours=[18])
    assert client.post("/api/optimisation/simulate", json=bad).status_code == 422
    too_long = dict(body, end_date="2014-12-31")
    assert client.post("/api/optimisation/simulate", json=too_long).status_code == 422


@pytest.mark.parametrize("kind", ["data_quality", "energy_summary", "forecast_evaluation", "anomalies"])
@pytest.mark.parametrize("fmt", ["csv", "md", "json"])
def test_report_exports(client, kind, fmt):
    r = client.get(f"/api/reports/{kind}", params={"format": fmt})
    assert r.status_code == 200 and len(r.content) > 50
    assert "attachment" in r.headers["content-disposition"]


def test_upload_rejects_bad_files(client):
    r = client.post("/api/datasets", files={"file": ("evil.exe", b"MZ\x00\x00")})
    assert r.status_code == 422
    r = client.post("/api/datasets", files={"file": ("x.csv", b"a,b\n1,2\n")})
    assert r.status_code == 422 and "missing required columns" in r.json()["error"]["message"]
    r = client.post("/api/datasets", files={"file": ("../../x.csv", b"timestamp,meter_id,demand_kw\n2014-01-01 00:15:00,A,1\n")})
    assert r.status_code == 201 and r.json()["source_filename"] == "x.csv"


def test_errors_do_not_leak_internals(client):
    r = client.get("/api/reports/does_not_exist")
    assert r.status_code == 404
    assert "Traceback" not in r.text and "/home" not in r.text and "/tmp" not in r.text
