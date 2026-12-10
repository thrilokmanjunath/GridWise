import pytest

from data_engine.registry import Registry


def test_job_lifecycle(tmp_path):
    r = Registry(tmp_path / "r.sqlite3")
    j = r.create_job("pipeline", "ds1", {"steps": "full"})
    assert r.get_job(j)["status"] == "queued"
    r.update_job(j, status="running")
    assert r.count_running_jobs() == 1
    r.update_job(j, status="succeeded", metrics_json={"a": 1})
    assert r.get_job(j)["metrics"] == {"a": 1}
    with pytest.raises(ValueError):
        r.update_job(j, status="bogus")
    with pytest.raises(ValueError):
        r.update_job(j, job_type="x")  # not an updatable column (prevents SQL injection via keys)


def test_alert_status(tmp_path):
    r = Registry(tmp_path / "r.sqlite3")
    r.set_alert_status("abc", "investigating", "note'; DROP TABLE jobs;--")
    assert r.alert_statuses()["abc"]["note"].startswith("note'")
    assert r.list_jobs() == []  # table still exists: parameterised SQL
    with pytest.raises(ValueError):
        r.set_alert_status("abc", "fixed", None)
