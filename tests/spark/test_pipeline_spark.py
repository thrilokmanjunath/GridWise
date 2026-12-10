"""Spark pipeline tests on a synthetic fixture with known values and injected errors.
Gold outputs are checked against an independent Pandas reference computation."""
import json

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import functions as F

from data_engine.lake import LakeFS, lake_paths


@pytest.fixture(scope="module")
def ds(processed_dataset):
    return processed_dataset


def test_bronze_preserves_original_bytes(spark, registry, ds, tmp_root):
    ds_id, _ = ds
    d = registry.get_dataset(ds_id)
    fs = LakeFS(spark, lake_paths().root)
    assert fs.du(d["bronze_path"])["bytes"] == (tmp_root / "synthetic_uci.txt").stat().st_size
    manifest = json.loads(fs.read_text(f"{lake_paths().bronze_dataset(ds_id)}/_manifest.json"))
    for key in ("source_filename", "dataset_id", "ingested_at", "sha256", "schema", "record_count", "status"):
        assert key in manifest
    # 140256 grid rows + 1 duplicated row + 1 off-grid row
    assert manifest["record_count"] == 140256 + 2


def test_rejections_with_reasons(spark, ds):
    ds_id, _ = ds
    rej = spark.read.parquet(lake_paths().silver_rejected(ds_id))
    reasons = {r["reject_reason"]: r["count"] for r in rej.groupBy("reject_reason").count().collect()}
    assert reasons == {"invalid_value": 1, "negative_demand": 1, "off_grid_timestamp": 3, "duplicate": 3}


def test_quality_report_counts(spark, ds):
    ds_id, _ = ds
    fs = LakeFS(spark, lake_paths().root)
    q = json.loads(fs.read_text(f"{lake_paths().silver_quality(ds_id)}/quality_report.json"))
    assert q["long_readings_total"] == (140256 + 2) * 3
    assert q["rejected_readings"] == 8
    assert q["duplicate_readings"] == 3
    assert q["valid_readings"] == q["long_readings_total"] - 8
    assert q["missing_intervals"] == 2  # the invalid and the negative reading leave gaps
    assert q["meters_late_start"] == 1
    assert q["quality_flags"]["pre_commissioning"] == 60 * 96


def test_silver_units_and_flags(spark, ds):
    ds_id, truth = ds
    s = spark.read.parquet(lake_paths().silver_readings(ds_id))
    r = s.filter((F.col("meter_id") == "MT_001")).orderBy("interval_end").limit(3).collect()
    assert r[0]["interval_end"].strftime("%Y-%m-%d %H:%M") == "2011-01-01 00:15"
    assert r[0]["interval_start"].strftime("%Y-%m-%d %H:%M") == "2011-01-01 00:00"
    assert r[0]["energy_kwh"] == pytest.approx(r[0]["demand_kw"] * 0.25)
    t0 = truth[(truth.meter_id == "MT_001")].sort_values("timestamp").iloc[0]["kw"]
    assert r[0]["demand_kw"] == pytest.approx(t0)
    pre = s.filter((F.col("meter_id") == "MT_003") & (F.col("quality_flag") == "pre_commissioning"))
    assert pre.filter("is_analysable").count() == 0


def test_partitioning_and_parquet_roundtrip(spark, ds):
    ds_id, _ = ds
    fs = LakeFS(spark, lake_paths().root)
    dirs = fs.list_dir(lake_paths().silver_readings(ds_id))
    years = sorted(d.split("year=")[-1] for d in dirs if "year=" in d)
    assert years == ["2011", "2012", "2013", "2014"]
    months = fs.list_dir([d for d in dirs if "year=2014" in d][0])
    assert len([m for m in months if "month=" in m]) == 12
    df = spark.read.parquet(lake_paths().silver_readings(ds_id))
    assert "year" in df.columns and "month" in df.columns
    plan = df.filter("year = 2014 AND month = 1")._jdf.queryExecution().executedPlan().toString()
    assert "PartitionFilters" in plan and "month" in plan  # partition pruning applied


def test_gold_matches_pandas_reference(spark, ds):
    """Independent reference: hourly/daily energy from the raw truth table in Pandas."""
    ds_id, truth = ds
    t = truth[truth.meter_id == "MT_002"].copy()
    t["interval_start"] = t["timestamp"] - pd.Timedelta(minutes=15)
    t["kwh"] = t["kw"] * 0.25
    ref_daily = t.groupby(t["interval_start"].dt.date)["kwh"].sum()
    gold = (spark.read.parquet(lake_paths().gold(ds_id, "meter_daily")).filter("meter_id = 'MT_002'")
            .select("date", "energy_kwh", "peak_kw").toPandas().set_index("date").sort_index())
    for d in [pd.Timestamp("2012-05-17").date(), pd.Timestamp("2014-12-31").date()]:
        assert gold.loc[d, "energy_kwh"] == pytest.approx(ref_daily.loc[d], rel=1e-9)
    ref_peak = t[t["interval_start"].dt.date == pd.Timestamp("2013-02-11").date()]["kw"].max()
    assert gold.loc[pd.Timestamp("2013-02-11").date(), "peak_kw"] == pytest.approx(ref_peak)


def test_energy_conserved_across_levels(spark, ds):
    from data_engine.gold.build import conservation_checks

    ds_id, _ = ds
    c = conservation_checks(spark, ds_id)
    assert all(x["conserved"] for x in c["comparisons"])
    assert len(c["comparisons"]) == 5


def test_baseload_definition_matches_numpy(spark, ds):
    ds_id, _ = ds
    day = pd.Timestamp("2013-06-05").date()
    s = (spark.read.parquet(lake_paths().silver_readings(ds_id))
         .filter((F.col("meter_id") == "MT_001") & (F.col("date") == F.lit(day)) & F.col("demand_reliable"))
         .select("demand_kw").toPandas()["demand_kw"].to_numpy())
    g = (spark.read.parquet(lake_paths().gold(ds_id, "meter_daily"))
         .filter((F.col("meter_id") == "MT_001") & (F.col("date") == F.lit(day))).first())
    # percentile_approx returns an actual observation close to the exact percentile
    assert np.percentile(s, 5) <= g["baseload_kw"] <= np.percentile(s, 15)
    assert g["load_factor"] == pytest.approx(s.mean() / s.max(), rel=1e-6)


def test_hive_catalog_tables(spark, ds):
    ds_id, _ = ds
    tables = {r["tableName"] for r in spark.sql("SHOW TABLES IN gridwise").collect()}
    assert {"silver_readings", "meter_hourly", "meter_daily", "meter_summary"} <= tables
    n = spark.sql("SELECT COUNT(DISTINCT meter_id) n FROM gridwise.meter_summary").first()["n"]
    assert n == 3


def test_anomaly_alerts_have_required_fields(spark, ds):
    ds_id, _ = ds
    a = spark.read.parquet(lake_paths().gold(ds_id, "anomaly_alerts"))
    for c in ("alert_id", "meter_id", "detected_at", "observed_value", "expected_value", "deviation", "method",
              "severity", "explanation"):
        assert c in a.columns
    assert a.select("alert_id").distinct().count() == a.count()


def test_forecast_outputs_and_baselines(ds, tmp_root):
    ds_id, _ = ds
    m = json.loads((tmp_root / "serving" / ds_id / "forecast" / "forecast_metrics.json").read_text())
    assert len(m["meters"]) == 2 and m["horizons_h"] == [24, 168]
    models = {r["model"] for r in m["metrics"]}
    assert {"baseline_historical_average", "baseline_seasonal_naive_week", "random_forest", "gradient_boosting"} <= models
    for r in m["models"]:
        assert r["test_period"][0] > r["train_period"][1]  # test strictly after training data
        assert 0 <= r["interval_test_coverage_pct"] <= 100


def test_rerun_is_idempotent(spark, registry, ds):
    """Re-running Silver and Gold for the same dataset replaces outputs; nothing is appended."""
    from data_engine.pipeline import run_steps

    ds_id, _ = ds
    p = lake_paths()
    before = (spark.read.parquet(p.silver_readings(ds_id)).count(), spark.read.parquet(p.silver_rejected(ds_id)).count(),
              spark.read.parquet(p.gold(ds_id, "meter_daily")).count(),
              spark.read.parquet(p.gold(ds_id, "meter_daily")).agg(F.sum("energy_kwh")).first()[0])
    run_steps(spark, registry, ds_id, ["silver", "gold"])
    after = (spark.read.parquet(p.silver_readings(ds_id)).count(), spark.read.parquet(p.silver_rejected(ds_id)).count(),
             spark.read.parquet(p.gold(ds_id, "meter_daily")).count(),
             spark.read.parquet(p.gold(ds_id, "meter_daily")).agg(F.sum("energy_kwh")).first()[0])
    assert after[:3] == before[:3]
    assert after[3] == pytest.approx(before[3], rel=1e-12)
