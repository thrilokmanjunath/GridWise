# GRIDWISE — Phase 1 Discovery Report and Implementation Plan

Date: 2026-12-09. Status labels used throughout this project:
**[TESTED]** implemented and verified by an executed test · **[IMPLEMENTED]** implemented, not yet covered by a test · **[PARTIAL]** · **[NOT IMPLEMENTED]**.

## 0. Environment inspected (facts, not assumptions)

| Item | Finding |
|---|---|
| Build machine | Cloud Linux container, 4 vCPU (Xeon 2.1 GHz), 15 GB RAM, no swap, ~60 GB free disk |
| Java | OpenJDK 21 (Spark 4.x supports Java 17/21) |
| Python | 3.13; project venv with PySpark 4.1.1 (4.0.x wheel fails to build on this Python) |
| Docker | Docker 29 daemon available (started manually); `apache/hadoop:3.4.1` image pulls and runs |
| Network | Restricted egress. `archive.ics.uci.edu` was allow-listed for the dataset download |
| Existing project | None. Built from scratch in `gridwise/`; nothing else touched |

**Honest deployment statement:** everything runs on one machine. Spark runs as `local[N]` (driver and executors in one JVM, N task threads). HDFS runs as a single NameNode + single DataNode in Docker (replication factor 1). This is *pseudo-distributed*: the same APIs, file system semantics, partitioning and execution plans as a cluster, but it does **not** demonstrate multi-node scaling, network shuffle cost or DataNode fault tolerance. The Spark master URL and HDFS URI are configuration values, so the same code can be pointed at a real cluster without changes.

## 1. Dataset characteristics (inspected from the downloaded file)

Source: UCI ElectricityLoadDiagrams20112014 (DOI 10.24432/C58C86), zip SHA-256 `f6c4d0e0df12ecdb9ea008dd6eef3518adb52c559d04a9bac2e1b81dcfc8d4e1`.

- `LD2011_2014.txt`, 711 MB, 140,256 data rows + header, 371 columns: timestamp + `MT_001`…`MT_370`.
- `;` field separator, `,` decimal separator, quoted timestamp `"YYYY-MM-DD hh:mm:ss"`.
- Sampling: 15 minutes. First row `2011-01-01 00:15:00`, last `2015-01-01 00:00:00` → timestamps label the **end** of each interval (1,461 days × 96 = 140,256 rows, contiguous grid).
- Units (per UCI): values are **average kW over each 15-minute interval**. Energy: `kWh = kW × 0.25 h`.
- No empty cells. Missing history is represented by **zeros**: meters commissioned after 2011 report 0 until they start. Zeros are therefore ambiguous (no data vs. no load) and are flagged, not deleted.
- Time zone: Portuguese local wall clock (Europe/Lisbon), no offset in the file. The grid has no missing or duplicated rows at DST changes. UCI's description says DST-day 01:00–02:00 values are zero (March) or two-hour aggregates (October); a first spot check of 2012-03-25 for MT_002/MT_100 shows **non-zero** values, so this claim is being verified across all meters in Spark before any DST correction is applied.
- Meters are anonymised Portuguese clients. **Not building-level data**; no building names, weather, occupancy, tariff or emissions data are included.

Limitations to state in the ESE: anonymised clients (no sector/building info), zero-ambiguity, 2011–2014 period (old for any cost/emission factor), local-time stamps without offsets, no labelled anomalies (so no precision/recall claims).

## 2. Final architecture (what will actually run)

```
UCI file / uploaded CSV ─► Landing dir (validated upload: size, extension, content sniff)
        │  Spark job (tracked in job registry, run as a separate process)
        ▼
HDFS lake  hdfs://namenode:9000/gridwise   (or file:// in "local" mode for tests)
  bronze/  original file byte-for-byte + manifest.json (filename, dataset id, sha256, ingest ts, schema, record count, status)
  silver/  long format (meter_id, interval_start/end TIMESTAMP_NTZ, demand_kw, energy_kwh, quality flags), Parquet partitioned by year/month
           silver_rejected/ rows with reason codes;  quality report JSON
  gold/    meter_hourly, meter_daily, group_hourly/daily (via join to a declared mapping), meter_summary KPIs,
           peak/baseload/load-factor summaries, forecast_features, anomaly_alerts, profiles, benchmarks
        ▼
Spark SQL catalog (Hive-compatible metastore over Gold Parquet if stable; otherwise Spark SQL views — decided after testing)
        ▼
Analytics/ML (scikit-learn on Spark-built feature tables; SHAP; SciPy HiGHS LP optimiser)
        ▼
Serving mart (small Parquet exports of Gold, written by Spark) ─► FastAPI (/api/...) ─► Streamlit dashboard (8 pages)
```

Long-running work (ingestion, Gold builds, benchmarks, training, anomaly detection) runs as background jobs with status tracking (SQLite job registry); dashboard requests never run Spark synchronously.

## 3. Why each technology

| Technology | Role | Justification |
|---|---|---|
| Spark / PySpark / Spark SQL | All Bronze→Silver→Gold processing, features, anomaly windows, benchmarks | 52 M long-format rows (140,256 × 370) after unpivot: beyond comfortable Pandas memory use, ideal for partitioned columnar processing |
| HDFS (Docker, single node) | Lake storage | Required by the brief; demonstrates block storage, `hdfs dfs` inspection; honest single-node |
| Parquet | Silver/Gold format | Columnar, compressed, predicate pushdown and partition pruning (benchmarked vs CSV) |
| Hive metastore | Table catalog over Gold | Only if the embedded metastore proves stable; Spark SQL views otherwise (brief allows this) |
| scikit-learn | Forecast + Isolation Forest | Per-meter hourly series (~35 k rows each) are small after Spark aggregation; sklearn is the right tool there |
| SHAP | Explainability for tree models | Per-feature attributions; correlation/association only, stated explicitly |
| SciPy (HiGHS `linprog`) | Load-shifting LP | Exact, constraint-enforcing, already a scikit-learn dependency |
| holidays | Portuguese public holidays feature | Deterministic, offline, sourced |
| FastAPI + Pydantic | API, validation, job control | Typed schemas, automatic OpenAPI docs |
| Streamlit + Plotly | Dashboard | Fast to build, real interactivity, light/dark themes |
| Docker Compose | HDFS + app services | Reproducible launch |
| Not used | Kafka, Kubernetes, cloud services, XGBoost | No concrete requirement; sklearn HistGradientBoosting covers gradient boosting |

## 4. Implementation phases

1. **Discovery** — this document.
2. **Foundation** — package layout, central config (env vars), structured JSON logging, Spark session factory, HDFS compose, lake path manager, job registry.
3. **Big Data engine** — upload validation, Bronze preservation, Silver unpivot + validation + rejected store + quality report, DST/zero analysis, Gold aggregates, partitioning study, benchmark module, Spark architecture demo (plans, stages, tasks from Spark's status API), Spark SQL / Hive tables.
4. **Analytics** — KPI engine (kWh vs kW explicit), descriptive profiles, forecasting (baselines → linear → random forest → gradient boosting; chronological split; day-ahead and week-ahead horizons; residual-based intervals; SHAP), anomaly detection (robust same-hour-of-week z-score, baseload shift, overnight load, Isolation Forest).
5. **Optimisation** — greedy and LP load shifting with energy conservation, caps, windows, prohibited periods; cost/emissions only with sourced factors.
6. **Application** — FastAPI endpoints, Streamlit pages A–H, report exports.
7. **Verification** — unit, Spark, data-quality, integration, end-to-end tests; correction-pack audit.
8. **ESE readiness** — architecture/data-flow diagrams, Spark explanation, benchmark and model reports from real runs, screenshots, viva Q&A snippets, team matrix, limitations.

## 5. Hardware and memory considerations

- Driver memory 4 GB default (configurable `GRIDWISE_SPARK_DRIVER_MEMORY`), `local[4]`, `spark.sql.shuffle.partitions` 16 (configurable) — the default 200 creates tiny files on this data.
- CSV is read with an explicit all-string schema (needed because of decimal commas), cast once, then unpivoted; no `collect()`/`toPandas()` on full data.
- Only aggregated, bounded results leave Spark (per-meter hourly series for ML, top-N tables).
- Development dataset: a real subset (first 20 meters, full period) for fast tests; benchmark dataset: the full 370-meter file. Each report states which dataset produced it.
- Partitioning: Silver by `year/month` (48 directories), not by meter (370 × 48 = 17,760 tiny files would be counter-productive).

## 6. Team responsibility matrix (5 members)

| Member | Owns (sole writer) | Delivers | Tests owned | Depends on |
|---|---|---|---|---|
| M1 Data Platform | `infrastructure/`, `config/`, `data_engine/ingestion`, `bronze`, `lake.py`, `spark_session.py` | HDFS compose, Bronze, manifests | `tests/spark/test_bronze*`, infra smoke | — |
| M2 Data Engineering | `data_engine/validation`, `silver`, `gold`, `aggregations`, `benchmarks` | Silver/Gold, quality report, benchmarks, partitioning study | `tests/spark`, `tests/data_quality` | M1 lake paths |
| M3 ML | `forecasting/`, explainability | Feature table, models, evaluation, SHAP | `tests/unit/test_forecast*` | M2 Gold `meter_hourly` contract |
| M4 Analytics & Optimisation | `anomaly_detection/`, `optimisation/`, `reporting/` | Alerts, simulator, impact calculator, exports | `tests/unit/test_optim*`, `test_anomaly*` | M2 Gold contracts |
| M5 Application | `backend/`, `dashboard/` | API, job runner, dashboard, screenshots | `tests/integration`, `tests/end_to_end` | All serving-mart contracts |

Shared contracts (changes need a PR reviewed by the owner and one consumer): `data_engine/contracts.py` (Gold table schemas), `backend/schemas/`, `config/settings.py`.
Git: `main` protected, `develop` integration branch, `feature/<member>-<topic>` branches, PRs need 1 review + green tests; integrate into `develop` at least twice a week from week 1 (end-to-end smoke test on the dev subset is the merge gate).

## 7. Technical risks and mitigations

| Risk | Mitigation |
|---|---|
| Single-node HDFS in Docker unstable / DataNode hostname issues | Host networking, health checks; `file://` lake mode keeps tests and demo working; mode is displayed, never hidden |
| Hive metastore fragility with Spark 4 / Java 21 | Try embedded Derby metastore; fall back to Spark SQL views and say so |
| 52 M rows on 15 GB RAM | Explicit schema, early unpivot + cast, year/month partitioning, tuned shuffle partitions, no driver collects |
| Zero ambiguity (no data vs no load) | Commissioning detection per meter; leading zeros flagged `pre_commissioning`, excluded from KPIs, kept in Silver |
| DST semantics unclear | Empirical check across all meters; documented decision; flagged rows |
| Forecast leakage | Lags ≥ horizon, rolling windows end at t − horizon, chronological splits, leakage unit test |
| No anomaly labels | Unsupervised only; alerts are "requires investigation", never "fault"; no precision/recall |
| Cost/emission factors not period-appropriate | Only use with recorded source + period; otherwise report kWh/kW only |
| Benchmarks noisy on shared VM | Warm-up run, median of repeated runs, identical workloads, raw timings published |

## 8. Realistic implementation sequence

1. Foundation + HDFS up + Spark session talking to HDFS.
2. Bronze/Silver on dev subset → tests → full dataset run.
3. Gold aggregates + conservation checks → Spark SQL/Hive tables.
4. Benchmarks + Spark architecture demo (real timings).
5. Forecasting → anomalies → explainability.
6. Optimiser + impact calculator.
7. API + job runner → dashboard pages → report exports.
8. Full audit, regression tests, end-to-end run, docs and screenshots.
