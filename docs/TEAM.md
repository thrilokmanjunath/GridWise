# Team plan (5 members)

Each member owns one vertical slice end to end, meaning code, tests, the dashboard page and
the viva explanation. The module boundaries in `ARCHITECTURE.md §4` were drawn so that the
slices only touch through the lake paths (`data_engine/lake.py`) and the API schemas
(`backend/schemas/models.py`).

> Names are placeholders. Replace "Member 1–5" with real names before submission, and
> record only work each person actually did. The matrix below is the *planned* split.
> `CONTRIBUTIONS.md` should be filled from the git history (`git shortlog -sn`, PR list),
> not from this plan.

## Ownership matrix

| Member | Slice | Owns (code) | Tests | Dashboard page | Viva topics |
|---|---|---|---|---|---|
| **Member 1: Data engineering lead** | Ingestion, Bronze/Silver, data quality, HDFS/Docker | `data_engine/validation`, `bronze`, `silver`, `lake.py`, `registry.py`, `infrastructure/`, `docker-compose*.yml` | `test_file_validator`, `test_registry`, Spark tests for rejection reasons, idempotency | B. Data Explorer | HDFS blocks/replication, schema-on-read, why Parquet, DST finding, reject handling |
| **Member 2: Spark & analytics lead** | Gold, Spark SQL/Hive, benchmarks, Spark internals | `data_engine/gold`, `catalog.py`, `benchmarks/`, `spark_demo.py`, `spark_metrics.py` | gold conservation tests, SQL sample tests | C. Spark Processing, D. Energy Analytics | Lazy evaluation, DAG/stages/shuffle, partition pruning, broadcast join, AQE, benchmark method |
| **Member 3: ML & forecasting lead** | Features, models, evaluation, explainability | `forecasting/` | `test_split`, `test_features_leakage`, metric tests | E. Forecasting | Chronological split, leakage prevention, baselines, MAE/RMSE/MAPE, SHAP limits |
| **Member 4: Anomaly & optimisation lead** | Anomaly detection, load-shifting simulator, impact | `anomaly_detection/`, `optimisation/` | `test_simulator`, `test_impact`, anomaly Spark tests | F. Anomalies, G. Optimisation | Robust z-score, why no precision/recall, LP formulation, energy conservation, sourced factors |
| **Member 5: Backend, frontend & integration lead** | API, jobs, dashboard shell, reports, E2E, docs | `backend/`, `dashboard/app.py`, `dashboard/components`, `reporting/`, `tests/integration`, `tests/end_to_end` | API + E2E tests | A. Overview, H. Reports | REST design, job tracking, error schema, security choices, serving mart |

## Git strategy

* `main` is protected. All work goes through pull requests, with at least one review from
  another member.
* Branch names: `feat/<slice>-<topic>`, `fix/<topic>`, `docs/<topic>`.
* Each PR must pass `pytest tests/unit` locally, and `tests/spark` if it touches Spark code,
  and must update `docs/STATUS.md` when a feature's status changes.
* Large data (`var/`, datasets, models) is never committed; see `.gitignore`.
* Tag `v1.0-ese` on the commit that is demonstrated.

## Integration contract

| Producer | Contract | Consumer |
|---|---|---|
| Member 1 | Silver schema (`meter_id, interval_end, interval_start, demand_kw, energy_kwh, quality_flag, is_analysable, demand_reliable, year, month`) | Members 2, 3, 4 |
| Member 2 | Gold table schemas + serving mart layout | Members 3, 4, 5 |
| Member 3 | `forecast/predictions.parquet`, `forecast_metrics.json`, `shap.json` | Member 5 |
| Member 4 | `anomaly_alerts` schema, `simulate()` result dict | Member 5 |
| Member 5 | API response models (`backend/schemas`) | dashboard pages of all members |

## Suggested timeline (4 weeks)

| Week | Milestone |
|---|---|
| 1 | Environment up for everyone (HDFS + Spark); Bronze/Silver on the dev subset; API skeleton |
| 2 | Gold + catalog; feature table; anomaly rules; dashboard pages A–D against the dev subset |
| 3 | Models + SHAP; Isolation Forest; optimiser; pages E–H; integration tests |
| 4 | Full-dataset run; benchmarks; reports; screenshots; viva rehearsal |
