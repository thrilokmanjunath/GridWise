# Feature status

Labels:
* **IT** – implemented and tested (an automated test covers it, or it ran on real data and the output was checked)
* **I** – implemented, not covered by an automated test
* **P** – partial
* **N** – not implemented

"Full run" means the 370-meter UCI dataset on HDFS (`ds_uci_full`, 2026-12-09). Test counts are
from the last full run of `pytest tests`: **84 passed** (unit 46, Spark + integration 37, end-to-end 1).

## Data platform

| Feature | Status | Evidence |
|---|---|---|
| File validation (type, size, name, format sniffing) | IT | `tests/unit/test_file_validator.py`, e2e rejects a bad file |
| Bronze: byte-exact copy + manifest (sha256) | IT | Spark test `test_bronze_preserves_original_bytes`; full run |
| Silver: parse, unpivot, typed, reject reasons stored separately | IT | Spark tests on the fixture with injected errors; full run (0 rejects in UCI) |
| Quality flags (pre-commissioning, DST, zero readings) and quality report | IT | Spark tests; `reports/DATA_QUALITY.md` |
| Duplicate detection | IT | fixture duplicate row is rejected (Spark test) |
| Gold tables + energy-conservation check | IT | Spark tests; full run max relative difference 1.2e-12 |
| HDFS storage (single node) | IT | full run on `hdfs://localhost:9000`, fsck healthy, replication 1 |
| Hive catalog (embedded Derby) + Spark SQL samples | IT | full run `sql_samples.json` (12 tables, 5 queries); Spark test |
| Partitioning (year/month, year, meter in mart) | IT | benchmarks group 2; plans show `PartitionFilters` |
| Benchmarks (format, partitioning, shuffle, cache, aggregation, repartition/coalesce) | IT | full run `reports/BENCHMARKS.md` (no automated test of timings) |
| Spark architecture demo (lazy eval, plans, lineage, partitions, executors) | IT | full run `reports/SPARK_EVIDENCE.md` |
| Per-step Spark metrics (REST API) | IT | `reports/PIPELINE_METRICS.md` |
| Idempotent reruns (overwrite per dataset) | IT | Spark test `test_rerun_is_idempotent` (row counts and energy unchanged after re-running Silver + Gold) |
| Docker Compose: HDFS services | IT | used for the full run |
| Docker Compose: API/dashboard image | P | Dockerfile written; **image build not verified**: in the build sandbox the Debian package mirror is blocked by network policy, so `apt-get install openjdk-21` fails. Should work on a normal internet connection, but not demonstrated |
| Multi-node cluster | N | local mode only, see `LIMITATIONS.md` |

## Analytics and ML

| Feature | Status | Evidence |
|---|---|---|
| KPIs with kW/kWh distinction (energy, peak, baseload, load factor, peak-hour share) | IT | `tests/unit/test_metrics.py`; Gold definitions |
| Load profiles, weekday/weekend/holiday, seasonal patterns | IT | full run `reports/PATTERNS.md`; API tests |
| Synthetic meter groups (labelled) | IT | group tables + UI label |
| Forecast features without leakage | IT | `tests/spark/test_features_leakage.py` |
| Chronological split; dataset-aware fallback split | IT | `tests/unit/test_split.py` |
| Baselines + Ridge + Random Forest + Gradient Boosting, selection on validation | IT | full run `reports/FORECASTING.md` (12/16 learned) |
| MAE / RMSE / MAPE / peak metrics | IT | unit tests; reports |
| Model persistence + metadata (version, data range, seed) | IT | `var/models/<ds>/*.joblib` + JSON; e2e |
| Prediction intervals with measured coverage | IT | `FORECASTING.md` coverage table |
| SHAP explanations (tree model, sampled) | IT | `forecast/shap.json`; dashboard |
| Anomaly detection: robust z, baseload shift, overnight excess, sudden drop, Isolation Forest | IT | Spark tests; full run 24,392 alerts |
| Alert fields (method, expected, observed, deviation, reference, context, severity, status) | IT | API tests; dashboard |
| Alert status workflow (acknowledge / dismiss / investigate) | IT | API test `PATCH /api/anomalies/{id}` |
| Anomaly precision/recall | N | no labels exist (stated in UI and reports) |
| Load-shifting LP + greedy, energy conservation, constraint verification, unmet-cap reporting | IT | `tests/unit/test_simulator.py` (15); `reports/OPTIMISATION.md` |
| Cost / emissions impact | P | implemented and unit-tested, but only runs with user-supplied **sourced** factors; none bundled |

## Application

| Feature | Status | Evidence |
|---|---|---|
| FastAPI endpoints (datasets, processing jobs, analytics, forecast, anomalies, optimisation, reports, health) | IT | `tests/integration/test_api.py`, e2e |
| Background job tracking (queued/running/succeeded/failed, timeout, orphan recovery, concurrency 409) | IT | e2e (real subprocess Spark job); orphan recovery: I |
| Consistent error schema, no tracebacks, no server paths in responses | IT | integration tests |
| Streamlit dashboard pages A–H | IT | `scripts/screenshots.py` opened all 8 pages against the full dataset with no error or exception boxes; screenshots in `docs/screenshots/` |
| Report export (CSV / JSON / Markdown) | IT | integration + e2e |
| PDF export | N | Markdown/CSV/JSON only |
| Authentication | N | localhost demo, see `LIMITATIONS.md` |
