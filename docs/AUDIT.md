# Correction-pack audit

These are the audits the spec asks for ("vibe-coder correction pack"), run against the
finished build. Each finding lists what was wrong, how it was found, and what changed. Items
marked *accepted* are known and documented, not fixed.

## 1. Architecture

| # | Check | Result |
|---|---|---|
| A1 | No Spark work in the request path | OK. The API submits subprocess jobs and reads the serving mart with pyarrow |
| A2 | Concurrency on one machine | OK. One job at a time, a second gets HTTP 409 (tested in e2e) |
| A3 | Dashboard independent of the engine | OK. The dashboard only calls the API; no Spark or lake imports in `dashboard/` |
| A4 | Hard-coded dates in forecasting | **Fixed.** The train/validation dates were fixed to 2013/2014, so an uploaded dataset from other years found no eligible meters (the e2e test failed). `resolve_split` now falls back to a 60/20/20 time split derived from the dataset, with unit tests |
| A5 | Docker image for API/dashboard | *Accepted, unverified.* Build blocked in the sandbox (package mirror not reachable). See `STATUS.md` |

## 2. Security

| # | Check | Result |
|---|---|---|
| S1 | Server paths in responses | **Fixed.** `/api/forecast` returned `model_path`; now stripped. Integration test `test_errors_do_not_leak_internals` |
| S2 | Upload limits | OK. Streamed in 1 MB chunks with an early 413; extension allow-list; content sniffed before registration; landing copies use generated names, and the original name is reduced to a safe character set before it appears in the Bronze path |
| S3 | Injection | OK. SQLite statements are parameterised with allow-listed update keys. The only formatted Spark SQL (table locations) passes a strict regex. Report types and alert statuses are allow-listed |
| S4 | Error handling | OK. One error schema; tracebacks only in server logs |
| S5 | Job log exposure | OK. Only a tail is returned, with absolute paths replaced |
| S6 | CORS | OK. Configured origins only, methods GET/POST/PATCH |
| S7 | Authentication | *Accepted.* None: a localhost demo. Documented in `LIMITATIONS.md` |
| S8 | `/api/health` shows the lake URI and Spark master | *Accepted.* Useful for the demo and harmless on localhost; remove before any network exposure |

## 3. Data

| # | Check | Result |
|---|---|---|
| D1 | kW vs kWh | OK. Energy is summed and demand is maxed or averaged, never summed over time. Conservation is checked on every Gold build (max relative difference 1.2e-12 on the full data) |
| D2 | Pre-commissioning zeros | OK. 212 late-start meters are excluded from averages and models |
| D3 | DST artefacts | Found during this build: about 50 % zeros in the spring hour and folded autumn hours. Readings are flagged, kept in energy and excluded from demand statistics |
| D4 | HDFS replication | **Fixed.** Files were written with replication 3 on a single DataNode (Hadoop client default), so every block was under-replicated. Found in the Spark demo's file status. The session now sets `dfs.replication` from `GRIDWISE_HDFS_REPLICATION`, existing files were set to 1, and fsck reports healthy |
| D5 | Synthetic data labelled | OK. Groups and the test fixture are labelled everywhere; no synthetic number appears in a report on real data |
| D6 | Calendar context | *Accepted.* Christmas Eve and New Year's Eve are not Portuguese national holidays, so evening drops on those days are flagged as anomalies (visible in the alert list on 2014-12-31) |

## 4. Spark

| # | Check | Result |
|---|---|---|
| K1 | Expensive window over 52 M rows | **Fixed** earlier. The duplicate check moved to the 140 k wide rows; Silver dropped from more than 30 min (unfinished) to about 10 min |
| K2 | CPU oversubscription with scikit-learn | **Fixed** earlier with `threadpoolctl` caps |
| K3 | Benchmark honesty | OK. Caching showed no gain and is reported as measured, with an explanation |
| K4 | Collect / toPandas size | OK. Only per-meter feature frames (at most about 35 k rows) and bounded SQL samples (`limit 50`) reach the driver |
| K5 | Retry claim | **Fixed** in the docs: plain `local[N]` does not retry failed tasks |

## 5. ML

| # | Check | Result |
|---|---|---|
| M1 | Leakage | OK. Feature windows end at t − H; the perturbation test changes future values and asserts the features do not change |
| M2 | Selection on test | OK. Selection uses validation only; test is reported once |
| M3 | Misleading "beats baseline" flag | **Fixed.** It was `True` when the baseline itself was selected. It now means "a learned model was selected and beat the best baseline". Existing outputs were rerun |
| M4 | Interval calibration | *Accepted.* Coverage is 67–85 % against a nominal 80 % and is reported per meter |
| M5 | Trivial meters | MT_003 is almost constant, so the seasonal-naive baseline is kept. The dashboard now opens on a meter with a learned model |

## 6. Frontend

| # | Check | Result |
|---|---|---|
| F1 | Pages render without errors | **Fixed.** The page folder named `pages/` switched Streamlit into legacy multipage mode, and the Overview crashed on first load. Renamed to `views/`. All 8 pages now open with no errors (`scripts/screenshots.py`) |
| F2 | Forecast page error on full data | **Fixed.** The page requested the whole 184-day test period and the API rejected more than 92 days. The API now returns a flagged default window plus the test-period bounds, and the page fetches the selected window |
| F3 | Unmet peak cap shown as a failed constraint | **Fixed.** Checks are tagged `hard` (must always pass) or `target` (may be unmet, reported) in the API, the UI and the reports |
| F4 | Deprecated Streamlit arguments | **Fixed.** `use_container_width` changed to `width="stretch"` |

## 7. End to end

`tests/end_to_end/test_e2e.py` uploads a file through the API, runs the full pipeline as a
real background Spark job, polls it to completion and checks the quality, overview,
forecast, anomaly, simulation and report-export endpoints. It **passes** after fixes A4 and M3.
