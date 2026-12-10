# GRIDWISE — Distributed Energy Intelligence & Optimisation Platform

GRIDWISE is a Big Data energy analytics platform that transforms raw 15-minute smart-meter readings into actionable energy intelligence. Built on **Apache Spark (PySpark and Spark SQL)** and **HDFS**, it ingests the public UCI `ElectricityLoadDiagrams20112014` dataset (370 Portuguese electricity customers, 2011–2014, 51.9 million readings) into a **Bronze → Silver → Gold** data lake and powers energy KPIs, leak-free demand forecasting, multi-method anomaly detection, and constraint-aware load-shifting optimisation through a **FastAPI** backend and an 8-page **Streamlit** dashboard.

> **Deployment Note:** The reference deployment runs on a *single machine* using Spark in `local[N]` mode and single-node HDFS (one NameNode + one DataNode, replication factor 1). It exercises the same Spark APIs, partitioning, execution plans, and distributed filesystem interfaces as a cluster, while `GRIDWISE_SPARK_MASTER` and `GRIDWISE_LAKE_ROOT` remain configurable for cluster or local-filesystem execution.

---

## Key Highlights (Measured on Full 370-Meter Dataset)

- **Scale:** 140,256 wide interval rows × 370 meters = **51,894,720** readings (6,857,008,633 kWh / ~6.86 TWh total energy).
- **Storage & Query Speedup:** Columnar Snappy **Parquet** cut storage by ~18× vs CSV (210 MB vs 3,796 MB) and ran full aggregations **11.7× faster** (2.13 s vs 24.88 s) and single-column scans **58.4× faster** (0.39 s vs 23.03 s).
- **Energy Conservation:** Gold-layer hourly, daily, monthly, and portfolio totals match Silver totals to within a relative error of **1.2 × 10⁻¹²**.
- **Forecasting:** Learned models (Ridge, Random Forest, Gradient Boosting) outperformed baselines on **12 of 16** meter-horizon pairs (reducing test MAE by **3.5%–33.7%**), while retaining baselines for the 4 cases where baselines scored better.
- **Anomaly Detection:** **24,392** alerts flagged across 4 years using hourly robust z-score, baseload shift, overnight excess, sudden drop, and Spark `applyInPandas` Isolation Forest.
- **Load-Shifting Optimisation:** Linear programming (SciPy HiGHS) shifted 10% of 17:00–22:00 portfolio load (Dec 1–7, 2014), cutting weekly peak demand from **264.1 MW to 246.9 MW (6.5%)** with **0.00 kWh** change in total energy.
- **Automated Verification:** **84 passing tests** across unit, Spark, API integration, and end-to-end suites.

---

## Problem Statement & Objectives

### Problem Statement
Design and implement a scalable Big Data pipeline that cleans and stores high-volume 15-minute meter data, computes physically accurate energy indicators (strictly distinguishing **kW** demand from **kWh** energy), forecasts hourly demand without temporal leakage, flags unusual consumption patterns, and simulates peak-shaving load shifts while verifying every physical and mathematical constraint against measured outputs.

### Objectives
1. Build a **Bronze → Silver → Gold** data lake on HDFS with Snappy Parquet storage, schema enforcement, and rejection tracking.
2. Leverage **Apache Spark** for wide-to-long unpivoting, aggregations, window functions (`RANK`, percentiles), broadcast joins, and Hive-backed Spark SQL analytics.
3. Benchmark Spark storage formats, partition layouts, shuffle partition counts, caching behaviour, and pre-aggregation trade-offs.
4. Forecast hourly demand using strictly causal lag/rolling features and compare learned models against seasonal and naive baselines.
5. Detect anomalous consumption across distributed Spark partitions and simulate peak load shifting via linear programming with energy conservation enforced.
6. Serve results interactively through a REST API (FastAPI) and multi-page dashboard (Streamlit) backed by a low-latency serving mart.

---

## System Architecture & Diagrams

### Figure 1 — High-Level Pipeline Architecture

```mermaid
flowchart LR
    UCI["UCI Dataset<br/>700 MB, 370 meters"] --> BRONZE["Bronze<br/>raw copy + manifest"]
    BRONZE --> SILVER["Silver<br/>validated Parquet"]
    SILVER --> GOLD["Gold<br/>hourly / daily / monthly KPIs"]

    subgraph SPARK["Apache Spark (PySpark) on HDFS"]
        BRONZE
        SILVER
        GOLD
        FC["Forecasting<br/>RF / GB / Ridge"]
        AD["Anomaly detection"]
        HIVE["Hive catalog<br/>Spark SQL"]
        GOLD --> FC
        GOLD --> AD
        GOLD --> HIVE
    end

    FC --> SERVING["Serving mart →<br/>FastAPI →<br/>Streamlit"]
    AD --> SERVING
    SERVING --> OPT["Load-shifting<br/>LP optimiser"]

    style UCI fill:#f1f3f5,stroke:#6c757d
    style BRONZE fill:#e6d5b8,stroke:#8b6f47
    style SILVER fill:#d3dce6,stroke:#5c768d
    style GOLD fill:#f3e09f,stroke:#a68a2d
    style FC fill:#d4edda,stroke:#4a8c5c
    style AD fill:#d4edda,stroke:#4a8c5c
    style HIVE fill:#d4edda,stroke:#4a8c5c
    style SERVING fill:#cfe2ff,stroke:#3d6cb9
    style OPT fill:#cfe2ff,stroke:#3d6cb9
```

### Detailed System Architecture

Spark jobs run as background subprocesses spawned by FastAPI so web requests never block on Spark execution. A local Parquet/JSON **serving mart** decouples dashboard reads from lake scans.

```mermaid
flowchart LR
    subgraph User
        UI[Streamlit dashboard<br/>8 pages, :8501]
    end
    subgraph Backend
        API[FastAPI :8000<br/>validation, error schema]
        REG[(SQLite registry<br/>datasets, jobs, alert status)]
        JOBS[Job runner<br/>subprocess + timeout + concurrency limit]
        MART[(Serving mart<br/>local Parquet + JSON)]
    end
    subgraph "Spark application (PySpark, local[N])"
        ING[Bronze ingest]
        SIL[Silver validate/clean]
        GLD[Gold aggregates]
        ML[Forecast features + models]
        AN[Anomaly detection]
        CAT[Hive catalog + Spark SQL]
    end
    subgraph Storage
        HDFS[(HDFS<br/>NameNode + DataNode)]
        HMS[(Embedded Hive metastore<br/>Derby)]
        MOD[(Model files<br/>joblib + metadata JSON)]
    end
    UI -- REST/JSON --> API
    API --> REG
    API -- submit --> JOBS
    JOBS -- "python -m scripts.run_job" --> ING
    ING --> HDFS
    SIL <--> HDFS
    GLD <--> HDFS
    ML <--> HDFS
    AN <--> HDFS
    CAT --> HMS
    ML --> MOD
    GLD -- export --> MART
    AN -- export --> MART
    ML -- export --> MART
    API -- "pyarrow reads (filtered)" --> MART
    API -- "LP / greedy simulator (scipy)" --> API
```

### Data Lake Layout (Bronze → Silver → Gold)

```mermaid
flowchart TB
    SRC["Uploaded file<br/>(UCI wide ';' CSV, long CSV, long Parquet)"] --> V{File validation<br/>extension, size, name,<br/>format sniffing}
    V -- rejected --> X[HTTP 400/413 with reason]
    V -- accepted --> L[landing/ uuid name]
    L --> B["bronze/dataset_id=…/<original file><br/>byte-exact copy + _manifest.json (sha256, size, source)"]
    B --> S1["Silver: parse, unpivot wide→long,<br/>type cast, classify"]
    S1 -- "invalid rows + reject_reason" --> R["silver/rejected/dataset_id=…"]
    S1 --> S["silver/readings/dataset_id=…/year=/month=<br/>meter_id, interval_end, demand_kw, energy_kwh,<br/>quality_flag, is_analysable, demand_reliable"]
    S1 --> Q["silver/quality/…/quality_report.json"]
    S --> G1[gold/meter_hourly year=]
    S --> G2[gold/meter_daily]
    S --> G3[gold/meter_monthly]
    S --> G4[gold/meter_summary]
    S --> G5[gold/peak_summary, load_profiles]
    S --> G6[gold/portfolio_hourly]
    S --> G7["gold/group_hourly, group_daily<br/>(SYNTHETIC groups, labelled)"]
    G1 --> F[gold/forecast_features horizon_h=]
    G1 --> A[gold/anomaly_alerts]
    G2 --> A
```

### Request & Job Execution Flow

```mermaid
sequenceDiagram
    participant U as Dashboard
    participant A as FastAPI
    participant R as Registry
    participant J as Job subprocess (Spark)
    participant H as HDFS
    participant M as Serving mart
    U->>A: POST /api/datasets (multipart)
    A->>A: validate type/size/name, sniff format
    A->>R: dataset row (status=uploaded)
    U->>A: POST /api/processing/jobs {dataset_id, steps}
    A->>R: job row (queued)
    A->>J: spawn python -m scripts.run_job --job-id
    A-->>U: 202 {job_id}
    loop every 5 s
        U->>A: GET /api/processing/jobs/{id}
        A->>R: status, step, progress
    end
    J->>H: bronze → silver → gold → anomalies → forecast ...
    J->>M: export tables + JSON reports
    J->>R: status=succeeded, active dataset
    U->>A: GET /api/analytics/overview
    A->>M: pyarrow read (filtered)
    A-->>U: JSON
```

---

## Dashboard Preview

### Figure 2 — Dashboard Overview (Full 370-Meter Dataset)

![GRIDWISE Dashboard Overview](docs/screenshots/A_overview.png)

All 8 pages of the Streamlit interface are captured in [`docs/screenshots/`](docs/screenshots/):

| Page | View | Screenshot |
|---|---|---|
| A | Overview | [`A_overview.png`](docs/screenshots/A_overview.png) |
| B | Data Explorer | [`B_data_explorer.png`](docs/screenshots/B_data_explorer.png) |
| C | Big Data Processing | [`C_processing.png`](docs/screenshots/C_processing.png) |
| D | Energy Analytics | [`D_analytics.png`](docs/screenshots/D_analytics.png) |
| E | Forecasting | [`E_forecasting.png`](docs/screenshots/E_forecasting.png) |
| F | Anomaly Investigation | [`F_anomalies.png`](docs/screenshots/F_anomalies.png) |
| G | Optimisation Studio | [`G_optimisation.png`](docs/screenshots/G_optimisation.png) |
| H | Reports | [`H_reports.png`](docs/screenshots/H_reports.png) |

---

## Dataset & Data-Quality Findings

GRIDWISE uses the **ElectricityLoadDiagrams20112014** dataset from the UCI Machine Learning Repository (CC BY 4.0, DOI `10.24432/C58C86`):
- **Raw file (`LD2011_2014.txt`):** 711 MB semicolon-separated text file with **140,256** 15-minute intervals (2011-01-01 00:15 to 2015-01-01 00:00, Portuguese local time) across **370 meters** (`MT_001`–`MT_370`).
- **Units & Timestamps:** Source values represent mean demand in **kW** over the preceding 15-minute interval (`energy_kwh = demand_kw × 0.25`). Source timestamps label the end of each interval (`interval_end`); hourly Gold tables map `hour_start = floor(interval_end - 15 min)` so interval `00:15` stays in hour `00:00`.

### Automated Data-Quality Findings
The Silver pipeline identified three key dataset artefacts:
1. **Late-Starting & Early-Ending Meters:** **212** meters report leading zeros before commissioning (**9,958,262** `pre_commissioning` readings) and **2** meters have trailing zeros (**80,952** `post_decommissioning` readings). These are flagged and excluded from averages, baseload, anomaly baselines, and forecasting targets rather than treated as zero demand.
2. **Daylight-Saving Time (DST) Artefacts:** Across 2012–2014, ~47–51% of readings in the missing spring-forward hour are zero, while the repeated autumn hour carries ~1.6–1.7× normal demand. All **9,568** transition-hour readings are flagged `dst_transition_hour` (`demand_reliable = false`), retained in energy totals to preserve conservation, and excluded from peak, baseload, and forecast targets.
3. **Zero Readings Inside Active Windows:** **416,083** readings are retained and flagged `zero_reading`, since unscheduled outages cannot be distinguished from idle load without customer metadata.

---

## Methodology & Modules

### Data Lake Layers (`data_engine/`)
- **Bronze (`data_engine/bronze/`):** Stores a byte-exact copy of the uploaded file alongside `_manifest.json` (SHA-256 checksum, byte size, provenance metadata).
- **Silver (`data_engine/silver/`):** Parses wide/long inputs, unpivots 370 columns into long format, enforces schema and types, separates rejected rows (invalid numeric, negative demand, off-grid timestamp, duplicate) with explicit `reject_reason` into `silver/rejected/`, classifies quality flags, and writes Snappy Parquet partitioned by `year` and `month`.
- **Gold (`data_engine/gold/`):** Builds `meter_hourly`, `meter_daily`, `meter_monthly`, `meter_summary`, `peak_summary`, `load_profiles`, `portfolio_hourly`, and `group_hourly`/`group_daily` (using clearly labelled synthetic groups) via Spark aggregations, window functions, and broadcast joins with Portuguese national holidays. Verifies energy conservation against Silver on every build.
- **Catalog & Serving Mart:** Registers external Hive tables (embedded Derby metastore) for Spark SQL analytics and exports filtered Parquet tables + JSON summaries to the local serving mart for sub-second API reads via PyArrow.

### Analytics & ML Modules
- **Demand Forecasting (`forecasting/`):** Selects 8 deterministic meters (`MT_003`, `MT_040`, `MT_075`, `MT_139`, `MT_155`, `MT_175`, `MT_231`, `MT_362`) and constructs strictly causal lag (`1h`, `2h`, `3h`, `24h`, `48h`, `168h`), rolling statistics, and calendar features inside Spark for **24 h** and **168 h** horizons. Evaluates Historical Average, Previous-Day Naive, and Same-Hour-Last-Week baselines against Ridge Regression, Random Forest, and Gradient Boosting using chronological splits (train through Dec 2013, validation Jan–Jun 2014, untouched test Jul–Dec 2014). Generates empirical 80% prediction intervals and SHAP tree explanations.
- **Anomaly Detection (`anomaly_detection/`):** Combines four rule-based Spark detectors (hourly robust z-score against 8-week same-hour-of-week median/MAD, baseload shift, overnight excess, sudden drop with holiday suppression) with a per-meter **Isolation Forest** executed in parallel via Spark `applyInPandas`. Alerts are surfaced as investigation signals rather than confirmed faults.
- **Load-Shifting Optimiser (`optimisation/`):** Uses **SciPy HiGHS** linear programming (with a greedy heuristic comparison) to shift a configurable share of evening peak demand (e.g., 17:00–22:00) into off-peak hours while enforcing strict daily energy conservation (`energy_diff = 0.00 kWh`), non-negativity, and shift-share bounds. Unreachable peak caps are explicitly reported as unmet.

---

## Technology Stack

| Layer | Technology |
|---|---|
| **Processing** | Apache Spark 4.1.1 (PySpark, Spark SQL), Adaptive Query Execution (AQE) |
| **Storage** | HDFS 3.4.1 (Docker), Snappy Parquet, embedded Hive metastore (Derby) |
| **Machine Learning & Optimisation** | scikit-learn 1.9.1, SHAP 0.54.1, SciPy 1.18.1 (HiGHS LP), pandas, PyArrow |
| **Application** | FastAPI 0.166.0, Uvicorn, Streamlit 1.68.0, Plotly, SQLite job registry |
| **Testing** | pytest 9.2.0 (unit, Spark, FastAPI integration, and end-to-end tests) |

---

## Measured Results & Spark Benchmarks

All benchmarks below were measured on the full 370-meter dataset (51,894,720 readings) on a 4-vCPU / 15 GB RAM single-machine deployment (`local[4]`, single-node HDFS). Each timing is the median of 3 runs after 1 warm-up.

| Benchmark Experiment | Variant A | Variant B | Observation |
|---|---|---|---|
| **Storage Size (CSV vs Parquet)** | 3,796.4 MB | **210.0 MB** | ~18× storage reduction |
| **Full Aggregation (CSV vs Parquet)** | 24.88 s | **2.13 s** | **11.7× faster** |
| **Single-Column Scan (CSV vs Parquet)** | 23.03 s | **0.39 s** | **58.4× faster** (column pruning) |
| **One-Meter Query (`year/month` vs `by-meter`)** | 1.33 s | **0.09 s** | Partition pruning wins when aligned with filter |
| **Shuffle Partitions (`200` vs `4`, AQE off)** | 4.47 s | **3.47 s** | 200 partitions add scheduling overhead on 4 cores |
| **Daily Totals (15-min Silver vs Hourly Gold)** | 3.91 s | **1.35 s** | **2.9× faster** via Gold pre-aggregation |
| **3 Queries (Uncached vs Cached)** | **1.58 s** | 1.59 s | No gain on cheap local Parquet scans (+9.3 s fill cost) |

### Additional Pipeline Measurements
- **Pipeline Cost:** Silver was the heaviest stage (**604 s**, 1.9 GB shuffle spill to disk); Gold took **203 s** (1.2 GB spill). Zero Spark tasks failed.
- **Forecasting:** Learned models beat all baselines on **12/16** meter-horizon pairs (3.5%–33.7% test MAE reduction); 80% empirical prediction intervals achieved **67%–85%** test coverage on non-constant meters.
- **Anomalies:** **24,392** total alerts; multi-method overlaps (e.g., **1,574** meter-days flagged by both hourly robust z-score and overnight excess, **1,050** flagged by three rules) provide high-confidence investigation targets.
- **Load Shifting (Dec 1–7, 2014 portfolio):** Shifting 10% of 17:00–22:00 demand reduced weekly peak from **264,120.6 kW** to **246,883.3 kW** (**6.53%** reduction), improving load factor from **0.74** to **0.79** while moving **373,275.7 kWh** with **0.00 kWh** energy error. LP moved **2.1–4.6× less energy** than the greedy heuristic to achieve the same peak cut.

---

## Limitations & Future Scope

- **Single-Node Scope:** Runs in Spark local mode with single-node HDFS; benchmarks evaluate relative single-machine trade-offs rather than multi-node cluster scaling or failover.
- **No External Metadata or Weather:** Customer identities, real tariffs, fault labels, and weather data are absent from the UCI dataset. Meter groups (`G01`–`G10`) are synthetic and explicitly labelled; cost/CO₂ impacts require user-supplied sourced factors; anomaly precision/recall cannot be measured without ground-truth fault labels.
- **Future Work:** Multi-node YARN/Kubernetes Spark cluster deployment, temperature/weather feature integration, dynamic time-of-use tariff feeds, and domain-expert validation of anomaly alerts.

---

## Repository Layout

| Path | Responsibility |
|---|---|
| `config/` | Central Pydantic settings (`GRIDWISE_` env prefix) and JSON logging |
| `data_engine/` | Spark session, HDFS/local lake operations, SQLite registry, Bronze/Silver/Gold pipelines, Hive catalog, serving export, Spark benchmarks & DAG demo |
| `forecasting/` | Causal Spark feature engineering, baselines & sklearn models, evaluation metrics, SHAP & descriptive explainability |
| `anomaly_detection/` | Spark rule-based detectors + parallel per-meter Isolation Forest (`applyInPandas`) |
| `optimisation/` | SciPy HiGHS LP & greedy load-shifting simulator, post-solve constraint checks, cost/CO₂ calculator |
| `reporting/` | CSV / JSON / Markdown export builders |
| `backend/` | FastAPI application, routers, Pydantic schemas, subprocess job runner, PyArrow serving-mart reader |
| `dashboard/` | 8-page Streamlit frontend and REST API client |
| `scripts/` | CLI job runner (`run_job.py`), dataset preparation (`prepare_reference_data.py`), report generator (`build_reports.py`), screenshot script |
| `tests/` | Unit, Spark, FastAPI integration, and end-to-end test suites |
| `infrastructure/hadoop/` | HDFS configuration (`hadoop.env`) |
| `docs/` | Architecture diagrams, Spark deep-dive, dataset notes, measured reports, limitations, viva guide, screenshots |

---

## Quick Start (Python 3.11–3.13, Java 17/21)

### 1. Environment Setup

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env
```

- **Local filesystem mode (recommended on macOS or without Docker HDFS):** Set `GRIDWISE_LAKE_ROOT=file:///abs/path/to/gridwise-code/var/lake` in `.env` (or leave `GRIDWISE_LAKE_ROOT` unset to use the default `var/lake` directory).
- **HDFS mode (Linux with Docker host networking):**
  ```bash
  docker compose -f docker-compose.hdfs.yml up -d
  ```
  Keep `GRIDWISE_LAKE_ROOT=hdfs://localhost:9000/gridwise` in `.env`.

### 2. Download Dataset (Optional for Full Run)

```bash
mkdir -p var/datasets && cd var/datasets
curl -LO https://archive.ics.uci.edu/static/public/321/electricityloaddiagrams20112014.zip
unzip electricityloaddiagrams20112014.zip && cd ../..
python -m scripts.prepare_reference_data --source var/datasets/LD2011_2014.txt
```

### 3. Run the Backend & Dashboard

```bash
# Terminal 1: FastAPI backend (http://127.0.0.1:8000)
uvicorn backend.main:app --host 127.0.0.1 --port 8000

# Terminal 2: Streamlit dashboard (http://localhost:8501)
streamlit run dashboard/app.py
```

Open `http://localhost:8501` → **Data Explorer** to upload `LD2011_2014.txt` (or the 20-meter subset `var/datasets/LD2011_2014_dev20.txt`) and click **Run full pipeline**, or execute via CLI:

```bash
python -m scripts.run_job register --file var/datasets/LD2011_2014.txt --uci --dataset-id ds_uci_full
python -m scripts.run_job pipeline --dataset-id ds_uci_full --steps full
python -m scripts.run_job benchmark --dataset-id ds_uci_full
```

---

## Running Tests

```bash
pytest tests/unit                      # Fast unit tests
pytest tests/spark tests/integration   # Real Spark pipeline + FastAPI integration tests
pytest tests/end_to_end                # Upload -> background Spark job -> API -> exports
```

---

## Documentation Index

| Document | Contents |
|---|---|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | System, Bronze–Silver–Gold, and sequence diagrams + module contracts |
| [`docs/DATASET.md`](docs/DATASET.md) | UCI source, licence, measured Silver facts, kW/kWh & DST findings |
| [`docs/SPARK.md`](docs/SPARK.md) | PySpark design choices, Catalyst plans, partitioning, AQE, caching rationale |
| [`docs/STATUS.md`](docs/STATUS.md) | Feature implementation & verification status matrix |
| [`docs/reports/DISCUSSION.md`](docs/reports/DISCUSSION.md) | Interpretation of measured benchmark, forecasting, anomaly, and optimisation reports |
| [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md) | Explicit deployment, data, ML, and optimisation scope limits |
| [`docs/AUDIT.md`](docs/AUDIT.md) | Technical audit findings and resolutions |
| [`docs/VIVA.md`](docs/VIVA.md) | Runnable Spark SQL / PySpark examples and review reference |
