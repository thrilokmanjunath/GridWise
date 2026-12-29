# GRIDWISE architecture

GRIDWISE is a single-machine deployment of a distributed design. Spark runs in
`local[N]` mode and HDFS has one NameNode and one DataNode, with replication 1. The code
uses the same Spark and HDFS APIs a cluster would use, and the master URL and lake URI are
configuration values. Nothing in this document claims multi-node behaviour that was not
run.

## 1. System architecture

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

Design decisions:

* **Heavy work runs only in Spark jobs.** The API never starts a Spark session in the
  request path. It submits a job (a subprocess running `scripts/run_job.py`), records it in
  the registry and returns a `job_id` straight away. The dashboard polls `/api/processing/jobs`.
* **Serving mart.** After the Gold step, Spark exports the small tables to local Parquet,
  with `meter_hourly` partitioned by `meter_id`. The API reads them with pyarrow using
  predicate filters, so a dashboard chart never scans the lake. Lake → mart is one way.
* **The optimiser runs in the API process.** One scenario covers one meter for up to
  93 days, which is at most 2,232 hourly values and one small LP per day. That is
  interactive-sized work, so it runs synchronously (about 0.1–0.5 s measured on the dev
  dataset).
* **One job at a time** (`GRIDWISE_MAX_CONCURRENT_JOBS=1`) because a single machine has
  4 cores. A second submission gets HTTP 409 rather than two Spark drivers fighting over
  memory.

## 2. Data lake layout (Bronze / Silver / Gold)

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

Paths (with `GRIDWISE_LAKE_ROOT=hdfs://localhost:9000/gridwise`):

| Layer | Path | Format | Partitioning |
|---|---|---|---|
| Bronze | `bronze/dataset_id=<id>/<file>` + `_manifest.json` | original bytes | by dataset |
| Silver valid | `silver/readings/dataset_id=<id>/` | Parquet (snappy) | `year`, `month` |
| Silver rejected | `silver/rejected/dataset_id=<id>/` | Parquet | none (small) |
| Gold | `gold/dataset_id=<id>/<table>/` | Parquet | `meter_hourly` by `year`; features by `horizon_h` |
| Benchmarks | `bench/<id>/…` | CSV / Parquet variants | per experiment |

Each layer is rebuilt idempotently (`mode=overwrite` per dataset). Rerunning a step on the
same dataset replaces its outputs and does not append duplicates.

## 3. Request and job flow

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

Failure handling: the runner records `failed` with the error class and message. Logs go
to `var/logs/job_<id>.log`, and the API exposes them only through a sanitised tail. A
watchdog kills a job that passes `GRIDWISE_JOB_TIMEOUT_SECONDS`. On API start-up any job
left `running` by a dead process is marked `failed (orphaned)`.

## 4. Module responsibilities

| Module | Responsibility | Talks to |
|---|---|---|
| `data_engine.validation` | file-level checks (before Spark) | API upload |
| `data_engine.bronze` | byte-exact ingest, manifest | HDFS |
| `data_engine.silver` | parse, unpivot, classify, quality flags, quality report | HDFS |
| `data_engine.gold` | KPI tables, conservation checks | HDFS |
| `data_engine.catalog` | Hive external tables, Spark SQL samples | metastore |
| `data_engine.benchmarks` | timed experiments | HDFS |
| `data_engine.spark_demo` | lazy evaluation, plans, partitions, lineage evidence | Spark |
| `forecasting` | Spark features, sklearn models, metrics, SHAP | HDFS, models dir, mart |
| `anomaly_detection` | Spark rules + `applyInPandas` Isolation Forest | HDFS, mart |
| `optimisation` | LP/greedy simulator, constraint verification, impact | mart (via API) |
| `reporting` | CSV/JSON/MD exports | mart |
| `backend` | REST API, job runner, registry, mart reader | everything above |
| `dashboard` | UI only, talks to API only | API |

The dashboard never imports Spark or reads the lake. It only calls the API, which keeps the
boundary between the interface and the Spark code clear.
