# How GRIDWISE uses Spark

Measured evidence for each point is in `reports/SPARK_EVIDENCE.md` (plans, lineage, partition
counts and HDFS block data from the run), `reports/PIPELINE_METRICS.md` (jobs, stages, tasks,
shuffle and spill per step) and `reports/BENCHMARKS.md`.

## 1. Execution model in this deployment

* `local[4]`: one JVM holds the **driver** and the executor threads. Each of the 4 cores
  runs one **task** at a time. A task processes one **partition**.
* An **action** (`count`, `write`, `collect`) turns the logical plan into a physical plan,
  splits it into **stages** at every shuffle boundary (`Exchange` in the plan) and runs one
  task per partition per stage.
* The same code runs on a cluster by setting `GRIDWISE_SPARK_MASTER=spark://…` or
  `yarn`. Executors would then be separate JVMs on other machines, reading HDFS blocks near
  where they are stored. **This was not run here.**

## 2. Where each Spark feature is used

| Feature | Where | Why |
|---|---|---|
| Schema-on-read, explicit schema | `silver/transform.py::read_source` | parse `;` CSV with decimal commas without type inference over 700 MB |
| `unpivot` (wide → long) | Silver | 370 meter columns become rows, so one code path serves any number of meters |
| Column expressions + `when` | Silver classification | reject reasons and quality flags computed in one pass, no Python UDF |
| **Broadcast join** | Silver (meter activity window), Gold (holidays, synthetic groups) | small dimension tables are sent to every task, avoiding a shuffle of 52 M rows |
| `groupBy().agg()` (wide transformation) | every Gold table | hourly/daily/monthly roll-ups, shuffle by key |
| **Window functions** | Gold (`RANK` in summary), anomalies (8-week same-hour window, `percentile_approx`), features (lags via `rangeBetween` on epoch seconds) | row-relative computations without self-joins |
| `partitionBy` on write | Silver `year/month`, Gold hourly `year`, features `horizon_h` | partition pruning for time-bounded queries |
| **Spark SQL + Hive catalog** | `catalog.py` | external tables over the lake, `MSCK REPAIR` for partitions, SQL sample queries |
| `applyInPandas` | anomalies (Isolation Forest per meter) | per-group Python model training, run in parallel across meter groups |
| AQE | session default | coalesces small shuffle partitions at run time |
| `cache()` | benchmarks group 4 | measured benefit of reusing a filtered subset |
| `repartition` / `coalesce` | benchmarks demo | full shuffle vs merge-only, with resulting file counts |
| Noop sink | benchmarks | time computation without timing output writes |
| Monitoring REST API | `spark_metrics.py` | jobs/stages/tasks/shuffle/spill per pipeline step, stored with each run |

## 3. Design choices that came from measurement

* **Duplicate detection on wide rows.** The first Silver version found duplicate
  `(meter, timestamp)` pairs with a window over 52 M long rows. On the full file it was
  still running after 30 minutes. Duplicates come from whole repeated source lines, so the
  check now runs on the 140 k wide rows and only joins back when duplicates exist. The full
  Silver step then finished in about 10 minutes (see `PIPELINE_METRICS.md`).
* **Serving mart instead of querying the lake from the API.** A Spark session has seconds
  of start-up and needs gigabytes of memory, which is wrong for a web request. Spark writes
  small Parquet extracts and the API reads them with pyarrow filters.
* **Thread caps for scikit-learn next to Spark.** Gradient boosting used every core through
  OpenMP while Spark held the same cores, and slowed to minutes per meter. `threadpoolctl`
  caps model threads (`GRIDWISE_ML_THREADS`), bringing it down to seconds.
* **Hive-compatible types.** `TIMESTAMP_NTZ` cannot be stored in the Hive metastore, so the
  lake uses `TIMESTAMP` with the session and JVM time zone fixed to UTC. Wall-clock values
  therefore round-trip unchanged.
* **HDFS replication set by the client.** Replication is decided by the writer, so the Spark
  session sets `dfs.replication` to match the single DataNode
  (`GRIDWISE_HDFS_REPLICATION=1`). This was found by inspecting the file status in the
  Spark demo output.

## 4. Fault tolerance (what is and is not shown)

* **Shown:** RDD lineage (`toDebugString` in the evidence report). A lost partition is
  recomputed from it. On a cluster a failed task is retried (`spark.task.maxFailures`, default 4). Plain `local[N]` mode does not retry tasks; `local[N,F]` would allow F attempts.
* **Not shown:** executor or node loss, and HDFS block re-replication. Both need more than
  one node.
