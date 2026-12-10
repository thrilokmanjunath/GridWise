"""Spark architecture demonstration for the ESE viva. Every number in the output is
measured from the running SparkSession - nothing is hardcoded.

Shows: driver/executors (from the REST API), partitions and records per partition,
lazy evaluation (transformations return instantly, the action does the work), the DAG /
physical plan with its shuffle (Exchange) boundaries, stages/tasks created by one
action, RDD lineage (basis of fault tolerance), and HDFS block placement.
"""
from __future__ import annotations

import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from data_engine.benchmarks.bench import explain_string
from data_engine.lake import LakeFS, lake_paths
from data_engine.registry import now_iso
from data_engine.serving import write_json
from data_engine.spark_metrics import collect_execution_summary, executor_info, last_job_id


def run_demo(spark: SparkSession, dataset_id: str) -> dict:
    p = lake_paths()
    fs = LakeFS(spark, p.root)
    path = p.silver_readings(dataset_id)

    # Partitions of the input
    df = spark.read.parquet(path)
    n_parts = df.rdd.getNumPartitions()
    per_part = (df.groupBy(F.spark_partition_id().alias("partition")).count()
                .agg(F.min("count").alias("min"), F.max("count").alias("max"), F.avg("count").alias("avg"),
                     F.count(F.lit(1)).alias("non_empty")).first().asDict())

    # Lazy evaluation
    t = time.perf_counter()
    q = (df.filter("is_analysable").withColumn("d", F.to_date("interval_start"))
         .groupBy("meter_id", "d").agg(F.sum("energy_kwh").alias("kwh"))
         .groupBy("meter_id").agg(F.max("kwh").alias("max_daily_kwh")))
    transform_ms = (time.perf_counter() - t) * 1000
    before = last_job_id(spark)
    t = time.perf_counter()
    rows = q.count()
    action_s = time.perf_counter() - t
    exec_summary = collect_execution_summary(spark, before)

    # Narrow vs wide transformation plans
    narrow = df.filter("demand_kw > 100").select("meter_id", "demand_kw")
    wide = df.groupBy("meter_id").agg(F.sum("energy_kwh"))
    plan_wide = explain_string(q, "formatted")

    # HDFS block placement for one Silver file
    files = sorted(fs.list_files(path), key=lambda f: -f["bytes"])[:3]
    return_payload = {
        "generated_at": now_iso(),
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "deployment_note": ("local[N]: the driver and N executor threads run in ONE JVM on one machine. "
                            "Partitions/tasks/stages/shuffles behave as on a cluster, but there is no network "
                            "shuffle, no data locality across nodes and no executor-loss recovery to observe."
                            if spark.sparkContext.master.startswith("local") else "cluster mode"),
        "executors": executor_info(spark),
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "adaptive_query_execution": spark.conf.get("spark.sql.adaptive.enabled"),
        "input": {"path": path, "partitions": n_parts, "records_per_partition": per_part},
        "lazy_evaluation": {"transformations_ms": round(transform_ms, 2), "action": "count()",
                            "action_seconds": round(action_s, 3), "result_rows": rows,
                            "explanation": "Defining filter/withColumn/groupBy only builds a logical plan "
                                           "(milliseconds). The count() action triggers the jobs below."},
        "action_execution": exec_summary,
        "plans": {"narrow_filter_select": explain_string(narrow, "simple"),
                  "wide_groupby": explain_string(wide, "simple"),
                  "two_level_aggregation_formatted": plan_wide},
        "shuffle_explanation": "Each 'Exchange hashpartitioning' in the physical plan is a shuffle boundary: "
                               "rows are redistributed by key and a new stage starts.",
        "lineage": q.rdd.toDebugString().decode() if isinstance(q.rdd.toDebugString(), bytes) else q.rdd.toDebugString(),
        "fault_tolerance": "Lost partitions are recomputed from lineage (the plan above); HDFS stores blocks "
                           "with a replication factor (1 here, single DataNode - so no storage redundancy).",
        "storage_files_sample": files,
    }
    write_json(dataset_id, "spark_demo.json", return_payload)
    return {"partitions": n_parts, "action_seconds": round(action_s, 3)}
