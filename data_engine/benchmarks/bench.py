"""Spark performance benchmarks with equivalent workloads.

Methodology
-----------
* Every timed query is executed with the ``noop`` sink (``df.write.format("noop")``),
  which forces full execution of the plan without paying output-writing costs.
* 1 untimed warm-up run, then ``repeats`` timed runs; the median is reported together
  with every raw timing.
* The same logical query is run against each storage layout; output row counts are
  recorded so equivalence can be checked (they must match).
* Runs on the machine's configured Spark master. In local mode all "executors" are
  threads of one JVM: results show I/O-format, pruning, shuffle-sizing and caching
  effects, NOT multi-node scaling (network shuffle, data locality, stragglers).
"""
from __future__ import annotations

import contextlib
import io
import statistics
import time
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.logging_config import get_logger
from config.settings import get_settings
from data_engine.lake import LakeFS, lake_paths
from data_engine.registry import now_iso
from data_engine.serving import write_json

log = get_logger(__name__)


def explain_string(df: DataFrame, mode: str = "formatted") -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def time_query(spark: SparkSession, build: Callable[[], DataFrame], repeats: int) -> dict:
    df = build()
    df.write.format("noop").mode("overwrite").save()  # warm-up (JIT, file listing cache)
    times = []
    for _ in range(repeats):
        df = build()
        t = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - t)
    out_rows = build().count()
    return {"median_seconds": round(statistics.median(times), 3), "runs_seconds": [round(x, 3) for x in times],
            "output_records": out_rows, "plan": explain_string(build())[:6000]}


def run_benchmarks(spark: SparkSession, dataset_id: str, repeats: int = 3) -> dict:
    s = get_settings()
    p = lake_paths()
    fs = LakeFS(spark, p.root)
    t0 = time.perf_counter()
    silver_path = p.silver_readings(dataset_id)
    silver = spark.read.parquet(silver_path)
    input_records = silver.count()
    cols = ["meter_id", "interval_start", "demand_kw", "energy_kwh", "is_analysable", "year", "month"]

    # ---- prepare identical data in different layouts (untimed) -------------
    layouts = {
        "csv_long": p.bench(f"{dataset_id}/csv_long"),
        "parquet_unpartitioned": p.bench(f"{dataset_id}/parquet_unpartitioned"),
        "parquet_year_month": silver_path,
        "parquet_by_meter": p.bench(f"{dataset_id}/parquet_by_meter"),
    }
    base = silver.select(*cols)
    if not fs.exists(layouts["csv_long"]):
        base.write.mode("overwrite").option("header", True).csv(layouts["csv_long"])
    if not fs.exists(layouts["parquet_unpartitioned"]):
        base.write.mode("overwrite").parquet(layouts["parquet_unpartitioned"])
    if not fs.exists(layouts["parquet_by_meter"]):
        base.repartition("meter_id").write.mode("overwrite").partitionBy("meter_id").parquet(layouts["parquet_by_meter"])
    csv_schema = ("meter_id STRING, interval_start TIMESTAMP, demand_kw DOUBLE, energy_kwh DOUBLE, "
                  "is_analysable BOOLEAN, year INT, month INT")

    def reader(layout: str) -> Callable[[], DataFrame]:
        if layout == "csv_long":
            return lambda: spark.read.option("header", True).schema(csv_schema).csv(layouts[layout])
        return lambda: spark.read.parquet(layouts[layout])

    storage = {k: fs.du(v) for k, v in layouts.items()}
    results: list[dict] = []

    def record(group: str, variant: str, build: Callable[[], DataFrame], **meta) -> None:
        r = time_query(spark, build, repeats)
        r.update({"group": group, "variant": variant, "input_records": input_records, **meta})
        results.append(r)
        log.info("benchmark", extra={"group": group, "variant": variant, "median_s": r["median_seconds"]})

    # 1. CSV vs Parquet: same full-scan aggregation
    full_agg = lambda df: df.filter("is_analysable").groupBy("meter_id").agg(F.sum("energy_kwh").alias("kwh"), F.max("demand_kw").alias("peak"))  # noqa: E731
    for layout in ("csv_long", "parquet_unpartitioned"):
        rd = reader(layout)
        record("1_format", layout, lambda rd=rd: full_agg(rd()),
               storage_bytes=storage[layout]["bytes"], storage_files=storage[layout]["files"],
               input_partitions=rd().rdd.getNumPartitions())
    # Column pruning: Parquet reads only the needed columns
    for layout in ("csv_long", "parquet_unpartitioned"):
        rd = reader(layout)
        record("1_format_single_column", layout, lambda rd=rd: rd().agg(F.sum("energy_kwh")),
               storage_bytes=storage[layout]["bytes"])

    # 2. Partition layout: selective query (one month) and full aggregation
    month_q = lambda df: df.filter((F.col("year") == 2014) & (F.col("month") == 1) & F.col("is_analysable")).groupBy("meter_id").agg(F.sum("energy_kwh").alias("kwh"))  # noqa: E731
    meter_q = lambda df: df.filter((F.col("meter_id") == "MT_010") & F.col("is_analysable")).groupBy("year", "month").agg(F.sum("energy_kwh").alias("kwh"))  # noqa: E731
    for layout in ("parquet_unpartitioned", "parquet_year_month", "parquet_by_meter"):
        rd = reader(layout)
        meta = {"storage_bytes": storage[layout]["bytes"], "storage_files": storage[layout]["files"],
                "input_partitions": rd().rdd.getNumPartitions()}
        record("2_partition_one_month", layout, lambda rd=rd: month_q(rd()), **meta)
        record("2_partition_one_meter", layout, lambda rd=rd: meter_q(rd()), **meta)
        record("2_partition_full_aggregation", layout, lambda rd=rd: full_agg(rd()), **meta)

    # 3. Shuffle partition count for a wide aggregation (meter x day)
    daily_q = lambda: reader("parquet_year_month")().filter("is_analysable").groupBy("meter_id", F.to_date("interval_start").alias("d")).agg(F.sum("energy_kwh"))  # noqa: E731
    original = spark.conf.get("spark.sql.shuffle.partitions")
    aqe = spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.adaptive.enabled", "false")  # isolate the effect of the setting
    for n in (4, 16, 64, 200):
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        record("3_shuffle_partitions", f"shuffle_partitions={n}", daily_q, shuffle_partitions=n, adaptive=False)
    spark.conf.set("spark.sql.shuffle.partitions", original)
    spark.conf.set("spark.sql.adaptive.enabled", aqe)

    # 4. Cached vs uncached: three different queries over the same filtered subset
    subset = lambda: reader("parquet_year_month")().filter((F.col("year") == 2014) & F.col("is_analysable"))  # noqa: E731
    queries = [lambda d: d.groupBy("meter_id").agg(F.sum("energy_kwh")),
               lambda d: d.groupBy("month").agg(F.max("demand_kw")),
               lambda d: d.groupBy(F.hour("interval_start")).agg(F.avg("demand_kw"))]

    def run_three(df: DataFrame) -> float:
        t = time.perf_counter()
        for q in queries:
            q(df).write.format("noop").mode("overwrite").save()
        return time.perf_counter() - t

    unc = [run_three(subset()) for _ in range(repeats)]
    cached_df = subset().cache()
    t = time.perf_counter()
    cached_rows = cached_df.count()  # materialise the cache
    cache_fill = time.perf_counter() - t
    cac = [run_three(cached_df) for _ in range(repeats)]
    cached_df.unpersist()
    results.append({"group": "4_caching", "variant": "uncached", "median_seconds": round(statistics.median(unc), 3),
                    "runs_seconds": [round(x, 3) for x in unc], "input_records": cached_rows, "output_records": None,
                    "plan": "3 aggregations, each re-reading Parquet"})
    results.append({"group": "4_caching", "variant": "cached", "median_seconds": round(statistics.median(cac), 3),
                    "runs_seconds": [round(x, 3) for x in cac], "input_records": cached_rows, "output_records": None,
                    "cache_fill_seconds": round(cache_fill, 3),
                    "plan": "same 3 aggregations over an in-memory cached DataFrame (InMemoryRelation)"})

    # 5. Aggregation strategy: daily totals from 15-min Silver vs from hourly Gold
    gold_hourly = p.gold(dataset_id, "meter_hourly")
    record("5_aggregation_strategy", "daily_from_15min_silver",
           lambda: reader("parquet_year_month")().filter("is_analysable").groupBy("meter_id", F.to_date("interval_start").alias("d")).agg(F.sum("energy_kwh").alias("kwh")))
    record("5_aggregation_strategy", "daily_from_hourly_gold",
           lambda: spark.read.parquet(gold_hourly).groupBy("meter_id", F.col("date").alias("d")).agg(F.sum("energy_kwh").alias("kwh")))

    # Repartition vs coalesce (plans + resulting file layout)
    rc = repartition_coalesce_demo(spark, dataset_id)

    payload = {"dataset_id": dataset_id, "generated_at": now_iso(), "repeats": repeats,
               "spark_master": spark.sparkContext.master, "default_parallelism": spark.sparkContext.defaultParallelism,
               "driver_memory": s.spark_driver_memory, "lake_root": p.root, "input_records": input_records,
               "storage": storage, "results": results, "repartition_coalesce": rc,
               "environment_note": "Single machine, Spark local mode (driver + executor threads in one JVM); "
                                   "HDFS single NameNode/DataNode if lake_root is hdfs://. Timings are not "
                                   "representative of multi-node clusters.",
               "duration_seconds": round(time.perf_counter() - t0, 1)}
    write_json(dataset_id, "benchmarks.json", payload)
    return {"benchmarks": len(results), "duration_seconds": payload["duration_seconds"]}


def repartition_coalesce_demo(spark: SparkSession, dataset_id: str) -> dict:
    p = lake_paths()
    fs = LakeFS(spark, p.root)
    df = spark.read.parquet(p.gold(dataset_id, "meter_daily"))
    out = {"initial_partitions": df.rdd.getNumPartitions(), "variants": []}
    for label, build in (("repartition(32)", lambda: df.repartition(32)), ("coalesce(2)", lambda: df.coalesce(2)),
                         ("repartition(4, 'year')", lambda: df.repartition(4, "year"))):
        d = build()
        dest = p.bench(f"{dataset_id}/rc_{label.replace('(', '_').replace(')', '').replace(', ', '_').replace(chr(39), '')}")
        t = time.perf_counter()
        d.write.mode("overwrite").parquet(dest)
        secs = time.perf_counter() - t
        files = [f for f in fs.list_files(dest) if f["path"].endswith(".parquet")]
        sizes = sorted(f["bytes"] for f in files)
        out["variants"].append({"variant": label, "partitions": d.rdd.getNumPartitions(),
                                "write_seconds": round(secs, 3), "files": len(files),
                                "min_file_bytes": sizes[0] if sizes else 0, "max_file_bytes": sizes[-1] if sizes else 0,
                                "total_bytes": sum(sizes), "plan": explain_string(d, "simple")})
    return out
