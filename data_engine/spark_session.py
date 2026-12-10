"""Single place where SparkSessions are created, so resources are configurable and
consistent across pipeline jobs, benchmarks and tests."""
from __future__ import annotations

import os
import sys
import time

from pyspark.sql import SparkSession

from config.settings import Settings, get_settings


def _pin_python_timezone() -> None:
    """PySpark converts TIMESTAMP values with the Python process time zone on collect();
    pin it to UTC so wall-clock values round-trip unchanged on any laptop."""
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()


def build_spark(app_name: str = "gridwise", settings: Settings | None = None,
                extra_conf: dict[str, str] | None = None) -> SparkSession:
    s = settings or get_settings()
    _pin_python_timezone()
    py_exec = os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    driver_py_exec = os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(s.spark_master)
        .config("spark.pyspark.python", py_exec)
        .config("spark.pyspark.driver.python", driver_py_exec)
        .config("spark.driver.memory", s.spark_driver_memory)
        .config("spark.executor.memory", s.spark_executor_memory)
        .config("spark.sql.shuffle.partitions", str(s.spark_shuffle_partitions))
        # Source timestamps are local wall-clock values without offsets. They are stored
        # as Spark TIMESTAMP with session TZ = UTC, i.e. the stored instant's UTC
        # rendering IS the wall-clock value; no implicit shifting anywhere. (TIMESTAMP_NTZ
        # would be semantically nicer but the Hive metastore cannot store it.)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", str(s.spark_ui_enabled).lower())
        .config("spark.ui.port", str(s.spark_ui_port))
        .config("spark.sql.warehouse.dir", str(s.metastore_dir / "warehouse"))
        .config("spark.driver.extraJavaOptions",
                f"-Dderby.system.home={s.metastore_dir} -Duser.timezone=UTC")
    )
    if s.spark_master.startswith("local"):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        builder = (builder
                   .config("spark.driver.bindAddress", "127.0.0.1")
                   .config("spark.driver.host", "127.0.0.1"))
    else:
        builder = builder.config("spark.executor.instances", str(s.spark_executor_instances))
    if s.lake_mode == "hdfs":
        # hdfs://host:port/path -> hdfs://host:port
        authority = "/".join(s.lake_root.split("/")[:3])
        builder = (builder.config("spark.hadoop.fs.defaultFS", authority)
                   # replication is chosen by the *client* when a file is written; without this the
                   # Hadoop default (3) is used and blocks stay under-replicated on a 1-DataNode HDFS
                   .config("spark.hadoop.dfs.replication", str(s.hdfs_replication)))
    if s.spark_enable_hive:
        builder = (builder
                   .config("javax.jdo.option.ConnectionURL",
                           f"jdbc:derby:;databaseName={s.metastore_dir / 'metastore_db'};create=true")
                   .enableHiveSupport())
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
