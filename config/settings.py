"""Centralised configuration. Every tunable value comes from environment variables
(prefix ``GRIDWISE_``) or a ``.env`` file; nothing else in the code base hardcodes
paths, Spark resources or limits."""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="GRIDWISE_", env_file=".env", extra="ignore")

    # ---- deployment ---------------------------------------------------------
    environment: str = Field("development", description="development | test | production")
    # Lake root: hdfs://host:port/path (HDFS mode) or file:///abs/path (local mode)
    lake_root: str = "file://" + str(PROJECT_ROOT / "var" / "lake")
    # Local, approved directories (all file access is restricted to these)
    var_dir: Path = PROJECT_ROOT / "var"
    landing_dir: Path = PROJECT_ROOT / "var" / "landing"
    serving_dir: Path = PROJECT_ROOT / "var" / "serving"
    models_dir: Path = PROJECT_ROOT / "var" / "models"
    logs_dir: Path = PROJECT_ROOT / "var" / "logs"
    metastore_dir: Path = PROJECT_ROOT / "var" / "metastore"
    registry_db: Path = PROJECT_ROOT / "var" / "registry.sqlite3"
    reference_dir: Path = PROJECT_ROOT / "reference"

    # ---- Spark ----------------------------------------------------------------
    spark_master: str = "local[4]"
    spark_driver_memory: str = "4g"
    spark_executor_memory: str = "2g"
    spark_executor_instances: int = 2  # only used for non-local masters
    spark_shuffle_partitions: int = 16
    spark_enable_hive: bool = True
    spark_ui_enabled: bool = True
    spark_ui_port: int = 4040

    # ---- data semantics -------------------------------------------------------
    source_timezone: str = "Europe/Lisbon"
    interval_minutes: int = 15

    # ---- API ------------------------------------------------------------------
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    api_base_url: str = "http://127.0.0.1:8000"
    cors_origins: list[str] = ["http://localhost:8501", "http://127.0.0.1:8501"]
    hdfs_replication: int = 1  # client-side dfs.replication; must not exceed the number of DataNodes
    max_upload_mb: int = 1024
    job_timeout_seconds: int = 3600
    max_concurrent_jobs: int = 1
    page_size_max: int = 1000
    debug: bool = False

    # ---- ML -------------------------------------------------------------------
    random_seed: int = 42
    ml_threads: int = 2  # BLAS/OpenMP threads for scikit-learn (avoid oversubscription with Spark)
    forecast_meters: int = 8  # number of meters selected (deterministically) for forecasting
    forecast_train_start: str = "2012-01-01"  # meters must be active from here (UCI: 212 start late)
    train_end: str = "2013-12-31 23:00:00"
    validation_end: str = "2014-06-30 23:00:00"

    @field_validator("lake_root")
    @classmethod
    def _lake_scheme(cls, v: str) -> str:
        if not (v.startswith("hdfs://") or v.startswith("file://")):
            raise ValueError("GRIDWISE_LAKE_ROOT must start with hdfs:// or file://")
        return v.rstrip("/")

    @property
    def lake_mode(self) -> str:
        return "hdfs" if self.lake_root.startswith("hdfs://") else "local"

    def ensure_dirs(self) -> None:
        for d in (self.var_dir, self.landing_dir, self.serving_dir, self.models_dir,
                  self.logs_dir, self.metastore_dir):
            d.mkdir(parents=True, exist_ok=True)
        if self.lake_mode == "local":
            Path(self.lake_root.removeprefix("file://")).mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    s = Settings()
    s.ensure_dirs()
    return s
