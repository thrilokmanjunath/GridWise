"""Bronze layer: preserve the original file byte-for-byte in the lake and record a
manifest with provenance, schema, record count and processing status."""
from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession

from config.logging_config import get_logger
from data_engine.lake import LakeFS, lake_paths
from data_engine.registry import Registry, now_iso

log = get_logger(__name__)


def ingest_to_bronze(spark: SparkSession, registry: Registry, dataset_id: str) -> dict:
    ds = registry.get_dataset(dataset_id)
    if ds is None:
        raise KeyError(f"unknown dataset {dataset_id}")
    from config.settings import get_settings

    settings = get_settings()
    local_file = (settings.landing_dir / ds["stored_filename"]).resolve()
    if settings.landing_dir.resolve() not in local_file.parents:
        raise PermissionError("landing file outside approved directory")
    if not local_file.exists():
        raise FileNotFoundError(f"landing file missing for {dataset_id}")

    paths = lake_paths()
    fs = LakeFS(spark, paths.root)
    target_dir = paths.bronze_dataset(dataset_id)
    target_file = f"{target_dir}/{ds['source_filename']}"
    fs.mkdirs(target_dir)
    fs.copy_from_local(str(local_file), target_file)
    stored = fs.du(target_file)
    if stored["bytes"] != ds["size_bytes"]:
        raise IOError(f"bronze copy size mismatch: {stored['bytes']} != {ds['size_bytes']}")

    # Record count, computed by Spark over the copy that now lives in the lake.
    if ds["source_format"] == "long_parquet":
        record_count = spark.read.parquet(target_file).count()
    else:
        record_count = spark.read.text(target_file).filter("length(trim(value)) > 0").count() - 1

    manifest = {
        "dataset_id": dataset_id,
        "source_filename": ds["source_filename"],
        "source_format": ds["source_format"],
        "sha256": ds["sha256"],
        "size_bytes": ds["size_bytes"],
        "ingested_at": now_iso(),
        "bronze_path": target_file,
        "record_count": record_count,
        "record_unit": "rows (wide: one timestamp x all meters)" if ds["source_format"] == "uci_wide" else "readings",
        "schema": ds["schema"],
        "source_metadata": ds["source_metadata"],
        "status": "bronze_ingested",
    }
    fs.write_text(f"{target_dir}/_manifest.json", json.dumps(manifest, indent=2))
    registry.update_dataset(dataset_id, status="bronze_ingested", bronze_path=target_file,
                            record_count=record_count)
    log.info("bronze ingest complete", extra={"dataset_id": dataset_id, "records": record_count,
                                              "bytes": stored["bytes"]})
    return manifest


def register_local_file(registry: Registry, src: Path, source_metadata: dict,
                        original_name: str | None = None, dataset_id: str | None = None) -> str:
    """Validate a local file, copy it into the landing directory and register it.
    Used by the CLI and by the upload endpoint (which first streams to a temp file)."""
    import shutil
    import uuid

    from config.settings import get_settings
    from data_engine.validation.file_validator import (check_extension, inspect_file,
                                                       safe_original_name, sha256_file)

    settings = get_settings()
    name = safe_original_name(original_name or src.name)
    ext = check_extension(name)
    size = src.stat().st_size
    if size > settings.max_upload_mb * 1024 * 1024:
        from data_engine.validation.file_validator import ValidationError
        raise ValidationError(f"file exceeds {settings.max_upload_mb} MB limit")
    inspection = inspect_file(src, ext)
    stored = f"{uuid.uuid4().hex}{ext}"
    dest = settings.landing_dir / stored
    if src.resolve() != dest.resolve():
        shutil.copyfile(src, dest)
    return registry.add_dataset(source_filename=name, stored_filename=stored,
                                source_format=inspection.source_format, sha256=sha256_file(dest),
                                size_bytes=size, schema=inspection.schema_dict(),
                                source_metadata=source_metadata, dataset_id=dataset_id)
