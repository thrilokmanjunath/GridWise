"""Upload validation: extension, size, content sniffing and schema detection.

Only two declared input contracts are accepted (no guessing of units):

* ``uci_wide`` - the UCI ElectricityLoadDiagrams layout: ``;`` separated, decimal
  commas, first column = interval-END timestamp, one column per meter ``MT_nnn``,
  values = average kW over the interval.
* ``long_csv`` / ``long_parquet`` - one reading per row with columns
  ``timestamp`` (interval end, local wall clock), ``meter_id`` and ``demand_kw``
  (average kW over the interval).
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path

ALLOWED_EXTENSIONS = {".csv", ".txt", ".parquet"}
METER_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")
UCI_METER_RE = re.compile(r"^MT_\d{3}$")
LONG_REQUIRED = ("timestamp", "meter_id", "demand_kw")
SNIFF_BYTES = 256 * 1024


class ValidationError(ValueError):
    """Raised when an upload violates the declared contract. Message is user-safe."""


@dataclass
class FileInspection:
    source_format: str
    columns: list[str]
    meter_ids: list[str]
    delimiter: str | None
    decimal: str | None
    preview_rows: list[list[str]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def schema_dict(self) -> dict:
        if self.source_format == "uci_wide":
            fields = [{"name": "timestamp", "type": "string -> TIMESTAMP (local wall clock)", "role": "interval end"}]
            fields += [{"name": m, "type": "string (decimal comma) -> DOUBLE", "unit": "kW (interval mean)"}
                       for m in self.meter_ids]
        else:
            fields = [{"name": "timestamp", "type": "TIMESTAMP (local wall clock)", "role": "interval end"},
                      {"name": "meter_id", "type": "STRING"},
                      {"name": "demand_kw", "type": "DOUBLE", "unit": "kW (interval mean)"}]
        return {"source_format": self.source_format, "delimiter": self.delimiter,
                "decimal": self.decimal, "n_columns": len(self.columns),
                "n_meters_declared": len(self.meter_ids), "fields": fields}


def safe_original_name(name: str) -> str:
    """Basename only, restricted character set: never used as a path component."""
    base = Path(name.replace("\\", "/")).name
    cleaned = re.sub(r"[^A-Za-z0-9._\-]", "_", base)[:128]
    if not cleaned or cleaned.startswith("."):
        raise ValidationError("invalid file name")
    return cleaned


def check_extension(name: str) -> str:
    ext = Path(name).suffix.lower()
    if ext not in ALLOWED_EXTENSIONS:
        raise ValidationError(f"unsupported file extension '{ext}'; allowed: {sorted(ALLOWED_EXTENSIONS)}")
    return ext


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def inspect_file(path: Path, ext: str) -> FileInspection:
    """Sniff content and detect which declared contract the file follows."""
    if path.stat().st_size == 0:
        raise ValidationError("file is empty")
    if ext == ".parquet":
        return _inspect_parquet(path)
    return _inspect_text(path)


def _inspect_parquet(path: Path) -> FileInspection:
    with path.open("rb") as f:
        head = f.read(4)
        f.seek(-4, 2)
        tail = f.read(4)
    if head != b"PAR1" or tail != b"PAR1":
        raise ValidationError("file does not have a valid Parquet signature")
    import pyarrow.parquet as pq  # metadata only - data is read by Spark

    schema = pq.read_schema(path)
    cols = list(schema.names)
    missing = [c for c in LONG_REQUIRED if c not in cols]
    if missing:
        raise ValidationError(f"Parquet file missing required columns {missing}")
    return FileInspection("long_parquet", cols, [], None, None)


def _inspect_text(path: Path) -> FileInspection:
    with path.open("rb") as f:
        raw = f.read(SNIFF_BYTES)
    if b"\x00" in raw:
        raise ValidationError("binary content detected in a text upload")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as e:
        # the sniff window may cut a multi-byte character at the end
        text = raw[: e.start].decode("utf-8") if e.start > len(raw) - 4 else None
        if text is None:
            raise ValidationError("file is not valid UTF-8 text") from None
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if len(lines) < 2:
        raise ValidationError("file needs a header and at least one data row")
    header = lines[0]
    if header.count(";") > header.count(","):
        cols = [c.strip().strip('"') for c in header.split(";")]
        meters = cols[1:]
        if cols[0] != "" and cols[0].lower() not in ("timestamp", "datetime"):
            raise ValidationError("semicolon file: first header cell must be empty or 'timestamp'")
        bad = [m for m in meters if not UCI_METER_RE.match(m)]
        if not meters or bad:
            raise ValidationError(f"semicolon file: meter columns must match MT_nnn (bad: {bad[:5]})")
        if len(set(meters)) != len(meters):
            raise ValidationError("duplicate meter columns in header")
        preview = [[c.strip('"') for c in ln.split(";")[:8]] for ln in lines[1:6]]
        for row in preview:
            if not re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}(:\d{2})?$", row[0]):
                raise ValidationError(f"unparseable timestamp in preview row: '{row[0][:30]}'")
        return FileInspection("uci_wide", cols, meters, ";", ",", preview)
    cols = [c.strip().strip('"').lower() for c in header.split(",")]
    missing = [c for c in LONG_REQUIRED if c not in cols]
    if missing:
        raise ValidationError(f"CSV missing required columns {missing}; expected {list(LONG_REQUIRED)}")
    preview = [ln.split(",")[: len(cols)] for ln in lines[1:6]]
    return FileInspection("long_csv", cols, [], ",", ".", preview)
