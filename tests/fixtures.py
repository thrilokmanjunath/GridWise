"""TEST FIXTURE DATA - synthetic, generated deterministically for automated tests only.
Never mixed with the real UCI data; written only into temporary test directories."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd


def synthetic_uci_file(path: Path, meters: int = 3, start: str = "2011-01-01 00:15:00",
                       end: str = "2015-01-01 00:00:00", seed: int = 7, late_start_days: int = 60,
                       inject_errors: bool = False) -> pd.DataFrame:
    """Write a file in the UCI wide layout. Returns the long-format truth table
    (timestamp, meter_id, kw) of the values written (before injected errors)."""
    rng = np.random.default_rng(seed)
    ts = pd.date_range(start, end, freq="15min")
    hours = np.asarray(ts.hour + ts.minute / 60, dtype=float)
    dow = np.asarray(ts.dayofweek)
    doy = np.asarray(ts.dayofyear)
    cols = {}
    for m in range(1, meters + 1):
        base = 20 * m
        daily = 1 + 0.6 * np.exp(-((hours - 13) ** 2) / 10) + 0.4 * np.exp(-((hours - 20) ** 2) / 4)
        weekly = np.where(dow >= 5, 0.7, 1.0)
        season = 1 + 0.15 * np.cos(2 * np.pi * (doy - 15) / 365)
        kw = base * daily * weekly * season * (1 + 0.05 * rng.standard_normal(len(ts)))
        kw = np.clip(kw, 0, None).round(4)
        if m == meters and late_start_days:
            kw[: late_start_days * 96] = 0.0  # meter commissioned later -> leading zeros
        cols[f"MT_{m:03d}"] = kw
    wide = pd.DataFrame(cols, index=ts)
    truth = wide.stack().rename("kw").reset_index().rename(columns={"level_0": "timestamp", "level_1": "meter_id"})
    lines = ['"";' + ";".join(f'"{c}"' for c in wide.columns)]
    for t, row in zip(wide.index, wide.to_numpy()):
        lines.append(f'"{t:%Y-%m-%d %H:%M:%S}";' + ";".join(_comma(v) for v in row))
    if inject_errors:
        # 1 duplicated timestamp row (identical), 1 invalid number, 1 negative value, 1 off-grid timestamp
        lines.insert(10, lines[9])
        parts = lines[20].split(";")
        parts[1] = "abc"
        lines[20] = ";".join(parts)
        parts = lines[30].split(";")
        parts[2] = "-5,0"
        lines[30] = ";".join(parts)
        lines.append('"2015-01-01 00:07:00";' + ";".join("1,0" for _ in wide.columns))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return truth


def _comma(v: float) -> str:
    s = repr(float(v))
    return s.replace(".", ",") if "." in s else s
