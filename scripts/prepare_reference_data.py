"""Create (1) the real development subset of the UCI file and (2) the SYNTHETIC meter
group mapping used to demonstrate building/group-level joins.

* Dev subset: the first N meter columns of the real UCI file, all rows, same format.
  This is real data (a column subset), used for fast tests.
* Group mapping: the UCI data has no building information. Meters are assigned to
  groups deterministically (by meter number) purely to exercise the group-level join
  and aggregation code. Every row is labelled is_synthetic=true and the UI shows it.

Usage: python -m scripts.prepare_reference_data --source /path/LD2011_2014.txt
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def make_dev_subset(source: Path, dest: Path, n_meters: int) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with source.open("r", encoding="utf-8") as fin, dest.open("w", encoding="utf-8", newline="") as fout:
        for line in fin:
            parts = line.rstrip("\n").split(";")
            fout.write(";".join(parts[: n_meters + 1]) + "\n")


def make_group_mapping(dest: Path, n_meters: int = 370, group_size: int = 37) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["meter_id", "group_id", "group_name", "is_synthetic", "note"])
        for i in range(1, n_meters + 1):
            g = (i - 1) // group_size + 1
            w.writerow([f"MT_{i:03d}", f"G{g:02d}", f"Synthetic group {g:02d} (MT_{(g-1)*group_size+1:03d}-"
                        f"MT_{min(g*group_size, n_meters):03d})", "true",
                        "SYNTHETIC grouping by meter number; not real buildings"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", type=Path, required=True)
    ap.add_argument("--dev-meters", type=int, default=20)
    a = ap.parse_args()
    make_dev_subset(a.source, ROOT / "var" / "datasets" / f"LD2011_2014_dev{a.dev_meters}.txt", a.dev_meters)
    make_group_mapping(ROOT / "reference" / "meter_groups.csv")
    print("done")
