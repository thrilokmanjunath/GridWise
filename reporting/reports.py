"""Report builders: turn serving-mart outputs into CSV / JSON / Markdown exports.
Reports only re-format results that the pipeline produced; they compute nothing new."""
from __future__ import annotations

import io
import json

import pandas as pd

from backend.services import serving_reader as sr

REPORT_TYPES = {
    "data_quality": "Bronze/Silver data-quality report",
    "benchmarks": "Spark processing benchmarks",
    "energy_summary": "Per-meter energy KPIs",
    "forecast_evaluation": "Forecast model comparison (validation and test)",
    "anomalies": "Anomaly alerts with investigation status",
}


def _md_table(df: pd.DataFrame, max_rows: int = 60) -> str:
    df = df.head(max_rows)
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for _, r in df.iterrows():
        lines.append("| " + " | ".join(_fmt(v) for v in r.values) + " |")
    return "\n".join(lines)


def _fmt(v) -> str:
    if isinstance(v, float):
        return f"{v:,.3f}"
    return str(v)


def frame_for(ds: str, kind: str, statuses: dict) -> tuple[pd.DataFrame, dict]:
    if kind == "data_quality":
        q = sr.read_json(ds, "quality_report.json")
        rows = [{"metric": k, "value": json.dumps(v, default=str) if isinstance(v, (dict, list)) else v}
                for k, v in q.items() if k not in ("dst_analysis", "worst_gap_meters")]
        return pd.DataFrame(rows), q
    if kind == "benchmarks":
        b = sr.read_json(ds, "benchmarks.json")
        df = pd.DataFrame([{k: v for k, v in r.items() if k != "plan"} for r in b["results"]])
        df["runs_seconds"] = df["runs_seconds"].astype(str)
        return df, {k: v for k, v in b.items() if k != "results"}
    if kind == "energy_summary":
        return sr.read_table(ds, "meter_summary").sort_values("energy_rank"), {}
    if kind == "forecast_evaluation":
        m = sr.read_json(ds, "forecast/forecast_metrics.json")
        rows = []
        for r in m["metrics"]:
            for split in ("validation", "test"):
                x = r[split]
                rows.append({"meter_id": r["meter_id"], "horizon_h": r["horizon_h"], "model": r["model"],
                             "selected": r["selected"], "split": split, "mae_kw": x["mae_kw"], "rmse_kw": x["rmse_kw"],
                             "mape_pct": x["mape"]["value_pct"], "daily_peak_mae_kw": x["daily_peak_mae_kw"],
                             "peak_hour_within_1h_pct": x["peak_hour_within_1h_pct"], "hours": x["n_hours"]})
        return pd.DataFrame(rows), {"split": m["split"], "selection_rule": m["selection_rule"]}
    if kind == "anomalies":
        a = sr.read_table(ds, "anomaly_alerts")
        a["status"] = [statuses.get(i, {}).get("status", "open") for i in a["alert_id"]]
        return a.sort_values(["meter_id", "detected_at"]), sr.read_json(ds, "anomaly_summary.json")
    raise KeyError(kind)


def render(df: pd.DataFrame, meta: dict, kind: str, fmt: str, dataset_id: str) -> tuple[bytes, str]:
    if fmt == "csv":
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        return buf.getvalue().encode(), "text/csv"
    if fmt == "json":
        payload = {"report": kind, "dataset_id": dataset_id, "meta": meta,
                   "rows": json.loads(df.to_json(orient="records", date_format="iso"))}
        return json.dumps(payload, indent=2, default=str).encode(), "application/json"
    md = [f"# GRIDWISE report: {REPORT_TYPES.get(kind, kind)}", "", f"Dataset: `{dataset_id}`", ""]
    if meta:
        md += ["## Context", "", "```json", json.dumps(meta, indent=2, default=str)[:6000], "```", ""]
    md += ["## Data", "", _md_table(df), ""]
    if len(df) > 60:
        md.append(f"_{len(df)} rows in total; export CSV for all rows._")
    return "\n".join(md).encode(), "text/markdown"


def scenario_report(result: dict, fmt: str) -> tuple[bytes, str]:
    series = pd.DataFrame(result["series"])
    if fmt == "csv":
        return series.to_csv(index=False).encode(), "text/csv"
    if fmt == "json":
        return json.dumps(result, indent=2, default=str).encode(), "application/json"
    s = result["summary"]
    md = ["# GRIDWISE optimisation scenario", "", f"Entity: {result['scope']} `{result['entity_id']}`", "",
          "## Parameters", "", "```json", json.dumps(result["params"], indent=2), "```", "", "## Results", "",
          _md_table(pd.DataFrame([{"metric": k, "value": v} for k, v in s.items() if not isinstance(v, list)])),
          "", "## Constraint checks", "", _md_table(pd.DataFrame(result["constraint_checks"])), "",
          "## Impact (estimated, not measured)", "", "```json", json.dumps(result["impact"], indent=2, default=str), "```",
          "", "## Assumptions", ""] + [f"- {a}" for a in result["assumptions"]]
    return "\n".join(md).encode(), "text/markdown"
