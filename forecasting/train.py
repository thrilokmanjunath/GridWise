"""Forecast training / evaluation pipeline.

* Features: built in Spark (leakage-safe windows), materialised to Gold
  ``forecast_features``; only the selected meters' bounded tables (~35k rows per meter
  and horizon) are converted to Pandas for scikit-learn.
* Split: chronological. train <= train_end < validation <= validation_end < test (configured dates,
  or a derived 60/20/20 time split when the dataset does not cover them; see resolve_split).
* Selection: lowest validation MAE (baselines included - a model must beat them).
* Reported test metrics come from models re-fitted on train+validation and applied
  to the untouched test period.
* Prediction intervals: empirical 10th/90th percentiles of the selected model's
  validation residuals (split-conformal style); their test coverage is reported.
"""
from __future__ import annotations

import hashlib
import json
import platform
import time
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.logging_config import get_logger
from config.settings import get_settings
from data_engine.lake import lake_paths
from data_engine.registry import now_iso
from data_engine.serving import serving_dir, write_json
from forecasting.evaluation.metrics import evaluate
from forecasting.features.build_features import (HORIZONS, build_features, build_future_frame,
                                                 feature_columns, select_meters)
from forecasting.models.candidates import LEARNED, candidate_models

log = get_logger(__name__)
INTERVAL_QUANTILES = (0.10, 0.90)


def chronological_split(df: pd.DataFrame, train_end: str, val_end: str) -> dict[str, pd.DataFrame]:
    t_end, v_end = pd.Timestamp(train_end), pd.Timestamp(val_end)
    out = {"train": df[df["hour_start"] <= t_end],
           "validation": df[(df["hour_start"] > t_end) & (df["hour_start"] <= v_end)],
           "test": df[df["hour_start"] > v_end]}
    # hard guarantee: no temporal overlap
    if len(out["train"]) and len(out["validation"]):
        assert out["train"]["hour_start"].max() < out["validation"]["hour_start"].min()
    if len(out["validation"]) and len(out["test"]):
        assert out["validation"]["hour_start"].max() < out["test"]["hour_start"].min()
    return out


def resolve_split(first: pd.Timestamp, last: pd.Timestamp, train_end: str, val_end: str,
                  train_start: str) -> dict:
    """Use the configured split when the dataset covers it (>= 180 days of training data,
    >= 28 days each of validation and test); otherwise derive a 60/20/20 chronological
    split from the dataset's own time range, so uploaded datasets with other dates work."""
    t_end, v_end = pd.Timestamp(train_end), pd.Timestamp(val_end)
    if (t_end - first >= pd.Timedelta(days=180) and v_end - t_end >= pd.Timedelta(days=28)
            and last - v_end >= pd.Timedelta(days=28)):
        start = max(pd.Timestamp(train_start), (first + pd.Timedelta(days=7)).floor("D"))
        return {"train_start": str(start), "train_end": str(t_end), "validation_end": str(v_end),
                "test": "after validation_end", "mode": "configured"}
    span = last - first
    if span < pd.Timedelta(days=70):
        raise RuntimeError(f"dataset spans {span.days} days; forecasting needs at least 70 days")
    floor = lambda t: t.floor("D") - pd.Timedelta(hours=1)  # noqa: E731  last hour of the previous day
    return {"train_start": str((first + pd.Timedelta(days=7)).floor("D")),
            "train_end": str(floor(first + span * 0.6)), "validation_end": str(floor(first + span * 0.8)),
            "test": "after validation_end", "mode": "derived 60/20/20 by time (configured dates not covered)"}


def _to_pandas(sdf) -> pd.DataFrame:
    pdf = sdf.toPandas()
    pdf["hour_start"] = pd.to_datetime(pdf["hour_start"])
    return pdf.sort_values("hour_start").reset_index(drop=True)


def run_forecasting(spark: SparkSession, dataset_id: str) -> dict:
    from threadpoolctl import threadpool_limits

    # OpenMP/BLAS threads are capped: unbounded threads oversubscribe the CPU when Spark
    # executors run on the same machine and make HistGradientBoosting extremely slow.
    with threadpool_limits(limits=get_settings().ml_threads):
        return _run_forecasting(spark, dataset_id)


def _run_forecasting(spark: SparkSession, dataset_id: str) -> dict:
    s = get_settings()
    t0 = time.perf_counter()
    rng = (spark.read.parquet(lake_paths().gold(dataset_id, "meter_summary"))
           .agg(F.min("active_from").alias("a"), F.max("active_to").alias("b")).first())
    split = resolve_split(pd.Timestamp(rng["a"]), pd.Timestamp(rng["b"]), s.train_end, s.validation_end,
                          s.forecast_train_start)
    meters = select_meters(spark, dataset_id, s.forecast_meters, train_start=split["train_start"])
    if not meters:
        raise RuntimeError("no meters satisfy the forecasting eligibility rule")
    out_dir = serving_dir(dataset_id) / "forecast"
    out_dir.mkdir(parents=True, exist_ok=True)
    model_dir = s.models_dir / dataset_id
    model_dir.mkdir(parents=True, exist_ok=True)
    paths = lake_paths()

    all_preds, all_future, metrics, registry, shap_out, residual_checks = [], [], [], [], [], []
    for horizon in HORIZONS:
        feats = build_features(spark, dataset_id, meters, horizon)
        # horizon_h is encoded in the directory name (partition column), not stored twice
        feats.drop("horizon_h").write.mode("overwrite").parquet(paths.gold(dataset_id, f"forecast_features/horizon_h={horizon}"))
        feats = spark.read.parquet(paths.gold(dataset_id, f"forecast_features/horizon_h={horizon}"))
        future_all = _to_pandas(build_future_frame(spark, dataset_id, meters, horizon))
        cols = feature_columns(horizon)
        for meter in meters:
            df = _to_pandas(feats.filter(F.col("meter_id") == meter))
            df = df[~df["dst_affected"].astype(bool)]  # DST-hour demand is not a reliable target
            parts = chronological_split(df, split["train_end"], split["validation_end"])
            if min(len(p) for p in parts.values()) < 24 * 14:
                log.warning("skipping meter with too little data", extra={"meter": meter, "horizon": horizon})
                continue
            t_m = time.perf_counter()
            res = _fit_meter(meter, horizon, cols, parts, s.random_seed, model_dir, dataset_id, s.ml_threads)
            log.info("meter model done", extra={"meter": meter, "horizon": horizon,
                                                "selected": res["registry"]["selected_model"],
                                                "seconds": round(time.perf_counter() - t_m, 1)})
            metrics.extend(res["metrics"])
            registry.append(res["registry"])
            residual_checks.append(res["residuals"])
            if res["shap"]:
                shap_out.append(res["shap"])
            all_preds.append(res["predictions"])
            fut = future_all[future_all["meter_id"] == meter]
            if len(fut):
                model = joblib.load(res["registry"]["model_path"])
                p = model.predict(fut[cols])
                lo, hi = res["registry"]["interval_offsets_kw"]
                all_future.append(pd.DataFrame({"meter_id": meter, "horizon_h": horizon,
                                                "hour_start": fut["hour_start"].values, "pred_kw": p,
                                                "lower_kw": p + lo, "upper_kw": p + hi,
                                                "model": res["registry"]["selected_model"]}))

    preds = pd.concat(all_preds, ignore_index=True)
    preds.to_parquet(out_dir / "predictions.parquet", index=False)
    if all_future:
        pd.concat(all_future, ignore_index=True).to_parquet(out_dir / "future.parquet", index=False)
    summary = {"dataset_id": dataset_id, "generated_at": now_iso(), "meters": meters,
               "selection_rule": f"active since {split['train_start'][:10]} to end, <1% zero intervals, hourly CV >= 0.05, evenly spaced energy ranks",
               "horizons_h": list(HORIZONS), "split": split,
               "interval_method": f"empirical {INTERVAL_QUANTILES} quantiles of validation residuals",
               "metrics": metrics, "models": registry, "residual_checks": residual_checks,
               "duration_seconds": round(time.perf_counter() - t0, 1)}
    write_json(dataset_id, "forecast/forecast_metrics.json", summary)
    write_json(dataset_id, "forecast/shap.json", shap_out)
    log.info("forecasting complete", extra={"meters": len(meters), "seconds": summary["duration_seconds"]})
    return {"meters": meters, "models": len(registry), "duration_seconds": summary["duration_seconds"]}


def _fit_meter(meter: str, horizon: int, cols: list[str], parts: dict, seed: int, model_dir: Path,
               dataset_id: str, n_jobs: int = 2) -> dict:
    tr, va, te = parts["train"], parts["validation"], parts["test"]
    trva = pd.concat([tr, va])
    rows, val_mae, val_resid, fitted_final = [], {}, {}, {}
    pred_frame = te[["meter_id", "hour_start", "target_kw"]].copy()
    pred_frame["horizon_h"] = horizon
    for name, model in candidate_models(cols, horizon, seed, n_jobs).items():
        model.fit(tr[cols], tr["target_kw"])
        pv = model.predict(va[cols])
        vm = evaluate(va.assign(_p=pv), "_p")
        val_mae[name] = vm["mae_kw"]
        val_resid[name] = va["target_kw"].to_numpy() - pv
        final = candidate_models(cols, horizon, seed, n_jobs)[name]
        final.fit(trva[cols], trva["target_kw"])
        fitted_final[name] = final
        pt = final.predict(te[cols])
        pred_frame[f"pred_{name}"] = pt
        tm = evaluate(te.assign(_p=pt), "_p")
        rows.append({"meter_id": meter, "horizon_h": horizon, "model": name,
                     "is_baseline": name.startswith("baseline"), "validation": vm, "test": tm})
    selected = min(val_mae, key=val_mae.get)
    lo, hi = np.quantile(val_resid[selected], INTERVAL_QUANTILES)
    pred_frame["pred_selected"] = pred_frame[f"pred_{selected}"]
    pred_frame["lower_kw"] = pred_frame["pred_selected"] + lo
    pred_frame["upper_kw"] = pred_frame["pred_selected"] + hi
    coverage = float(((te["target_kw"].to_numpy() >= pred_frame["lower_kw"]) &
                      (te["target_kw"].to_numpy() <= pred_frame["upper_kw"])).mean() * 100)
    for r in rows:
        r["selected"] = r["model"] == selected
    best_baseline = min((n for n in val_mae if n.startswith("baseline")), key=val_mae.get)

    model_path = model_dir / f"{meter}_h{horizon}_{selected}.joblib"
    joblib.dump(fitted_final[selected], model_path)
    data_hash = hashlib.sha256(pd.util.hash_pandas_object(trva[cols + ["target_kw"]], index=False).values).hexdigest()[:16]
    reg = {"meter_id": meter, "horizon_h": horizon, "selected_model": selected,
           "model_version": f"{selected}-{data_hash}", "model_path": str(model_path),
           "trained_at": now_iso(), "train_rows": int(len(trva)), "features": cols,
           "train_period": [str(trva["hour_start"].min()), str(trva["hour_start"].max())],
           "test_period": [str(te["hour_start"].min()), str(te["hour_start"].max())],
           "validation_mae_by_model": val_mae, "best_baseline": best_baseline,
           # True only when a learned model was selected AND it beat the best baseline on validation
           "beats_best_baseline_on_validation": bool(not selected.startswith("baseline") and val_mae[selected] < val_mae[best_baseline]),
           "interval_offsets_kw": [float(lo), float(hi)], "interval_test_coverage_pct": coverage,
           "interval_nominal_pct": int((INTERVAL_QUANTILES[1] - INTERVAL_QUANTILES[0]) * 100),
           "sklearn_version": sklearn.__version__, "python": platform.python_version(), "random_seed": seed,
           "dataset_id": dataset_id}
    (model_dir / f"{meter}_h{horizon}_metadata.json").write_text(json.dumps(reg, indent=2, default=str))

    resid = te["target_kw"].to_numpy() - pred_frame["pred_selected"].to_numpy()
    s = pd.Series(resid)
    residuals = {"meter_id": meter, "horizon_h": horizon, "model": selected,
                 "mean_residual_kw": float(s.mean()), "std_residual_kw": float(s.std()),
                 "autocorr_lag1": float(s.autocorr(1)), "autocorr_lag24": float(s.autocorr(24)),
                 "residual_by_hour_kw": {int(h): float(v) for h, v in
                                         pd.Series(resid, index=te["hour"].values).groupby(level=0).mean().items()}}
    return {"metrics": rows, "registry": reg, "predictions": pred_frame, "residuals": residuals,
            "shap": _shap(meter, horizon, cols, fitted_final, selected, te, seed)}


FEATURE_GROUPS = {"time_of_day": ["hour"], "weekday_weekend": ["day_of_week", "is_weekend"],
                  "seasonal": ["month"], "holiday": ["is_holiday"],
                  "recent_history": ["lag_", "roll_", "hist_peak"]}


def _group_of(feature: str) -> str:
    for g, keys in FEATURE_GROUPS.items():
        if any(feature == k or feature.startswith(k) for k in keys):
            return g
    return "other"


def _shap(meter, horizon, cols, fitted, selected, te, seed) -> dict | None:
    """SHAP attributions for a tree model: the selected model if it is tree-based,
    otherwise the gradient-boosting candidate (stated in the output). Exact TreeSHAP on a
    deep random forest is expensive, so a 300-hour test sample is explained."""
    import shap

    tree_names = [n for n in ("gradient_boosting", "random_forest") if n in fitted]
    name = selected if selected in tree_names else "gradient_boosting"
    sample = te[cols].sample(n=min(300, len(te)), random_state=seed)
    explainer = shap.TreeExplainer(fitted[name])
    values = explainer.shap_values(sample, check_additivity=False)
    mean_abs = np.abs(values).mean(axis=0)
    per_feature = sorted(({"feature": c, "mean_abs_shap_kw": float(v)} for c, v in zip(cols, mean_abs)),
                         key=lambda d: -d["mean_abs_shap_kw"])
    groups: dict[str, float] = {}
    for d in per_feature:
        groups[_group_of(d["feature"])] = groups.get(_group_of(d["feature"]), 0.0) + d["mean_abs_shap_kw"]
    hour_effect = pd.Series(values[:, cols.index("hour")], index=sample["hour"].values).groupby(level=0).mean()
    return {"meter_id": meter, "horizon_h": horizon, "explained_model": name,
            "explained_model_is_selected": name == selected, "sample_rows": int(len(sample)),
            "per_feature": per_feature, "per_group": groups,
            "hour_of_day_contribution_kw": {int(k): float(v) for k, v in hour_effect.items()},
            "interpretation": "SHAP values describe how the model's predictions depend on each feature "
                              "(predictive association). They are not evidence of causal effects."}
