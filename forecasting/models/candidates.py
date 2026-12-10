"""Forecast models: baselines and a small, justified set of learned candidates."""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

CATEGORICAL = ["hour", "day_of_week", "month"]


class HistoricalAverage:
    """Mean demand per (day_of_week, hour) over the training period."""
    name = "baseline_historical_average"

    def fit(self, X: pd.DataFrame, y: pd.Series) -> "HistoricalAverage":
        self.table_ = pd.DataFrame({"dow": X["day_of_week"], "hour": X["hour"], "y": y}) \
            .groupby(["dow", "hour"])["y"].mean()
        self.global_ = float(y.mean())
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        idx = pd.MultiIndex.from_arrays([X["day_of_week"], X["hour"]])
        return self.table_.reindex(idx).fillna(self.global_).to_numpy()


class LagBaseline:
    """Seasonal naive: the value observed `lag` hours earlier (lag >= horizon)."""

    def __init__(self, lag_col: str, name: str):
        self.lag_col, self.name = lag_col, name

    def fit(self, X, y):
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        return X[self.lag_col].to_numpy(float)


def linear_model(numeric: list[str], seed: int) -> Pipeline:
    pre = ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
                             ("num", StandardScaler(), numeric)])
    return Pipeline([("pre", pre), ("ridge", Ridge(alpha=1.0, random_state=seed))])


def random_forest(seed: int, n_jobs: int = 2) -> RandomForestRegressor:
    # bounded depth/leaf size keeps memory and training time modest on student hardware
    return RandomForestRegressor(n_estimators=100, max_depth=14, min_samples_leaf=5, max_features=0.6,
                                 n_jobs=n_jobs, random_state=seed)


def gradient_boosting(seed: int) -> HistGradientBoostingRegressor:
    return HistGradientBoostingRegressor(max_iter=250, learning_rate=0.08, max_leaf_nodes=31,
                                         l2_regularization=1.0, early_stopping=False, random_state=seed)


def candidate_models(features: list[str], horizon: int, seed: int, n_jobs: int = 2) -> dict:
    numeric = [f for f in features if f not in CATEGORICAL]
    weekly_lag = [f for f in features if f.startswith("lag_")][-1]
    models = {
        "baseline_historical_average": HistoricalAverage(),
        "baseline_seasonal_naive_week": LagBaseline(weekly_lag, "baseline_seasonal_naive_week"),
        "linear_ridge": linear_model(numeric, seed),
        "random_forest": random_forest(seed, n_jobs),
        "gradient_boosting": gradient_boosting(seed),
    }
    if horizon == 24:
        models["baseline_previous_day"] = LagBaseline("lag_24", "baseline_previous_day")
    return models


LEARNED = ("linear_ridge", "random_forest", "gradient_boosting")
