import pandas as pd
import pytest

from forecasting.train import chronological_split


def test_chronological_split_no_overlap_no_shuffle():
    df = pd.DataFrame({"hour_start": pd.date_range("2013-12-30", "2014-07-02", freq="h")})
    parts = chronological_split(df, "2013-12-31 23:00:00", "2014-06-30 23:00:00")
    assert parts["train"]["hour_start"].max() < parts["validation"]["hour_start"].min()
    assert parts["validation"]["hour_start"].max() < parts["test"]["hour_start"].min()
    assert sum(len(p) for p in parts.values()) == len(df)
    assert parts["test"]["hour_start"].is_monotonic_increasing


def test_resolve_split_uses_configured_dates_when_covered():
    from forecasting.train import resolve_split
    sp = resolve_split(pd.Timestamp("2011-01-01"), pd.Timestamp("2015-01-01"),
                       "2013-12-31 23:00:00", "2014-06-30 23:00:00", "2012-01-01")
    assert sp["mode"] == "configured" and sp["train_start"].startswith("2012-01-01")


def test_resolve_split_derives_for_other_date_ranges():
    """Regression: an uploaded dataset from other years used to find no eligible meters."""
    from forecasting.train import resolve_split
    first, last = pd.Timestamp("2020-03-01"), pd.Timestamp("2021-03-01")
    sp = resolve_split(first, last, "2013-12-31 23:00:00", "2014-06-30 23:00:00", "2012-01-01")
    assert sp["mode"].startswith("derived")
    t, v = pd.Timestamp(sp["train_end"]), pd.Timestamp(sp["validation_end"])
    assert first < pd.Timestamp(sp["train_start"]) < t < v < last


def test_resolve_split_rejects_too_short_data():
    from forecasting.train import resolve_split
    with pytest.raises(RuntimeError):
        resolve_split(pd.Timestamp("2020-01-01"), pd.Timestamp("2020-02-01"), "2013-12-31", "2014-06-30", "2012-01-01")
