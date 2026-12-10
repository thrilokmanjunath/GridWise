import numpy as np
import pandas as pd
import pytest

from optimisation.simulator import ScenarioParams, simulate


def _load(days=3):
    idx = pd.date_range("2014-03-03", periods=24 * days, freq="h")
    return pd.Series(50 + 40 * np.exp(-((idx.hour - 19) ** 2) / 6), index=idx)


@pytest.mark.parametrize("method", ["lp", "greedy"])
def test_energy_conserved_and_constraints_pass(method):
    r = simulate(_load(), ScenarioParams(method=method, flexible_share=0.3))
    s = r["summary"]
    assert s["optimised_energy_kwh"] == pytest.approx(s["baseline_energy_kwh"], rel=1e-9)
    assert s["optimised_peak_kw"] <= s["baseline_peak_kw"] + 1e-9
    assert all(c["passed"] for c in r["constraint_checks"])


def test_no_load_added_in_prohibited_or_non_target_hours():
    r = simulate(_load(), ScenarioParams(flexible_share=0.4))
    ser = r["series"]
    bad = ~ser["hour"].isin([0, 1, 2, 3, 4, 5, 13, 14, 15])
    assert (ser.loc[bad, "shifted_in_kw"] <= 1e-9).all()
    assert (ser.loc[~ser["hour"].isin(range(17, 22)), "shifted_out_kw"] <= 1e-9).all()


def test_feasible_cap_is_met_with_minimum_shift():
    r = simulate(_load(), ScenarioParams(peak_cap_kw=80.0, flexible_share=0.3))
    assert r["summary"]["optimised_peak_kw"] <= 80.0 + 1e-6
    assert r["summary"]["days_cap_unmet"] == []
    # minimal shifting: removed exactly the excess above the cap in each source hour
    ser = r["series"]
    excess = (ser["baseline_kw"] - 80).clip(lower=0).sum()
    assert r["summary"]["energy_shifted_kwh"] == pytest.approx(excess, rel=1e-6)


def test_infeasible_cap_reported_not_hidden():
    r = simulate(_load(), ScenarioParams(peak_cap_kw=30.0, flexible_share=0.2))
    assert len(r["summary"]["days_cap_unmet"]) == 3
    cap_check = [c for c in r["constraint_checks"] if "cap" in c["constraint"]][0]
    assert cap_check["passed"] is False


def test_max_added_kw_enforced():
    r = simulate(_load(), ScenarioParams(flexible_share=0.5, max_added_kw=5.0))
    assert r["series"]["shifted_in_kw"].max() <= 5.0 + 1e-6


def test_lp_peak_not_worse_than_greedy():
    lp = simulate(_load(), ScenarioParams(method="lp", flexible_share=0.3))["summary"]["optimised_peak_kw"]
    gr = simulate(_load(), ScenarioParams(method="greedy", flexible_share=0.3))["summary"]["optimised_peak_kw"]
    assert lp <= gr + 1e-6


@pytest.mark.parametrize("kw", [dict(target_hours=[18]), dict(flexible_share=0), dict(source_hours=[]),
                                dict(target_hours=[25]), dict(method="magic"), dict(peak_cap_kw=-1)])
def test_invalid_parameters_rejected(kw):
    with pytest.raises(ValueError):
        simulate(_load(1), ScenarioParams(**kw))


def test_result_is_json_serialisable():
    """Regression: numpy.bool in constraint checks broke the API response encoder."""
    import json

    r = simulate(_load(1), ScenarioParams(peak_cap_kw=60.0))
    json.dumps({k: v for k, v in r.items() if k != "series"})


def test_checks_are_tagged_hard_or_target():
    """Regression: an unmet peak cap is a *target* miss, never a hard-constraint failure."""
    idx = pd.date_range("2014-01-06", periods=48, freq="h")
    load = pd.Series(np.where(idx.hour.isin(range(17, 22)), 100.0, 20.0), index=idx)
    r = simulate(load, ScenarioParams(flexible_share=0.1, peak_cap_kw=10.0))
    kinds = {c["kind"] for c in r["constraint_checks"]}
    assert kinds == {"hard", "target"}
    assert all(c["passed"] for c in r["constraint_checks"] if c["kind"] == "hard")
    assert not [c for c in r["constraint_checks"] if c["kind"] == "target"][0]["passed"]
