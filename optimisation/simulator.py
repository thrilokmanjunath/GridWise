"""Load-shifting / peak-shaving what-if simulator.

Scenario semantics (declared assumptions - the dataset has no equipment-level data):

* A fraction ``flexible_share`` of the demand in each *source* hour is assumed to be
  deferrable/advanceable load (e.g. HVAC pre-cooling, water heating, charging).
* Shifted energy must be placed in *target* hours of the SAME day (daily energy is
  conserved: this is pure load shifting, not energy reduction).
* No load may be added in a prohibited (peak) hour; added load per hour may be capped
  (``max_added_kw``) to represent equipment power limits.
* Hourly resolution; kW in an hour == kWh in that hour.

Two methods:
* ``greedy``  - transparent heuristic: shave the highest source hours down toward the cap,
  fill the lowest-load target hours ("valley filling").
* ``lp``      - linear programme solved with HiGHS (scipy.optimize.linprog):
  with a cap: minimise shifted energy subject to every hour <= cap; if infeasible,
  minimise the daily peak instead and report the cap as unmet.
  Without a cap: minimise the daily peak (tie-break: least shifted energy).
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field

import numpy as np
import pandas as pd
from scipy.optimize import linprog

EPS = 1e-6


@dataclass
class ScenarioParams:
    flexible_share: float = 0.2
    source_hours: list[int] = field(default_factory=lambda: list(range(17, 22)))
    target_hours: list[int] = field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 13, 14, 15])
    prohibited_hours: list[int] = field(default_factory=lambda: list(range(17, 22)))
    peak_cap_kw: float | None = None
    max_added_kw: float | None = None
    method: str = "lp"

    def validate(self) -> None:
        for name in ("source_hours", "target_hours", "prohibited_hours"):
            hs = getattr(self, name)
            if any((not isinstance(h, int)) or h < 0 or h > 23 for h in hs):
                raise ValueError(f"{name} must contain integer hours 0-23")
        if not 0 < self.flexible_share <= 1:
            raise ValueError("flexible_share must be in (0, 1]")
        if not self.source_hours:
            raise ValueError("at least one source hour is required")
        if not self.target_hours:
            raise ValueError("at least one target hour is required")
        if set(self.target_hours) & set(self.source_hours):
            raise ValueError("target hours must not overlap source hours")
        if set(self.target_hours) & set(self.prohibited_hours):
            raise ValueError("target hours must not include prohibited (peak) hours")
        if self.peak_cap_kw is not None and self.peak_cap_kw <= 0:
            raise ValueError("peak_cap_kw must be positive")
        if self.max_added_kw is not None and self.max_added_kw <= 0:
            raise ValueError("max_added_kw must be positive")
        if self.method not in ("lp", "greedy"):
            raise ValueError("method must be 'lp' or 'greedy'")


def _day_lp(load: np.ndarray, hours: np.ndarray, p: ScenarioParams) -> tuple[np.ndarray, np.ndarray, str, bool]:
    """Returns (reduce, add, status, cap_met) for one day."""
    n = len(load)
    src = np.isin(hours, p.source_hours)
    tgt = np.isin(hours, p.target_hours) & ~np.isin(hours, p.prohibited_hours)
    r_ub = np.where(src, p.flexible_share * load, 0.0)
    a_ub = np.where(tgt, p.max_added_kw if p.max_added_kw is not None else np.inf, 0.0)
    # variable vector x = [r_0..r_{n-1}, a_0..a_{n-1}, P]
    bounds = [(0, ub) for ub in r_ub] + [(0, None if np.isinf(ub) else ub) for ub in a_ub] + [(0, None)]
    a_eq = np.concatenate([np.ones(n), -np.ones(n), [0.0]])[None, :]
    b_eq = [0.0]
    # load_t - r_t + a_t <= P   ->  -r_t + a_t - P <= -load_t
    A = np.zeros((n, 2 * n + 1))
    A[np.arange(n), np.arange(n)] = -1
    A[np.arange(n), n + np.arange(n)] = 1
    A[:, -1] = -1
    b = -load
    if p.peak_cap_kw is not None:
        bounds_cap = bounds[:-1] + [(p.peak_cap_kw, p.peak_cap_kw)]  # P fixed to the cap
        c = np.concatenate([np.ones(n), np.zeros(n), [0.0]])          # minimise shifted energy
        res = linprog(c, A_ub=A, b_ub=b, A_eq=a_eq, b_eq=b_eq, bounds=bounds_cap, method="highs")
        if res.status == 0:
            return res.x[:n], res.x[n:2 * n], "optimal (cap met)", True
    c = np.concatenate([1e-4 * np.ones(n), np.zeros(n), [1.0]])     # minimise peak, then shifting
    res = linprog(c, A_ub=A, b_ub=b, A_eq=a_eq, b_eq=b_eq, bounds=bounds, method="highs")
    if res.status != 0:
        raise RuntimeError(f"LP failed: {res.message}")
    met = p.peak_cap_kw is None or (load - res.x[:n] + res.x[n:2 * n]).max() <= p.peak_cap_kw + 1e-6
    status = "optimal (peak minimised)" if p.peak_cap_kw is None else "cap infeasible - peak minimised instead"
    return res.x[:n], res.x[n:2 * n], status, met


def _day_greedy(load: np.ndarray, hours: np.ndarray, p: ScenarioParams) -> tuple[np.ndarray, np.ndarray, str, bool]:
    n = len(load)
    src = np.isin(hours, p.source_hours)
    tgt = np.isin(hours, p.target_hours) & ~np.isin(hours, p.prohibited_hours)
    r, a = np.zeros(n), np.zeros(n)
    # without a cap, aim for the day's mean demand (a natural flat-profile target)
    cap = p.peak_cap_kw if p.peak_cap_kw is not None else float(load.mean())
    for i in np.argsort(-load):  # highest hours first
        if not src[i] or load[i] <= cap:
            continue
        want = min(load[i] - cap, p.flexible_share * load[i])
        placed = 0.0
        while want - placed > EPS:
            room = [(load[j] + a[j], j) for j in np.where(tgt)[0]
                    if (load[j] + a[j]) < cap - EPS and
                    (p.max_added_kw is None or a[j] < p.max_added_kw - EPS)]
            if not room:
                break
            _, j = min(room)  # fill the current valley
            space = cap - (load[j] + a[j])
            if p.max_added_kw is not None:
                space = min(space, p.max_added_kw - a[j])
            step = min(space, want - placed)
            a[j] += step
            placed += step
        r[i] = placed
    new = load - r + a
    met = p.peak_cap_kw is None or new.max() <= p.peak_cap_kw + 1e-6
    return r, a, "greedy", met


def simulate(load: pd.Series, params: ScenarioParams) -> dict:
    """``load``: hourly mean kW indexed by hour-start timestamps (complete days)."""
    params.validate()
    if load.isna().any():
        raise ValueError("load contains missing hours")
    df = pd.DataFrame({"baseline_kw": load.astype(float)})
    df["date"] = df.index.date
    df["hour"] = df.index.hour
    solver = _day_lp if params.method == "lp" else _day_greedy
    parts, days = [], []
    for d, g in df.groupby("date", sort=True):
        r, a, status, met = solver(g["baseline_kw"].to_numpy(), g["hour"].to_numpy(), params)
        g = g.assign(shifted_out_kw=r, shifted_in_kw=a)
        g["optimised_kw"] = g["baseline_kw"] - r + a
        parts.append(g)
        days.append({"date": str(d), "status": status, "cap_met": bool(met),
                     "baseline_peak_kw": float(g["baseline_kw"].max()),
                     "optimised_peak_kw": float(g["optimised_kw"].max()),
                     "shifted_kwh": float(r.sum())})
    out = pd.concat(parts)
    checks = verify_constraints(out, params)
    b, o = out["baseline_kw"], out["optimised_kw"]
    summary = {
        "method": params.method,
        "hours": int(len(out)), "days": len(days),
        "baseline_peak_kw": float(b.max()), "optimised_peak_kw": float(o.max()),
        "peak_reduction_kw": float(b.max() - o.max()),
        "peak_reduction_pct": float((b.max() - o.max()) / b.max() * 100) if b.max() > 0 else 0.0,
        "mean_daily_peak_reduction_kw": float(np.mean([x["baseline_peak_kw"] - x["optimised_peak_kw"] for x in days])),
        "baseline_energy_kwh": float(b.sum()), "optimised_energy_kwh": float(o.sum()),
        "energy_shifted_kwh": float(out["shifted_out_kw"].sum()),
        "energy_shifted_pct": float(out["shifted_out_kw"].sum() / b.sum() * 100) if b.sum() > 0 else 0.0,
        "baseline_load_factor": float(b.mean() / b.max()) if b.max() > 0 else None,
        "optimised_load_factor": float(o.mean() / o.max()) if o.max() > 0 else None,
        "days_cap_unmet": [x["date"] for x in days if not x["cap_met"]],
        "note": "Load shifting moves energy in time; total energy is unchanged. Peak reduction is not energy saving.",
    }
    return {"params": asdict(params), "summary": summary, "constraint_checks": checks, "days": days,
            "series": out.reset_index(names="hour_start")}


def verify_constraints(out: pd.DataFrame, p: ScenarioParams, tol: float = 1e-6) -> list[dict]:
    """Independent post-hoc checks of every constraint (also used by tests)."""
    checks = []
    daily = out.groupby("date")[["baseline_kw", "optimised_kw"]].sum()
    err = float((daily["baseline_kw"] - daily["optimised_kw"]).abs().max())
    checks.append({"constraint": "daily energy conserved", "passed": bool(err <= 1e-4 * max(1.0, float(daily["baseline_kw"].max()))),
                   "detail": f"max daily |difference| = {err:.6f} kWh"})
    over = out["shifted_out_kw"] - p.flexible_share * out["baseline_kw"]
    checks.append({"constraint": f"shift-out <= {p.flexible_share:.0%} of hourly load", "passed": bool((over <= tol).all()),
                   "detail": f"max excess = {max(0.0, float(over.max())):.6f} kW"})
    not_src = ~out["hour"].isin(p.source_hours)
    checks.append({"constraint": "load only removed from source hours",
                   "passed": bool((out.loc[not_src, "shifted_out_kw"] <= tol).all()), "detail": ""})
    bad_add = ~out["hour"].isin(p.target_hours) | out["hour"].isin(p.prohibited_hours)
    checks.append({"constraint": "no load added in prohibited or non-target hours",
                   "passed": bool((out.loc[bad_add, "shifted_in_kw"] <= tol).all()), "detail": ""})
    if p.max_added_kw is not None:
        checks.append({"constraint": f"added load <= {p.max_added_kw} kW per hour",
                       "passed": bool((out["shifted_in_kw"] <= p.max_added_kw + tol).all()), "detail": ""})
    checks.append({"constraint": "no negative demand", "passed": bool((out["optimised_kw"] >= -tol).all()), "detail": ""})
    if p.peak_cap_kw is not None:
        n_over = int((out["optimised_kw"] > p.peak_cap_kw + tol).sum())
        checks.append({"constraint": f"demand <= cap {p.peak_cap_kw} kW", "passed": n_over == 0, "kind": "target",
                       "detail": f"{n_over} hour(s) above cap (reported as unmet, not hidden)"})
    for c in checks:
        c.setdefault("kind", "hard")  # hard = enforced by the solver; must always pass
    return checks
