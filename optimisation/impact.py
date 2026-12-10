"""Cost and emissions impact of a scenario - computed ONLY from factors with recorded
provenance. Without a valid factor the calculator returns kWh/kW changes only.

A factor file (``reference/impact_factors.json``) or a request may supply:

tariff:   {"name", "currency", "valid_from", "valid_to", "source", "url", "accessed",
           "energy_prices": {"<label>": {"hours": [..], "price_per_kwh": x}, ...},
           "demand_charge_per_kw_month": optional, "assumptions": [...]}
emission: {"name", "kg_co2e_per_kwh", "region", "period", "source", "url", "accessed",
           "assumptions": [...]}

All results are ESTIMATED savings for a simulated scenario, never measured savings.
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from config.settings import get_settings

TARIFF_REQUIRED = ("name", "currency", "valid_from", "valid_to", "source", "url", "accessed", "energy_prices")
EMISSION_REQUIRED = ("name", "kg_co2e_per_kwh", "region", "period", "source", "url", "accessed")


def load_factor_file(path: Path | None = None) -> dict:
    p = path or (get_settings().reference_dir / "impact_factors.json")
    if not p.exists():
        return {"tariffs": [], "emission_factors": []}
    return json.loads(p.read_text())


def validate_tariff(t: dict) -> list[str]:
    errors = [f"missing '{k}'" for k in TARIFF_REQUIRED if not t.get(k)]
    if not errors:
        hours = [h for band in t["energy_prices"].values() for h in band.get("hours", [])]
        if sorted(hours) != list(range(24)):
            errors.append("energy_prices bands must cover each hour 0-23 exactly once")
        if any(band.get("price_per_kwh") is None or band["price_per_kwh"] < 0 for band in t["energy_prices"].values()):
            errors.append("each band needs a non-negative price_per_kwh")
    return errors


def validate_emission(e: dict) -> list[str]:
    errors = [f"missing '{k}'" for k in EMISSION_REQUIRED if e.get(k) in (None, "")]
    if not errors and not (0 <= float(e["kg_co2e_per_kwh"]) <= 2):
        errors.append("kg_co2e_per_kwh outside plausible range 0-2")
    return errors


def _energy_cost(series: pd.Series, hours: pd.Series, tariff: dict) -> float:
    price = {h: band["price_per_kwh"] for band in tariff["energy_prices"].values() for h in band["hours"]}
    return float((series * hours.map(price)).sum())


def estimate_impact(series: pd.DataFrame, tariff: dict | None, emission: dict | None) -> dict:
    """``series`` has hour_start, hour, baseline_kw, optimised_kw (hourly => kW == kWh)."""
    out: dict = {"kind": "ESTIMATE for a simulated scenario (not measured savings)",
                 "energy_change_kwh": float(series["optimised_kw"].sum() - series["baseline_kw"].sum()),
                 "peak_change_kw": float(series["optimised_kw"].max() - series["baseline_kw"].max())}
    if tariff is None:
        out["cost"] = {"available": False, "reason": "no sourced tariff supplied"}
    else:
        errs = validate_tariff(tariff)
        if errs:
            out["cost"] = {"available": False, "reason": "; ".join(errs)}
        else:
            b = _energy_cost(series["baseline_kw"], series["hour"], tariff)
            o = _energy_cost(series["optimised_kw"], series["hour"], tariff)
            cost = {"available": True, "currency": tariff["currency"], "baseline_energy_cost": b,
                    "scenario_energy_cost": o, "energy_cost_change": o - b, "tariff": tariff["name"],
                    "source": tariff["source"], "url": tariff["url"], "accessed": tariff["accessed"],
                    "valid": f"{tariff['valid_from']} to {tariff['valid_to']}",
                    "assumptions": tariff.get("assumptions", [])}
            dc = tariff.get("demand_charge_per_kw_month")
            if dc is not None:
                m = series.assign(month=pd.to_datetime(series["hour_start"]).dt.to_period("M"))
                peaks = m.groupby("month")[["baseline_kw", "optimised_kw"]].max()
                cost["demand_charge_change"] = float((peaks["optimised_kw"] - peaks["baseline_kw"]).sum() * dc)
            period = pd.to_datetime(series["hour_start"])
            if period.min() < pd.Timestamp(tariff["valid_from"]) or period.max() > pd.Timestamp(tariff["valid_to"]) + pd.Timedelta(days=1):
                cost["warning"] = "simulation period lies outside the tariff validity period"
            out["cost"] = cost
    if emission is None:
        out["emissions"] = {"available": False, "reason": "no sourced emission factor supplied"}
    else:
        errs = validate_emission(emission)
        if errs:
            out["emissions"] = {"available": False, "reason": "; ".join(errs)}
        else:
            f = float(emission["kg_co2e_per_kwh"])
            out["emissions"] = {
                "available": True, "factor_kg_co2e_per_kwh": f, "region": emission["region"],
                "period": emission["period"], "source": emission["source"], "url": emission["url"],
                "accessed": emission["accessed"],
                "emissions_change_kg": out["energy_change_kwh"] * f,
                "note": "An annual-average factor cannot credit load shifting: shifted kWh have the same "
                        "factor at any hour, so the estimated change equals energy change x factor "
                        "(zero for pure shifting). Hourly marginal factors would be required."}
    return out
