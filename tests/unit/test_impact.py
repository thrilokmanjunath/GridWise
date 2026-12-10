import pandas as pd
import pytest

from optimisation.impact import estimate_impact, validate_tariff

SERIES = pd.DataFrame({"hour_start": pd.date_range("2014-01-01", periods=24, freq="h"), "hour": range(24),
                       "baseline_kw": [10.0] * 24, "optimised_kw": [10.0] * 24})
SERIES.loc[18, "optimised_kw"] = 6.0
SERIES.loc[2, "optimised_kw"] = 14.0
TARIFF = {"name": "test", "currency": "EUR", "valid_from": "2014-01-01", "valid_to": "2014-12-31", "source": "unit test",
          "url": "https://example.org", "accessed": "2026-12-09",
          "energy_prices": {"peak": {"hours": list(range(17, 22)), "price_per_kwh": 0.2},
                            "off": {"hours": [h for h in range(24) if h not in range(17, 22)], "price_per_kwh": 0.1}}}


def test_without_factors_only_kwh_reported():
    r = estimate_impact(SERIES, None, None)
    assert r["cost"]["available"] is False and r["emissions"]["available"] is False
    assert r["energy_change_kwh"] == 0


def test_tariff_requires_provenance():
    bad = {k: v for k, v in TARIFF.items() if k != "url"}
    assert "missing 'url'" in validate_tariff(bad)
    assert estimate_impact(SERIES, bad, None)["cost"]["available"] is False


def test_tariff_bands_must_cover_day():
    bad = dict(TARIFF, energy_prices={"x": {"hours": [1, 2], "price_per_kwh": 0.1}})
    assert validate_tariff(bad)


def test_cost_arithmetic():
    r = estimate_impact(SERIES, TARIFF, None)
    # moved 4 kWh from 0.2 to 0.1 EUR/kWh -> -0.4 EUR
    assert r["cost"]["energy_cost_change"] == pytest.approx(-0.4)


def test_annual_factor_gives_zero_for_pure_shift():
    ef = {"name": "t", "kg_co2e_per_kwh": 0.3, "region": "PT", "period": "2014", "source": "unit test",
          "url": "https://example.org", "accessed": "2026-12-09"}
    r = estimate_impact(SERIES, None, ef)
    assert r["emissions"]["emissions_change_kg"] == pytest.approx(0.0)
