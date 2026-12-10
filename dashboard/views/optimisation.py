from datetime import date, timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Optimisation Studio",
                        "What-if load shifting and peak capping. Shifting moves energy in time: peak demand falls, total energy does not.")
if not ui.require_ready(health):
    st.stop()
ds = ui.dataset_key()
try:
    meters = api.cached_get("/api/analytics/meters", ds, limit=1000, sort="energy")["items"]
    groups = api.cached_get("/api/analytics/groups", ds)["items"]
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()

with st.sidebar:
    st.markdown("#### Scenario")
    scope = st.radio("Scope", ["meter", "group"], horizontal=True,
                     help="Groups are synthetic meter-number ranges (the dataset has no buildings).")
    ids = [m["meter_id"] for m in meters] if scope == "meter" else [g["group_id"] for g in groups]
    entity = st.selectbox("Meter / group", ids)
    meta = next((m for m in meters if m["meter_id"] == entity), None)
    last = pd.to_datetime(meta["active_to"]).date() if meta else date(2014, 12, 31)
    start = st.date_input("Start", last - timedelta(days=14))
    end = st.date_input("End", last - timedelta(days=1), min_value=start, max_value=start + timedelta(days=92))
    method = st.radio("Method", ["lp", "greedy"], format_func=lambda m: "Linear programme" if m == "lp" else "Greedy heuristic",
                      horizontal=True)
    st.markdown("#### Constraints")
    share = st.slider("Flexible share of load in source hours", 0.05, 0.6, 0.2, 0.05,
                      help="Scenario assumption: fraction of demand in each source hour that can be moved.")
    src = st.multiselect("Shift FROM (source hours)", list(range(24)), default=list(range(17, 22)))
    tgt = st.multiselect("Shift INTO (permitted window)", list(range(24)), default=[0, 1, 2, 3, 4, 5, 13, 14, 15])
    proh = st.multiselect("Prohibited peak hours (no added load)", list(range(24)), default=list(range(17, 22)))
    use_cap = st.checkbox("Set a peak-demand cap")
    cap = st.number_input("Cap (kW)", min_value=0.1, value=100.0) if use_cap else None
    use_max = st.checkbox("Limit added load per hour")
    max_add = st.number_input("Max added kW per hour", min_value=0.1, value=20.0) if use_max else None
    with st.expander("Optional: sourced tariff / emission factor"):
        st.caption("Cost and emissions are only estimated from factors with a source, URL, access date and validity period.")
        use_tariff = st.checkbox("Apply a tariff")
        tariff = None
        if use_tariff:
            t_name = st.text_input("Tariff name")
            t_cur = st.text_input("Currency (ISO)", "EUR", max_chars=3)
            t_src = st.text_input("Source (publisher/document)")
            t_url = st.text_input("Source URL")
            t_acc = st.date_input("Accessed on", date.today())
            t_from = st.date_input("Valid from", date(2014, 1, 1))
            t_to = st.date_input("Valid to", date(2014, 12, 31))
            peak_h = st.multiselect("Peak-price hours", list(range(24)), default=list(range(9, 12)) + list(range(18, 21)))
            p_peak = st.number_input("Peak price per kWh", min_value=0.0, value=0.0, format="%.5f")
            p_off = st.number_input("Off-peak price per kWh", min_value=0.0, value=0.0, format="%.5f")
            tariff = {"name": t_name, "currency": t_cur, "source": t_src, "url": t_url, "accessed": str(t_acc),
                      "valid_from": str(t_from), "valid_to": str(t_to),
                      "energy_prices": {"peak": {"hours": peak_h, "price_per_kwh": p_peak},
                                        "off_peak": {"hours": [h for h in range(24) if h not in peak_h], "price_per_kwh": p_off}}}
        use_ef = st.checkbox("Apply an emission factor")
        ef = None
        if use_ef:
            ef = {"name": st.text_input("Factor name"), "kg_co2e_per_kwh": st.number_input("kg CO2e per kWh", 0.0, 2.0, 0.0, format="%.4f"),
                  "region": st.text_input("Region", "Portugal"), "period": st.text_input("Reporting period", "2014"),
                  "source": st.text_input("Factor source"), "url": st.text_input("Factor URL"),
                  "accessed": str(st.date_input("Factor accessed", date.today()))}
    run = st.button("Run simulation", type="primary", width="stretch")

if run:
    body = {"scope": scope, "entity_id": entity, "start_date": str(start), "end_date": str(end), "method": method,
            "flexible_share": share, "source_hours": src, "target_hours": tgt, "prohibited_hours": proh,
            "peak_cap_kw": cap, "max_added_kw": max_add, "tariff": tariff, "emission_factor": ef}
    try:
        with st.spinner("Optimising..."):
            st.session_state["sim"] = api.post("/api/optimisation/simulate", json=body)
            st.session_state["sim_body"] = body
    except api.ApiFailure as e:
        st.error(e.message)
        st.session_state.pop("sim", None)

r = st.session_state.get("sim")
if not r:
    st.info("Set the scenario in the sidebar and press **Run simulation**.")
    st.stop()

s = r["summary"]
c = st.columns(5)
c[0].metric("Baseline peak", ui.fmt_kw(s["baseline_peak_kw"]))
c[1].metric("Optimised peak", ui.fmt_kw(s["optimised_peak_kw"]), delta=f"-{s['peak_reduction_pct']:.1f}%", delta_color="inverse")
c[2].metric("Energy shifted", ui.fmt_kwh(s["energy_shifted_kwh"]), help=f"{s['energy_shifted_pct']:.2f}% of total energy")
c[3].metric("Total energy change", ui.fmt_kwh(s["optimised_energy_kwh"] - s["baseline_energy_kwh"]),
            help="Zero for pure load shifting")
c[4].metric("Load factor", f"{s['baseline_load_factor']:.2f} → {s['optimised_load_factor']:.2f}")
st.caption(f"{s['note']} Each day is optimised separately: daily peaks fell by "
           f"{ui.fmt_kw(s['mean_daily_peak_reduction_kw'])} on average. The window peak only falls if its hour "
           "is a source hour with movable load.")

ser = ui.df(r["series"])
fig = go.Figure()
fig.add_trace(go.Scatter(x=ser["hour_start"], y=ser["baseline_kw"], name="Baseline", line=dict(color=ui.COLORS["consumption"], width=1.4)))
fig.add_trace(go.Scatter(x=ser["hour_start"], y=ser["optimised_kw"], name="Optimised", line=dict(color=ui.COLORS["optimised"], width=1.6)))
if s.get("days_cap_unmet") is not None and r["params"].get("peak_cap_kw"):
    fig.add_hline(y=r["params"]["peak_cap_kw"], line_dash="dash", line_color=ui.COLORS["alert_high"], annotation_text="cap")
ui.chart(ui.layout(fig, 380, "kW (hourly mean)"))
fig = go.Figure()
fig.add_trace(go.Bar(x=ser["hour_start"], y=-ser["shifted_out_kw"], name="Shifted out", marker_color=ui.COLORS["alert_medium"]))
fig.add_trace(go.Bar(x=ser["hour_start"], y=ser["shifted_in_kw"], name="Shifted in", marker_color=ui.COLORS["optimised"]))
ui.chart(ui.layout(fig, 220, "kW moved").update_layout(barmode="relative"))

c1, c2 = st.columns(2)
with c1:
    st.markdown("#### Constraint validation")
    chk = pd.DataFrame(r["constraint_checks"])
    chk["result"] = chk["passed"].map({True: "✓ passed", False: "✗ not met"})
    chk["type"] = chk["kind"].map({"hard": "hard constraint", "target": "target (may be unmet)"})
    st.dataframe(chk[["constraint", "type", "result", "detail"]], hide_index=True, width="stretch")
    if s["days_cap_unmet"]:
        st.warning(f"Cap not achievable on {len(s['days_cap_unmet'])} day(s) with these constraints: "
                   + ", ".join(s["days_cap_unmet"][:10]))
    if r["skipped_incomplete_days"]:
        st.caption("Skipped incomplete days: " + ", ".join(r["skipped_incomplete_days"]))
with c2:
    st.markdown("#### Estimated impact")
    imp = r["impact"]
    st.caption(imp["kind"])
    cost, em = imp["cost"], imp["emissions"]
    if cost["available"]:
        st.metric(f"Energy cost change ({cost['currency']})", f"{cost['energy_cost_change']:,.2f}")
        st.caption(f"Tariff: {cost['tariff']} ({cost['source']}, {cost['url']}, accessed {cost['accessed']}, valid {cost['valid']})"
                   + (f" ⚠ {cost['warning']}" if cost.get("warning") else ""))
    else:
        st.markdown(f"Cost: not estimated ({cost['reason']}).")
    if em["available"]:
        st.metric("Emissions change (kg CO2e)", f"{em['emissions_change_kg']:,.1f}")
        st.caption(em["note"])
    else:
        st.markdown(f"Emissions: not estimated ({em['reason']}).")
    st.markdown("**Assumptions**")
    for a in r["assumptions"]:
        st.markdown(f"- {a}")

with st.expander("Per-day results"):
    st.dataframe(pd.DataFrame(r["days"]), hide_index=True, width="stretch")
st.download_button("Download scenario (CSV)", pd.DataFrame(r["series"]).to_csv(index=False), file_name=f"scenario_{r['entity_id']}.csv")
