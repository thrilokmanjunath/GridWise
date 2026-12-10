import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Overview", "Key indicators for the active dataset. Historical data: 'latest' means the last hour in the dataset.")
if ui.require_ready(health):
    try:
        meters = api.cached_get("/api/analytics/meters", ui.dataset_key(), limit=1000, sort="meter_id")
        scope_opts = ["Portfolio (all meters)"] + [m["meter_id"] for m in meters["items"]]
        scope = st.selectbox("Scope", scope_opts, index=0)
        meter = None if scope.startswith("Portfolio") else scope
        with st.spinner("Loading overview..."):
            ov = api.cached_get("/api/analytics/overview", ui.dataset_key(), meter_id=meter)
    except api.ApiFailure as e:
        api.show_error(e)
        st.stop()

    k = ov["kpis"]
    c = st.columns(4)
    c[0].metric("Total energy", ui.fmt_kwh(k["total_energy_kwh"]), help="Sum of interval energy (kWh) over the active period")
    c[1].metric("Latest demand", ui.fmt_kw(ov["latest_demand"]["avg_kw"]),
                help=f"Hourly mean kW at {ov['latest_demand']['hour_start']} - {ov['latest_demand']['note']}")
    c[2].metric("Peak demand", ui.fmt_kw(k["peak_kw"]), help=f"{k['peak_definition']} at {k['peak_time']}")
    c[3].metric("Baseload", ui.fmt_kw(k["baseload_kw"]), help=k["baseload_definition"])
    c = st.columns(4)
    c[0].metric("Load factor", f"{k['load_factor']:.2f}" if k["load_factor"] is not None else "-",
                help="Average demand / peak demand (0-1); higher = flatter load")
    c[1].metric("Anomalies (open)", f"{ov['anomalies']['open']:,}",
                help=f"{ov['anomalies']['total']:,} alerts in total, {ov['anomalies']['high_severity']:,} high severity. Alerts are candidates for investigation, not confirmed faults.")
    fc = ov["forecast_peak"]
    if fc.get("available"):
        c[2].metric("Forecast peak (next 24 h)", ui.fmt_kw(fc["peak_kw"]),
                    help=f"{fc['model']} at {fc['at']}; 80% interval {fc['interval_kw'][0]:.1f}-{fc['interval_kw'][1]:.1f} kW")
    else:
        c[2].metric("Forecast peak (next 24 h)", "n/a", help=fc.get("reason"))
    c[3].metric("Period", f"{str(k['period_start'])[:7]} → {str(k['period_end'])[:7]}",
                help=f"{str(k['period_start'])[:16]} → {str(k['period_end'])[:16]} (hour starts)")
    if k.get("caveat"):
        st.caption(f"Note: {k['caveat']}")
    if not fc.get("available") and fc.get("forecast_meters"):
        st.caption("Forecasts exist for meters: " + ", ".join(fc["forecast_meters"]))

    st.markdown("#### Monthly energy consumption")
    t = ui.df(ov["monthly_trend"])
    fig = go.Figure(go.Bar(x=t["month"], y=t["energy_kwh"], marker_color=ui.COLORS["consumption"], name="Energy (kWh)"))
    ui.chart(ui.layout(fig, 340, "kWh per month"))
    st.caption(f"Dataset `{ov['dataset_id']}` · scope: {k['scope']}")
