from datetime import date, timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Energy Analytics", "Load curves, consumption, peaks, baseload and weekday/weekend patterns. kW = demand, kWh = energy.")
if not ui.require_ready(health):
    st.stop()
ds = ui.dataset_key()
try:
    meters = api.cached_get("/api/analytics/meters", ds, limit=1000, sort="energy")
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()
summ = pd.DataFrame(meters["items"])

c1, c2, c3 = st.columns([1, 1, 1])
meter = c1.selectbox("Meter", summ["meter_id"].tolist(), help="Sorted by total energy (largest first)")
row = summ[summ["meter_id"] == meter].iloc[0]
end_default = pd.to_datetime(row["active_to"]).date()
start = c2.date_input("From", end_default - timedelta(days=13), min_value=pd.to_datetime(row["active_from"]).date(),
                      max_value=end_default)
end = c3.date_input("To", end_default, min_value=start, max_value=end_default)

t_curve, t_daily, t_cmp, t_peak, t_base, t_prof = st.tabs(
    ["Hourly load curve", "Daily consumption", "Meter comparison", "Peak demand", "Baseload", "Weekday vs weekend"])

with t_curve:
    try:
        lc = api.cached_get("/api/analytics/load-curves", ds, scope="meter", entity_id=meter, start=str(start),
                            end=str(end), resolution="hourly" if (end - start).days <= 92 else "daily")
        p = ui.df(lc["points"])
        y = "avg_kw" if lc["resolution"] == "hourly" else "peak_hourly_kw"
        fig = go.Figure(go.Scatter(x=p["t"], y=p["avg_kw"], mode="lines", line=dict(color=ui.COLORS["consumption"], width=1.4),
                                   name="Hourly mean demand (kW)"))
        ui.chart(ui.layout(fig, 380, "kW"))
        k = lc["kpis_hourly_basis"]
        c = st.columns(5)
        c[0].metric("Energy", ui.fmt_kwh(k.get("energy_kwh")))
        c[1].metric("Average demand", ui.fmt_kw(k.get("avg_kw")))
        c[2].metric("Peak (hourly)", ui.fmt_kw(k.get("peak_kw")))
        c[3].metric("Baseload (p10 hourly)", ui.fmt_kw(k.get("baseload_kw")))
        c[4].metric("Load factor", f"{k['load_factor']:.2f}" if k.get("load_factor") else "-")
        st.caption("KPIs here are computed on hourly means for the selected window; whole-period KPIs on the comparison "
                   "tab use 15-minute data (so peaks there can be higher).")
    except api.ApiFailure as e:
        api.show_error(e)

with t_daily:
    try:
        d = ui.df(api.cached_get("/api/analytics/daily", ds, meter_id=meter, start=str(start - timedelta(days=60)),
                                 end=str(end))["items"])
        colors = [ui.COLORS["muted"] if (w or h) else ui.COLORS["consumption"] for w, h in zip(d["is_weekend"], d["is_holiday"])]
        fig = go.Figure(go.Bar(x=d["date"], y=d["energy_kwh"], marker_color=colors, name="kWh/day"))
        ui.chart(ui.layout(fig, 360, "kWh per day"))
        st.caption("Grey = weekend or Portuguese public holiday. Window: 60 days before 'From' to 'To'.")
    except api.ApiFailure as e:
        api.show_error(e)

with t_cmp:
    st.markdown("Whole-period KPIs per meter (from Spark Gold `meter_summary`).")
    n = st.slider("Meters shown", 5, 50, 15)
    top = summ.head(n)
    fig = go.Figure(go.Bar(x=top["meter_id"], y=top["total_energy_kwh"] / 1e3, marker_color=ui.COLORS["consumption"]))
    ui.chart(ui.layout(fig, 320, "MWh (whole period)"))
    show = summ[["meter_id", "total_energy_kwh", "avg_kw", "peak_kw", "baseload_kw", "load_factor", "cv_hourly",
                 "peak_hour_share", "active_from", "active_to"]]
    st.dataframe(show, hide_index=True, width="stretch",
                 column_config={"total_energy_kwh": st.column_config.NumberColumn("energy kWh", format="%.0f"),
                                "load_factor": st.column_config.NumberColumn(format="%.3f"),
                                "peak_hour_share": st.column_config.NumberColumn("share of hours ≥90% peak", format="%.4f")})

with t_peak:
    try:
        pk = api.cached_get("/api/analytics/peaks", ds, meter_id=meter)
        mp = pd.DataFrame(pk["monthly_peaks"])
        mp["month_start"] = pd.to_datetime(dict(year=mp["year"], month=mp["month"], day=1))
        fig = go.Figure(go.Bar(x=mp["month_start"], y=mp["peak_hourly_kw"], marker_color=ui.COLORS["consumption"],
                               customdata=mp["peak_hour_start"], hovertemplate="%{y:.1f} kW at %{customdata}"))
        ui.chart(ui.layout(fig, 320, "monthly peak (hourly mean kW)"))
        hrs = pd.to_datetime(mp["peak_hour_start"]).dt.hour.value_counts().sort_index()
        st.markdown("Hour of day at which the monthly peak occurred")
        st.bar_chart(hrs)
    except api.ApiFailure as e:
        api.show_error(e)

with t_base:
    try:
        b = ui.df(api.cached_get("/api/analytics/baseload", ds, meter_id=meter)["items"])
        b = b[(b["date"] >= pd.Timestamp(start) - pd.Timedelta(days=180)) & (b["date"] <= pd.Timestamp(end))]
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=b["date"], y=b["peak_kw"], name="Daily peak (15-min kW)", line=dict(color=ui.COLORS["muted"], width=1)))
        fig.add_trace(go.Scatter(x=b["date"], y=b["avg_kw"], name="Daily average kW", line=dict(color=ui.COLORS["consumption"], width=1.5)))
        fig.add_trace(go.Scatter(x=b["date"], y=b["baseload_kw"], name="Baseload (p10 kW)", line=dict(color=ui.COLORS["optimised"], width=1.5)))
        ui.chart(ui.layout(fig, 360, "kW"))
        st.caption("Six months up to 'To'. Baseload = 10th percentile of the day's 15-minute demand.")
    except api.ApiFailure as e:
        api.show_error(e)

with t_prof:
    try:
        pr = pd.DataFrame(api.cached_get("/api/analytics/profiles", ds, meter_id=meter)["profile"])
        fig = go.Figure()
        for dtp, color in (("weekday", ui.COLORS["consumption"]), ("weekend", ui.COLORS["forecast"]), ("holiday", ui.COLORS["alert_high"])):
            s = pr[pr["day_type"] == dtp]
            if len(s):
                fig.add_trace(go.Scatter(x=s["hour"], y=s["mean_kw"], name=dtp, line=dict(color=color)))
        ui.chart(ui.layout(fig, 340, "mean kW").update_xaxes(title_text="hour of day (interval start)"))
        pat = api.cached_get("/api/analytics/patterns", ds, meter_id=meter)
        if pat["meters"]:
            m = pat["meters"][0]
            c = st.columns(4)
            c[0].metric("Weekend / weekday energy", f"{m['weekend_to_weekday_ratio']:.2f}" if m.get("weekend_to_weekday_ratio") else "-")
            c[1].metric("Holiday / same weekday", f"{m['holiday_to_same_weekday_ratio']:.2f}" if m.get("holiday_to_same_weekday_ratio") else "-",
                        help=f"{m.get('holidays_compared')} holidays compared")
            c[2].metric("Seasonal amplitude", f"{m['seasonal_amplitude']:.2f}" if m.get("seasonal_amplitude") else "-",
                        help=f"peak month {m.get('peak_month')}, lowest month {m.get('lowest_month')}")
            c[3].metric("Weekday peak hour", m.get("weekday_peak_hour"))
        st.caption(pat["summary"]["interpretation"] + " Not analysed: " + "; ".join(pat["summary"]["not_analysed"]))
    except api.ApiFailure as e:
        api.show_error(e)
