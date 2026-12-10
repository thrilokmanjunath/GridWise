import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Forecasting", "Hourly demand forecasts evaluated on an untouched, chronologically later test period.")
if not ui.require_ready(health):
    st.stop()
ds = ui.dataset_key()
try:
    info = api.cached_get("/api/forecast", ds)
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()

c1, c2 = st.columns(2)
# open on the first meter whose day-ahead model is a learned one (a baseline-only meter is a dull first view)
learned = [r["meter_id"] for r in info.get("selected_models", []) if r["horizon_h"] == 24 and not r["model"].startswith("baseline")]
default_i = info["meters"].index(learned[0]) if learned else 0
meter = c1.selectbox("Meter", info["meters"], index=default_i, help=info["selection_rule"])
horizon = c2.radio("Forecast horizon", info["horizons_h"], format_func=lambda h: "Day-ahead (24 h)" if h == 24 else "Week-ahead (168 h)",
                   horizontal=True)
st.caption(f"Split: train ≤ {info['split']['train_end']} < validation ≤ {info['split']['validation_end']} < test. "
           f"Features only use data at or before t − {horizon} h. Interval: {info['interval_method']}.")

try:
    f = api.cached_get("/api/forecast", ds, meter_id=meter, horizon_h=horizon)
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()
model = f["model"]
lo_d, hi_d = (pd.Timestamp(x).date() for x in f["test_period"])
w = st.slider("Test-period window (max 92 days)", min_value=lo_d, max_value=hi_d,
              value=(lo_d, min(hi_d, lo_d + pd.Timedelta(days=13))), format="YYYY-MM-DD")
if (w[1] - w[0]).days > 91:
    w = (w[0], w[0] + pd.Timedelta(days=91))
    st.caption(f"Window limited to 92 days: showing {w[0]} … {w[1]}.")
try:  # fetch exactly the selected window (cached per window)
    f_win = api.cached_get("/api/forecast", ds, meter_id=meter, horizon_h=horizon, start=str(w[0]), end=str(w[1]))
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()
p = ui.df(f_win["test_predictions"])
baseline_col = "pred_" + (model["best_baseline"])
show_base = st.toggle(f"Show best baseline ({model['best_baseline'].replace('baseline_', '')})", value=False)

fig = go.Figure()
fig.add_trace(go.Scatter(x=p["hour_start"], y=p["upper_kw"], line=dict(width=0), showlegend=False, hoverinfo="skip"))
fig.add_trace(go.Scatter(x=p["hour_start"], y=p["lower_kw"], fill="tonexty", fillcolor=ui.COLORS["interval"], line=dict(width=0),
                         name=f"{model['interval_nominal_pct']}% interval"))
fig.add_trace(go.Scatter(x=p["hour_start"], y=p["target_kw"], name="Actual", line=dict(color=ui.COLORS["consumption"], width=1.6)))
fig.add_trace(go.Scatter(x=p["hour_start"], y=p["pred_selected"], name=f"Forecast ({model['selected_model']})",
                         line=dict(color=ui.COLORS["forecast"], width=1.6, dash="dot")))
if show_base and baseline_col in p:
    fig.add_trace(go.Scatter(x=p["hour_start"], y=p[baseline_col], name="Best baseline", line=dict(color=ui.COLORS["muted"], width=1)))
ui.chart(ui.layout(fig, 400, "kW (hourly mean)"))
st.caption(f"Interval test coverage: {model['interval_test_coverage_pct']:.1f}% (nominal {model['interval_nominal_pct']}%). "
           f"Model version `{model['model_version']}`, trained {model['trained_at']} on {model['train_rows']:,} hours "
           f"({model['train_period'][0][:10]} → {model['train_period'][1][:10]}).")

st.markdown("#### Model comparison")
rows = []
for r in f["metrics"]:
    for split in ("validation", "test"):
        x = r[split]
        rows.append({"model": r["model"], "split": split, "selected": "✓" if r["selected"] else "",
                     "MAE kW": x["mae_kw"], "RMSE kW": x["rmse_kw"],
                     "MAPE %": x["mape"]["value_pct"], "daily peak MAE kW": x["daily_peak_mae_kw"],
                     "peak hour ±1h %": x["peak_hour_within_1h_pct"]})
cmp = pd.DataFrame(rows)
split = st.radio("Split", ["test", "validation"], horizontal=True)
st.dataframe(cmp[cmp["split"] == split].drop(columns="split").sort_values("MAE kW"), hide_index=True, width="stretch",
             column_config={c: st.column_config.NumberColumn(format="%.2f") for c in ["MAE kW", "RMSE kW", "MAPE %", "daily peak MAE kW", "peak hour ±1h %"]})
mp = f["metrics"][0]["test"]["mape"]
st.caption(f"Model chosen on validation MAE (baselines included). MAPE uses hours with actual ≥ 1 kW "
           f"({mp['hours_excluded']} test hours excluded). "
           + ("A learned model beat the best baseline on validation." if model["beats_best_baseline_on_validation"]
              else f"No learned model beat the best baseline ({model['best_baseline']}) on validation, so the baseline is used."
              if model["selected_model"].startswith("baseline") else "The learned model did not beat the best baseline."))

c1, c2 = st.columns(2)
with c1:
    st.markdown("#### Next-horizon forecast & peak alerts")
    fut = ui.df(f["future"])
    if fut.empty:
        st.info("No forward forecast available.")
    else:
        thr = st.number_input("Alert threshold (kW)", value=float(round(p["target_kw"].quantile(0.95), 1)),
                              help="Default: 95th percentile of actual demand in the window above")
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=fut["hour_start"], y=fut["upper_kw"], line=dict(width=0), showlegend=False))
        fig.add_trace(go.Scatter(x=fut["hour_start"], y=fut["lower_kw"], fill="tonexty", fillcolor=ui.COLORS["interval"],
                                 line=dict(width=0), name="interval"))
        fig.add_trace(go.Scatter(x=fut["hour_start"], y=fut["pred_kw"], name="forecast", line=dict(color=ui.COLORS["forecast"])))
        fig.add_hline(y=thr, line_dash="dash", line_color=ui.COLORS["alert_high"])
        ui.chart(ui.layout(fig, 300, "kW"))
        over = fut[fut["pred_kw"] >= thr]
        if len(over):
            st.warning(f"{len(over)} forecast hour(s) at or above {thr:.1f} kW; first at {over['hour_start'].min()}.")
        else:
            st.success(f"No forecast hour reaches {thr:.1f} kW.")
        st.caption("Forecast for the hours after the last observation in the dataset (2015-01-01 onwards), not a live feed.")
with c2:
    st.markdown("#### What drives the forecast (SHAP)")
    sh = f.get("shap")
    if sh:
        g = pd.Series(sh["per_group"]).sort_values()
        fig = go.Figure(go.Bar(x=g.values, y=g.index, orientation="h", marker_color=ui.COLORS["forecast"]))
        ui.chart(ui.layout(fig, 260).update_xaxes(title_text="mean |SHAP| (kW)"))
        st.caption(f"Model explained: {sh['explained_model']}{'' if sh['explained_model_is_selected'] else ' (best tree model; selected model is not tree-based)'} · "
                   f"{sh['sample_rows']} test hours. {sh['interpretation']}")
    r = f.get("residuals")
    if r:
        rb = pd.Series({int(k): v for k, v in r["residual_by_hour_kw"].items()}).sort_index()
        st.markdown("Mean test residual by hour (actual − forecast)")
        st.bar_chart(rb)
        st.caption(f"Residual mean {r['mean_residual_kw']:.2f} kW, lag-24 autocorrelation {r['autocorr_lag24']:.2f}.")
