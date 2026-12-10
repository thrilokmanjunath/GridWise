import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Anomaly Investigation",
                        "Unsupervised alerts for unusual consumption. An alert is a candidate for investigation, not a confirmed fault.")
if not ui.require_ready(health):
    st.stop()
ds = ui.dataset_key()

c1, c2, c3, c4 = st.columns([1, 1.4, 1.2, 1])
meter = c1.text_input("Meter (optional)", placeholder="e.g. MT_010").strip() or None
sev = c2.multiselect("Severity", ["high", "medium", "low"], default=["high", "medium"])
method = c3.selectbox("Method", ["all", "hourly_robust_z", "baseload_shift", "overnight_excess", "sudden_drop", "isolation_forest"])
status = c4.selectbox("Status", ["all", "open", "investigating", "explained", "confirmed_issue", "false_positive"])
page_size = 25
page = st.session_state.get("alert_page", 0)
try:
    res = api.get("/api/anomalies", meter_id=meter, severity=sev or None, method=None if method == "all" else method,
                  status=None if status == "all" else status, limit=page_size, offset=page * page_size)
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()

summ = res["summary"]
c = st.columns(4)
c[0].metric("Matching alerts", f"{res['total']:,}")
c[1].metric("High", f"{res['counts_by_severity'].get('high', 0):,}")
c[2].metric("Medium", f"{res['counts_by_severity'].get('medium', 0):,}")
c[3].metric("Low", f"{res['counts_by_severity'].get('low', 0):,}")
with st.expander("How alerts are produced and their limitations"):
    st.json(summ["parameters"])
    for l in summ["limitations"]:
        st.markdown(f"- {l}")
    st.markdown("Meter-days flagged by more than one method (agreement, not accuracy):")
    st.json(summ["multi_method_meter_days"], expanded=False)

items = pd.DataFrame(res["items"])
if items.empty:
    st.info("No alerts match the filters.")
    st.stop()
show = items[["alert_id", "meter_id", "detected_at", "alert_type", "method", "severity", "observed_value",
              "expected_value", "unit", "deviation_pct", "hours_affected", "day_context", "status"]]
sel = st.dataframe(show, hide_index=True, width="stretch", on_select="rerun", selection_mode="single-row",
                   column_config={"observed_value": st.column_config.NumberColumn(format="%.1f"),
                                  "expected_value": st.column_config.NumberColumn(format="%.1f"),
                                  "deviation_pct": st.column_config.NumberColumn("deviation %", format="%.0f")})
n_pages = max(1, -(-res["total"] // page_size))
pc = st.columns([1, 1, 6])
if pc[0].button("◀ Prev", disabled=page == 0):
    st.session_state["alert_page"] = page - 1
    st.rerun()
if pc[1].button("Next ▶", disabled=page >= n_pages - 1):
    st.session_state["alert_page"] = page + 1
    st.rerun()
pc[2].caption(f"Page {page + 1} of {n_pages}")

rows = sel.selection.rows if sel and sel.selection else []
if not rows:
    st.caption("Select an alert row to investigate it.")
    st.stop()
alert_id = show.iloc[rows[0]]["alert_id"]
try:
    d = api.get(f"/api/anomalies/{alert_id}")
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()
a = d["alert"]
st.markdown(f"### {a['meter_id']} · {a['alert_type'].replace('_', ' ')} · {a['severity']}")
st.markdown(f"{a['explanation']}  \n**Observed** {a['observed_value']:.2f} vs **expected** {a['expected_value']:.2f} {a['unit']} "
            f"(reference: {a['reference']}). Detection method: `{a['method']}`, score {a['score']:.2f}. Day: {a['day_context']}.")
st.caption(d["disclaimer"])
h = ui.df(d["context_hourly"])
fig = go.Figure(go.Scatter(x=h["hour_start"], y=h["avg_kw"], line=dict(color=ui.COLORS["consumption"], width=1.2), name="hourly kW"))
fig.add_vline(x=pd.Timestamp(a["detected_at"]), line_color=ui.SEVERITY_COLORS[a["severity"]], line_dash="dash")
ui.chart(ui.layout(fig, 320, "kW (hourly mean)"))
st.caption("28 days before to 7 days after the alert; dashed line = detection time.")
cmp = ui.df(d["same_weekday_comparison"])
if not cmp.empty:
    piv = cmp.pivot_table(index="hour", columns="date", values="avg_kw")
    fig = go.Figure()
    for col in piv.columns:
        is_day = str(col) == str(a["date"])[:10]
        fig.add_trace(go.Scatter(x=piv.index, y=piv[col], name=str(col)[:10],
                                 line=dict(color=ui.SEVERITY_COLORS[a["severity"]] if is_day else ui.COLORS["muted"],
                                           width=2.5 if is_day else 1)))
    ui.chart(ui.layout(fig, 300, "kW").update_xaxes(title_text="hour of day"))
    st.caption("Same weekday in surrounding weeks (alert day highlighted).")

with st.form("status"):
    opts = ["open", "investigating", "explained", "confirmed_issue", "false_positive"]
    new = st.selectbox("Investigation status", opts, index=opts.index(a["status"]))
    note = st.text_area("Note", value=a.get("status_note") or "", max_chars=1000)
    if st.form_submit_button("Save status"):
        try:
            api.patch(f"/api/anomalies/{alert_id}", json={"status": new, "note": note or None})
            st.success("Saved.")
        except api.ApiFailure as e:
            st.error(e.message)
