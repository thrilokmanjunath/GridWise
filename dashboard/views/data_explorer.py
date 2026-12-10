import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Data Explorer", "Upload datasets, inspect schemas, review data quality and run the processing pipeline.")
if health is None:
    st.stop()

tab_up, tab_ds, tab_jobs = st.tabs(["Upload", "Datasets & quality", "Processing jobs"])

with tab_up:
    st.markdown("Accepted contracts: **UCI wide format** (`;`-separated, decimal comma, `MT_nnn` columns, kW per 15 min) "
                "or **long format** CSV/Parquet with columns `timestamp, meter_id, demand_kw` (interval-end timestamp, mean kW).")
    with st.form("upload", clear_on_submit=True):
        f = st.file_uploader("Dataset file", type=["csv", "txt", "parquet"])
        desc = st.text_input("Source description", placeholder="e.g. UCI ElectricityLoadDiagrams20112014")
        go_ = st.form_submit_button("Upload and validate", type="primary")
    if go_:
        if f is None:
            st.warning("Choose a file first.")
        else:
            try:
                with st.spinner("Uploading and validating..."):
                    ds = api.post("/api/datasets", files={"file": (f.name, f.getvalue())},
                                  data={"source_description": desc or "user upload"})
                st.success(f"Registered `{ds['dataset_id']}` ({ds['source_format']}, {ds['size_bytes']:,} bytes). "
                           "Run the pipeline from the next tab.")
                st.cache_data.clear()
            except api.ApiFailure as e:
                st.error(f"Rejected: {e.message}")

with tab_ds:
    try:
        datasets = api.get("/api/datasets")
    except api.ApiFailure as e:
        api.show_error(e)
        datasets = []
    if not datasets:
        st.info("No datasets registered yet.")
    else:
        hist = pd.DataFrame(datasets)[["dataset_id", "source_filename", "source_format", "status", "record_count",
                                       "size_bytes", "uploaded_at", "is_active"]]
        st.markdown("#### Ingestion history")
        st.dataframe(hist, hide_index=True, width="stretch")
        sel = st.selectbox("Inspect dataset", [d["dataset_id"] for d in datasets])
        d = next(x for x in datasets if x["dataset_id"] == sel)
        c1, c2 = st.columns([1, 1])
        with c1:
            st.markdown("#### Schema")
            sch = d.get("schema") or {}
            st.caption(f"Format `{sch.get('source_format')}` · delimiter `{sch.get('delimiter')}` · decimal `{sch.get('decimal')}` · "
                       f"{sch.get('n_meters_declared', 0)} meter columns")
            fields = pd.DataFrame(sch.get("fields", []))
            st.dataframe(fields.head(12), hide_index=True, width="stretch")
            if len(fields) > 12:
                st.caption(f"... {len(fields) - 12} more meter columns with the same type")
            st.markdown("#### Source metadata")
            st.json(d.get("source_metadata") or {}, expanded=False)
        with c2:
            st.markdown("#### Preview")
            try:
                pv = api.get(f"/api/datasets/{sel}/preview")
                st.dataframe(pd.DataFrame(pv["preview_rows"], columns=pv["columns_shown"][:len(pv["preview_rows"][0])]),
                             hide_index=True, width="stretch")
                st.caption(pv["note"])
            except api.ApiFailure as e:
                api.show_error(e)
            b1, b2 = st.columns(2)
            if b1.button("Run full pipeline", type="primary", disabled=d["status"] == "ready",
                         help="Bronze → Silver → Gold → anomalies → catalog → serving → forecasting → explainability"):
                try:
                    j = api.post("/api/processing/jobs", json={"job_type": "pipeline", "dataset_id": sel, "steps": "full"})
                    st.success(f"Job `{j['job_id']}` submitted. Follow it in the Processing jobs tab.")
                except api.ApiFailure as e:
                    st.error(e.message)
            if b2.button("Make active", disabled=d["is_active"] or d["status"] != "ready"):
                try:
                    api.post(f"/api/datasets/{sel}/activate")
                    st.cache_data.clear()
                    st.rerun()
                except api.ApiFailure as e:
                    st.error(e.message)

        st.markdown("#### Data quality report")
        try:
            q = api.get(f"/api/datasets/{sel}/quality")
            c = st.columns(5)
            c[0].metric("Source rows", f"{q['original_records']:,}" if q.get("original_records") else "-")
            c[1].metric("Readings (long)", f"{q['long_readings_total']:,}")
            c[2].metric("Valid", f"{q['valid_readings']:,}")
            c[3].metric("Rejected", f"{q['rejected_readings']:,}", help=str(q["rejected_by_reason"]))
            c[4].metric("Missing intervals", f"{q['missing_intervals']:,}")
            c = st.columns(5)
            c[0].metric("Duplicates", f"{q['duplicate_readings']:,}")
            c[1].metric("Meters", f"{q['meters_total']:,}")
            c[2].metric("Late-starting meters", f"{q['meters_late_start']:,}")
            c[3].metric("Analysable readings", f"{q['analysable_readings']:,}")
            c[4].metric("Silver build", f"{q.get('duration_seconds', 0):.0f} s")
            flags = pd.Series(q["quality_flags"]).sort_values()
            fig = go.Figure(go.Bar(x=flags.values, y=flags.index, orientation="h", marker_color=ui.COLORS["consumption"]))
            ui.chart(ui.layout(fig, 230, None).update_xaxes(title_text="readings"))
            st.markdown("**Warnings**")
            for w in q["warnings"]:
                st.markdown(f"- {w}")
            st.markdown("**DST check** (share of zero readings in local hour 01:00 on clock-change days vs one week earlier)")
            st.dataframe(pd.DataFrame(q["dst_analysis"]), hide_index=True, width="stretch")
            st.caption(q["timestamp_convention"] + " · " + q["unit_convention"])
        except api.ApiFailure as e:
            api.show_error(e)


@st.fragment(run_every=5)
def jobs_panel():
    try:
        jobs = api.get("/api/processing/jobs", limit=20)["items"]
    except api.ApiFailure as e:
        api.show_error(e)
        return
    if not jobs:
        st.info("No jobs yet.")
        return
    st.dataframe(pd.DataFrame(jobs)[["job_id", "job_type", "dataset_id", "status", "created_at", "started_at",
                                     "finished_at", "error"]], hide_index=True, width="stretch")
    sel = st.selectbox("Job details", [j["job_id"] for j in jobs], key="job_sel")
    j = api.get(f"/api/processing/jobs/{sel}")
    st.caption(f"Status: **{j['status']}** · refreshed every 5 s while this tab is open")
    if j["status"] in ("succeeded",) and j.get("metrics"):
        steps = {k: v["seconds"] for k, v in j["metrics"].items() if isinstance(v, dict) and "seconds" in v}
        st.bar_chart(pd.Series(steps, name="seconds"))
    st.code("\n".join(j["log_tail"][-25:]) or "(no log output yet)", language="text")


with tab_jobs:
    jobs_panel()
