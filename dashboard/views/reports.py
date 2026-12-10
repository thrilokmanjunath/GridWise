import json

import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Reports", "Export the outputs of the pipeline. Reports re-format stored results; they compute nothing new.")
if not ui.require_ready(health):
    st.stop()
try:
    rep = api.get("/api/reports")
except api.ApiFailure as e:
    api.show_error(e)
    st.stop()

fmt = st.radio("Format", ["csv", "md", "json"], horizontal=True,
               format_func=lambda f: {"csv": "CSV", "md": "Markdown", "json": "JSON"}[f])
for r in rep["reports"]:
    if r["type"] == "optimisation":
        continue
    c1, c2 = st.columns([3, 1])
    c1.markdown(f"**{r['title']}**  \n`{r['type']}`")
    key = f"{r['type']}_{fmt}"
    if c2.button("Prepare", key="prep_" + key):
        try:
            out = api.get(f"/api/reports/{r['type']}", format=fmt)
            st.session_state[key] = json.dumps(out, indent=2) if isinstance(out, (dict, list)) else out
        except api.ApiFailure as e:
            api.show_error(e)
    if key in st.session_state:
        c2.download_button("Download", st.session_state[key], file_name=f"gridwise_{r['type']}.{fmt}", key="dl_" + key)

st.markdown("**Optimisation scenario report**")
body = st.session_state.get("sim_body")
if not body:
    st.caption("Run a scenario in the Optimisation Studio first; its parameters are reused here.")
else:
    st.caption(f"Last scenario: {body['scope']} {body['entity_id']}, {body['start_date']} → {body['end_date']}, method {body['method']}")
    if st.button("Prepare scenario report"):
        try:
            out = api.post("/api/reports/optimisation", json=body, format=fmt)
            st.session_state["scenario_report"] = json.dumps(out, indent=2) if isinstance(out, (dict, list)) else out
        except api.ApiFailure as e:
            api.show_error(e)
    if "scenario_report" in st.session_state:
        st.download_button("Download scenario report", st.session_state["scenario_report"],
                           file_name=f"gridwise_scenario.{fmt}")
