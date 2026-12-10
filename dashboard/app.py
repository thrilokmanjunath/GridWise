"""GRIDWISE dashboard entry point: `streamlit run dashboard/app.py`."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st  # noqa: E402

st.set_page_config(page_title="GRIDWISE", page_icon=":material/bolt:", layout="wide")

st.markdown("""
<style>
  .block-container {padding-top: 1.6rem; max-width: 1400px;}
  [data-testid="stMetricValue"] {font-size: 1.55rem;}
  [data-testid="stMetricLabel"] p {font-size: 0.82rem; opacity: 0.8;}
</style>""", unsafe_allow_html=True)

P = "views/"  # not "pages/": a folder with that name switches Streamlit into legacy multipage mode
pages = {
    "Monitor": [
        st.Page(P + "overview.py", title="Overview", icon=":material/dashboard:", default=True),
        st.Page(P + "analytics.py", title="Energy Analytics", icon=":material/insights:"),
        st.Page(P + "forecasting.py", title="Forecasting", icon=":material/timeline:"),
        st.Page(P + "anomalies.py", title="Anomaly Investigation", icon=":material/troubleshoot:"),
        st.Page(P + "optimisation.py", title="Optimisation Studio", icon=":material/tune:"),
    ],
    "Platform": [
        st.Page(P + "data_explorer.py", title="Data Explorer", icon=":material/database:"),
        st.Page(P + "processing.py", title="Big Data Processing", icon=":material/memory:"),
        st.Page(P + "reports.py", title="Reports", icon=":material/description:"),
    ],
}
with st.sidebar:
    st.markdown("### ⚡ GRIDWISE")
    st.caption("Distributed energy intelligence")
st.navigation(pages).run()
