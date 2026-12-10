"""Shared presentation helpers: colours, number formatting, chart defaults, page header."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api

# Restrained palette: one hue per meaning, used consistently on every page.
COLORS = {
    "consumption": "#2F5D8A",   # steel blue - measured demand/energy
    "forecast": "#C7772B",      # amber - model output
    "interval": "rgba(199,119,43,0.18)",
    "optimised": "#2E8B57",     # green - simulated scenario
    "alert_high": "#B03A2E", "alert_medium": "#D68910", "alert_low": "#7F8C8D",
    "muted": "#8A94A6",
}
SEVERITY_COLORS = {"high": COLORS["alert_high"], "medium": COLORS["alert_medium"], "low": COLORS["alert_low"]}


def fmt_kwh(v: float | None) -> str:
    if v is None:
        return "-"
    if abs(v) >= 1e6:
        return f"{v/1e6:,.2f} GWh"
    if abs(v) >= 1e3:
        return f"{v/1e3:,.1f} MWh"
    return f"{v:,.1f} kWh"


def fmt_kw(v: float | None) -> str:
    if v is None:
        return "-"
    return f"{v/1e3:,.2f} MW" if abs(v) >= 1e4 else f"{v:,.1f} kW"


def fmt_pct(v: float | None, digits: int = 1) -> str:
    return "-" if v is None else f"{v:.{digits}f}%"


def layout(fig: go.Figure, height: int = 360, y_title: str | None = None) -> go.Figure:
    fig.update_layout(height=height, margin=dict(l=10, r=10, t=30, b=10), hovermode="x unified",
                      legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0))
    if y_title:
        fig.update_yaxes(title_text=y_title)
    return fig


def chart(fig: go.Figure) -> None:
    st.plotly_chart(fig, width="stretch", theme="streamlit")


def page_header(title: str, subtitle: str) -> dict | None:
    """Title + active dataset banner. Returns /api/health payload (None if API down)."""
    st.markdown(f"## {title}")
    st.caption(subtitle)
    try:
        h = api.get("/api/health")
    except api.ApiFailure as e:
        api.show_error(e)
        return None
    st.session_state["active_dataset"] = h.get("active_dataset")
    return h


def dataset_key() -> str | None:
    return st.session_state.get("active_dataset")


def df(records: list[dict]) -> pd.DataFrame:
    out = pd.DataFrame(records)
    for c in out.columns:
        if c in ("t", "hour_start", "detected_at", "date", "month", "peak_time", "interval_start") or c.endswith("_at"):
            try:
                out[c] = pd.to_datetime(out[c])
            except (ValueError, TypeError):
                pass
    return out


def require_ready(health: dict | None) -> bool:
    if health is None:
        return False
    if not health.get("serving_ready"):
        st.info("No processed dataset yet. Go to **Data Explorer**, upload or select a dataset and run the pipeline.")
        return False
    return True
