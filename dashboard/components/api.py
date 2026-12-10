"""Thin HTTP client for the GRIDWISE API. The dashboard holds no business logic:
every number it shows comes from these calls."""
from __future__ import annotations

import requests
import streamlit as st

from config.settings import get_settings

TIMEOUT = 60


class ApiFailure(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def _base() -> str:
    return get_settings().api_base_url.rstrip("/")


def _session() -> requests.Session:
    s = requests.Session()
    s.trust_env = False  # API is local; never route through a proxy
    return s


def _handle(r: requests.Response):
    if r.status_code >= 400:
        try:
            e = r.json()["error"]
            raise ApiFailure(r.status_code, e.get("code", "error"), e.get("message", r.text))
        except (ValueError, KeyError):
            raise ApiFailure(r.status_code, "error", r.text[:300]) from None
    ctype = r.headers.get("content-type", "")
    return r.json() if "json" in ctype else r.content


def get(path: str, **params):
    try:
        return _handle(_session().get(_base() + path, params={k: v for k, v in params.items() if v is not None},
                                      timeout=TIMEOUT))
    except requests.ConnectionError:
        raise ApiFailure(503, "api_unreachable", f"Cannot reach the GRIDWISE API at {_base()}. Is it running?") from None


def post(path: str, json=None, files=None, data=None, **params):
    try:
        return _handle(_session().post(_base() + path, json=json, files=files, data=data, params=params, timeout=TIMEOUT * 5))
    except requests.ConnectionError:
        raise ApiFailure(503, "api_unreachable", f"Cannot reach the GRIDWISE API at {_base()}. Is it running?") from None


def patch(path: str, json=None):
    try:
        return _handle(_session().patch(_base() + path, json=json, timeout=TIMEOUT))
    except requests.ConnectionError:
        raise ApiFailure(503, "api_unreachable", f"Cannot reach the GRIDWISE API at {_base()}. Is it running?") from None


@st.cache_data(ttl=30, show_spinner=False)
def cached_get(path: str, dataset_key: str | None = None, **params):
    """Cached GET. `dataset_key` (the active dataset id) is part of the cache key, so a
    newly processed dataset never shows stale values."""
    return get(path, **params)


def show_error(e: ApiFailure) -> None:
    if e.code == "not_ready":
        st.info(f"Not available yet: {e.message}")
    elif e.code == "api_unreachable":
        st.error(e.message)
    else:
        st.error(f"{e.message} (HTTP {e.status}, {e.code})")
