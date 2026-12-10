"""Open every dashboard page in a headless browser, wait for it to finish rendering, save a
full-page screenshot and report any Streamlit exception or error box shown on the page.

Dev tool (not needed to run GRIDWISE):  pip install playwright
    python -m scripts.screenshots --url http://localhost:8501 --out docs/screenshots [--chrome /usr/bin/google-chrome]
Exit code 1 if any page shows an exception or an error box.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

# optional interaction per page before the screenshot: (button label to click)
ACTIONS = {"G_optimisation": "Run simulation"}
PAGES = [("A_overview", ""), ("B_data_explorer", "data_explorer"), ("C_processing", "processing"),
         ("D_analytics", "analytics"), ("E_forecasting", "forecasting"), ("F_anomalies", "anomalies"),
         ("G_optimisation", "optimisation"), ("H_reports", "reports")]


def wait_idle(page, timeout_s: float = 90) -> None:
    """Streamlit shows a 'running' status widget while a script runs; wait until it is gone
    and the main block has content."""
    page.wait_for_selector('[data-testid="stMainBlockContainer"], .block-container', timeout=timeout_s * 1000)
    t0 = time.time()
    quiet = 0
    while time.time() - t0 < timeout_s:
        running = page.locator('[data-testid="stStatusWidget"]').count()
        quiet = quiet + 1 if running == 0 else 0
        if quiet >= 4:  # ~2 s without the running indicator
            return
        page.wait_for_timeout(500)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8501")
    ap.add_argument("--out", default="docs/screenshots")
    ap.add_argument("--chrome", default=None, help="path to a Chrome/Chromium binary (default: Playwright's)")
    ap.add_argument("--width", type=int, default=1440)
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    report, failed = [], False
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=a.chrome, args=["--no-sandbox"]) if a.chrome else p.chromium.launch()
        page = browser.new_page(viewport={"width": a.width, "height": 900}, device_scale_factor=1)
        console_errors: list[str] = []
        page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
        for name, path in PAGES:
            console_errors.clear()
            t = time.time()
            page.goto(f"{a.url.rstrip('/')}/{path}", wait_until="domcontentloaded")
            wait_idle(page)
            if name in ACTIONS:
                btn = page.get_by_role("button", name=ACTIONS[name])
                if btn.count():
                    btn.first.click()
                    page.wait_for_timeout(1000)
                    wait_idle(page)
            exceptions = page.locator('[data-testid="stException"]').all_inner_texts()
            errors = page.locator('[data-testid="stAlertContentError"]').all_inner_texts()
            infos = page.locator('[data-testid="stAlertContentInfo"]').all_inner_texts()
            file = out / f"{name}.png"
            page.screenshot(path=str(file), full_page=True)
            ok = not exceptions and not errors
            failed |= not ok
            report.append({"page": name, "ok": ok, "seconds": round(time.time() - t, 1), "exceptions": exceptions,
                           "errors": errors, "info_boxes": infos, "console_errors": console_errors[:5],
                           "screenshot": str(file)})
            print(f"{'OK  ' if ok else 'FAIL'} {name:18s} {report[-1]['seconds']:5.1f}s  errors={len(errors)} exceptions={len(exceptions)}")
        browser.close()
    (out / "screenshot_report.json").write_text(json.dumps(report, indent=1))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
