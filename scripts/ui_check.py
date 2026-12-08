"""Browser check of the dashboard with the installed Microsoft Edge (Playwright, channel msedge).

  python scripts/ui_check.py [--base http://127.0.0.1:8501] [--modes live,replay] [--shots docs/screenshots]

For every mode x section: loads the page, waits for Streamlit to finish, counts Plotly charts and
tables, fails on Streamlit exceptions, and checks that no secret from .env and no local user path
appears in the rendered text. Saves full-page screenshots.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from evidence import ENV  # noqa: E402

PAGES = ["overview", "infra", "ai", "incidents", "eval"]


def secrets() -> list[str]:
    vals = [v for k, v in ENV.items() if "PASSWORD" in k and len(v) >= 8]
    vals += [os.environ.get("USERPROFILE", "#none#"), os.environ.get("USERNAME", "#none#")]
    return [v for v in vals if v and v != "#none#"]


def wait_ready(page, timeout=40):
    t0 = time.time()
    page.wait_for_selector('[data-testid="stAppViewContainer"]', timeout=timeout * 1000)
    time.sleep(2)
    while time.time() - t0 < timeout:
        running = page.locator('[data-testid="stStatusWidget"]').count()
        skel = page.locator('[data-testid="stSkeleton"]').count()
        if not running and not skel:
            break
        time.sleep(0.5)
    time.sleep(2.5)       # plotly draw


def main():
    from playwright.sync_api import sync_playwright
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=f"http://127.0.0.1:{ENV.get('CG_PORT_DASHBOARD', '8501')}")
    ap.add_argument("--modes", default="live,replay")
    ap.add_argument("--shots", default="docs/screenshots")
    ap.add_argument("--pages", default=",".join(PAGES))
    a = ap.parse_args()
    shots = ROOT / a.shots
    shots.mkdir(parents=True, exist_ok=True)
    sec = secrets()
    results, failed = [], 0
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        ctx = browser.new_context(viewport={"width": 1600, "height": 1000}, device_scale_factor=1)
        page = ctx.new_page()
        for mode in a.modes.split(","):
            for name in a.pages.split(","):
                url = f"{a.base}/?mode={mode}&page={name}"
                t0 = time.time()
                page.goto(url, wait_until="domcontentloaded")
                wait_ready(page)
                load_s = time.time() - t0
                text = page.inner_text("body")
                charts = page.locator(".js-plotly-plot").count()
                tables = page.locator('[data-testid="stDataFrame"]').count()
                exc = page.locator('[data-testid="stException"]').count()
                leaked = [i for i, s in enumerate(sec) if s.lower() in text.lower()]
                banner = ("REPLAY" in text and "historical" in text) if mode == "replay" else ("REPLAY" not in text.split("Section")[-1][:400])
                ok = exc == 0 and not leaked and banner and (charts > 0 or name == "incidents")
                failed += not ok
                f = shots / f"{mode}_{name}.png"
                page.screenshot(path=str(f), full_page=True)
                r = {"mode": mode, "page": name, "ok": ok, "load_s": round(load_s, 1), "charts": charts, "tables": tables,
                     "exceptions": exc, "secret_or_path_found": bool(leaked), "mode_banner_ok": banner, "screenshot": f.name}
                results.append(r)
                print(json.dumps(r))
        browser.close()
    (ROOT / "data" / "evidence").mkdir(parents=True, exist_ok=True)
    (ROOT / "data" / "evidence" / f"ui_check_{shots.name}.json").write_text(json.dumps(results, indent=1), encoding="utf-8")
    print("UI CHECK:", "PASS" if not failed else f"{failed} FAILED")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
