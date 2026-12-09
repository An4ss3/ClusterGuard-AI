"""Capture high-resolution dashboard images for the presentation (Edge headless, 2x scale).

  python scripts/capture_slides.py --base http://127.0.0.1:8502 --mode replay --out presentation/assets

Viewport 1600x900 at device scale 2 (3200x1800 px). Images are cropped to the main area (sidebar removed)
unless --keep-sidebar. Rendered text is scanned for .env secrets and local paths before saving.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from ui_check import secrets, wait_ready  # noqa: E402

SHOTS = [  # (name, page, tab to click or None, scroll y in CSS px, keep sidebar)
    ("overview", "overview", None, 0, True),
    ("ai", "ai", None, 260, False),
    ("incidents", "incidents", None, 0, False),
    ("incident_detail", "incidents", "expand:HDFS", 0, False),
    ("eval_table", "eval", None, 330, False),
    ("eval_delays", "eval", None, 1180, False),
    ("infra_kafka", "infra", "Kafka", 0, False),
    ("infra_hdfs", "infra", "HDFS & YARN", 0, False),
]


def main():
    from PIL import Image
    from playwright.sync_api import sync_playwright
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8502")
    ap.add_argument("--mode", default="replay")
    ap.add_argument("--out", default="presentation/assets")
    ap.add_argument("--only", default="")
    a = ap.parse_args()
    out = ROOT / a.out
    out.mkdir(parents=True, exist_ok=True)
    sec = secrets()
    with sync_playwright() as p:
        b = p.chromium.launch(channel="msedge", headless=True)
        page = b.new_context(viewport={"width": 1600, "height": 900}, device_scale_factor=2).new_page()
        for name, pg, tab, scroll, sidebar in SHOTS:
            if a.only and name not in a.only.split(","):
                continue
            page.goto(f"{a.base}/?mode={a.mode}&page={pg}", wait_until="domcontentloaded")
            wait_ready(page)
            if tab and tab.startswith("expand:"):
                page.get_by_text(tab.split(":", 1)[1] + " ·").first.click()
                time.sleep(3)
            elif tab:
                page.get_by_role("tab", name=tab).click()
                time.sleep(3)
            if scroll:
                page.mouse.move(900, 500)
                page.mouse.wheel(0, scroll)
                time.sleep(2)
            text = page.inner_text("body").lower()
            if any(s.lower() in text for s in sec):
                raise SystemExit(f"{name}: secret or local path in rendered text; not saved")
            f = out / f"{a.mode}_{name}.png"
            page.screenshot(path=str(f))
            if not sidebar:
                im = Image.open(f)
                im.crop((600, 0, im.width, im.height)).save(f, optimize=True)
            print(f.name, Image.open(f).size)
        b.close()


if __name__ == "__main__":
    main()
