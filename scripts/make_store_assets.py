"""Render the store screenshots and promo tiles from the real extension popup.

Serves dist/browser/chrome on localhost with a stand-in for the browser APIs (the notebook cells come
from store/assets/demo_cells.json), then captures pages with headless Chrome. The analysis itself is
the real one: sparkcheck running in Pyodide, exactly as in the extension.

    python scripts/build.py browser
    python scripts/make_store_assets.py          # writes store/assets/*.png
"""

from __future__ import annotations

import functools
import html
import http.server
import json
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BUILT = ROOT / "dist" / "browser" / "chrome"
ASSETS = ROOT / "store" / "assets"
CHROME_CANDIDATES = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "google-chrome", "google-chrome-stable", "chromium", "chromium-browser",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
]

# Stand-in for chrome.* in the popup: the "tab" is the demo notebook below; everything else is real.
STUB = """
<script>
const DEMO = %(demo)s;
window.__sparkcheckPage = { cells: () => ({ site: DEMO.site, cells: DEMO.cells }), reveal() {} };
globalThis.chrome = {
  runtime: { getURL: (p) => p },
  tabs: { query: async () => [{ id: 1 }] },
  scripting: { executeScript: async ({ func, args }) => [{ result: func ? func(...(args || [])) : undefined }] },
};
// open the first N suggestions so the screenshot shows the code
const OPEN = Number(new URLSearchParams(location.search).get("open") || 0);
const ONLY = new URLSearchParams(location.search).get("only");
new MutationObserver(() => {
  const all = [...document.querySelectorAll("details")];
  if (ONLY) all.forEach((d) => { d.open = d.querySelector(".rule").textContent === ONLY; });
  else all.slice(0, OPEN).forEach((d) => (d.open = true));
}).observe(document.documentElement, { childList: true, subtree: true });
</script>
"""

FRAME = """<!DOCTYPE html><html><head><meta charset="utf-8"><style>
* { box-sizing: border-box; }
body { margin: 0; width: %(w)dpx; height: %(h)dpx; overflow: hidden; font: 14px/1.45 -apple-system, "Segoe UI",
  Roboto, sans-serif; background: linear-gradient(135deg, #0f2236, #1d3f5e); color: #e8eef4; display: flex; }
.side { flex: 1; min-width: 0; padding: 48px 40px 40px 56px; display: flex; flex-direction: column; gap: 18px; }
h1 { font-size: 34px; line-height: 1.2; margin: 0; font-weight: 700; }
h1 em { font-style: normal; color: #ffb454; }
p.sub { margin: 0; font-size: 17px; color: #b9c8d6; max-width: 560px; }
.nb { background: #fbfcfd; color: #1f2933; border-radius: 10px; padding: 14px 16px; flex: 1; overflow: hidden;
  box-shadow: 0 10px 30px rgba(0,0,0,.35); }
.nb .bar { font-size: 12px; color: #6b7785; margin-bottom: 8px; }
.cell { display: flex; gap: 10px; margin-bottom: 8px; }
.cell .n { color: #9aa5b1; font: 12px ui-monospace, Menlo, monospace; width: 28px; text-align: right; padding-top: 7px; }
.cell pre { margin: 0; flex: 1; background: #f1f4f7; border-left: 3px solid #d6dde4; padding: 6px 10px;
  font: 12.5px/1.5 ui-monospace, Menlo, Consolas, monospace; white-space: pre-wrap; }
.popup { width: 440px; height: 600px; align-self: center; margin: 0 48px 0 0; border-radius: 10px;
  overflow: hidden; background: #fff;
  box-shadow: 0 14px 40px rgba(0,0,0,.45); }
.popup iframe { width: 100%%; height: 100%%; border: 0; }
</style></head><body>
<div class="side">
  <h1>%(title)s</h1>
  <p class="sub">%(sub)s</p>
  <div class="nb"><div class="bar">%(site)s · %(nbtitle)s</div>%(cells)s</div>
</div>
<div class="popup"><iframe src="popup-demo.html?%(query)s"></iframe></div>
</body></html>"""

TILE = """<!DOCTYPE html><html><head><meta charset="utf-8"><style>
body { margin: 0; width: %(w)dpx; height: %(h)dpx; overflow: hidden; display: flex; align-items: center;
  justify-content: center; gap: %(gap)dpx; background: linear-gradient(135deg, #0f2236, #1d3f5e);
  font: 16px -apple-system, "Segoe UI", Roboto, sans-serif; color: #fff; }
img { width: %(icon)dpx; height: %(icon)dpx; }
h1 { margin: 0; font-size: %(big)dpx; } p { margin: 6px 0 0; font-size: %(small)dpx; color: #c9d6e2; }
</style></head><body><img src="icons/icon-128.png" alt=""><div><h1>sparkcheck</h1>
<p>Faster, safer PySpark.<br>Suggestions in your notebook. Runs locally.</p></div></body></html>"""

SHOTS = [
    ("screenshot-1-suggestions.png", "open=1",
     "PySpark suggestions, <em>right in your notebook</em>",
     "Finds slow and out-of-memory patterns in Jupyter, Databricks, Colab and Kaggle, and suggests a fix "
     "built from your own code."),
    ("screenshot-2-sql.png", "only=SPK026",
     "Suggestions use <em>your</em> names and columns",
     "Copy the suggested code with one click. sparkcheck only suggests; it never changes your notebook."),
    ("screenshot-3-joins.png", "only=SPK021",
     "Best practices from <em>High Performance Spark</em>",
     "Joins without an equality key, aggregating after joins, per-record setup, unbounded lists and more."),
]


def find_chrome() -> str:
    for c in CHROME_CANDIDATES:
        path = shutil.which(c) or (c if Path(c).exists() else None)
        if path:
            return path
    raise SystemExit("Chrome or Chromium not found")


def capture(chrome: str, url: str, out: Path, w: int, h: int) -> None:
    with tempfile.TemporaryDirectory() as profile:
        subprocess.run([chrome, "--headless=new", f"--user-data-dir={profile}", "--hide-scrollbars",
                        "--disable-gpu", "--no-first-run", "--force-device-scale-factor=1",
                        f"--window-size={w},{h}", "--virtual-time-budget=40000", f"--screenshot={out}", url],
                       check=True, capture_output=True, timeout=180)
    print("wrote", out.relative_to(ROOT))


def main(serve: bool = False) -> None:
    if not (BUILT / "popup.html").exists():
        raise SystemExit("Build the extension first: python scripts/build.py browser")
    demo = json.loads((ROOT / "store" / "assets" / "demo_cells.json").read_text())
    chrome = find_chrome()
    with tempfile.TemporaryDirectory() as tmp:
        site = Path(tmp) / "site"
        shutil.copytree(BUILT, site)
        popup = (site / "popup.html").read_text()
        stub = STUB % {"demo": json.dumps(demo).replace("</", "<\\/")}
        (site / "popup-demo.html").write_text(popup.replace('<script src="pyodide/pyodide.js">',
                                                            stub + '<script src="pyodide/pyodide.js">', 1))
        cells = "".join(f'<div class="cell"><span class="n">[{i}]</span><pre>{html.escape(c)}</pre></div>'
                        for i, c in enumerate(demo["cells"], 1))
        for name, query, title, sub in SHOTS:
            (site / f"{name}.html").write_text(FRAME % {
                "w": 1280, "h": 800, "title": title, "sub": sub, "site": demo["site"],
                "nbtitle": demo["title"], "cells": cells, "query": query})
        (site / "tile-small.html").write_text(TILE % {"w": 440, "h": 280, "gap": 18, "icon": 84, "big": 34, "small": 14})
        (site / "tile-marquee.html").write_text(TILE % {"w": 1400, "h": 560, "gap": 48, "icon": 200, "big": 72,
                                                        "small": 28})

        handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site))
        handler.log_message = lambda *a, **k: None
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        if serve:  # debugging: keep the demo pages up
            print(base + "/" + SHOTS[0][0] + ".html", flush=True)
            threading.Event().wait()
        try:
            ASSETS.mkdir(parents=True, exist_ok=True)
            for name, *_ in SHOTS:
                capture(chrome, f"{base}/{name}.html", ASSETS / name, 1280, 800)
            capture(chrome, f"{base}/tile-small.html", ASSETS / "promo-small-440x280.png", 440, 280)
            capture(chrome, f"{base}/tile-marquee.html", ASSETS / "promo-marquee-1400x560.png", 1400, 560)
        finally:
            server.shutdown()


if __name__ == "__main__":
    sys.exit(main(serve="--serve" in sys.argv))
