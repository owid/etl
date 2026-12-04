"""Open each reference's old explorer link and its new multidim link in a browser, and compare what they show.

A reference's new URL is built from what `scan_references.py` reads in the old one. This checks the result the
way a reader sees it: the old link on the live explorer (which may misread it and fall back to its default
view) against the new link on the multidim, by the chart title. `link_repairs_report.py` lists the references
whose two titles differ as dead links. Writes `<review>/render_check.json`.

Usage:
    check_link_landings.py --review ai/<slug>-review --multidim-url https://ourworldindata.org/grapher/<slug>
    # unpublished multidim: --multidim-url http://staging-site-<branch>/admin/grapher/<catalogPath url-encoded>
"""

import argparse
import glob
import json
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import sync_playwright

CHROMIUM_GLOB = "~/.cache/ms-playwright/chromium-*/chrome-linux64/chrome"
TITLE_JS = "() => document.querySelector('.GrapherComponent .HeaderHTML h1').innerText.replace(/\\s+/g, ' ').trim()"


def main(review: Path, multidim_url: str) -> None:
    refs = json.loads((review / "references_full.json").read_text())["references"]
    exe = sorted(glob.glob(str(Path(CHROMIUM_GLOB).expanduser())))
    seen: dict[str, dict] = {}
    out = []
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=exe[-1] if exe else None)
        page = browser.new_page(viewport={"width": 1280, "height": 900})

        def title(url: str) -> dict:
            if url not in seen:
                try:
                    page.goto(url, wait_until="load", timeout=120_000)
                    page.wait_for_selector(".GrapherComponent .HeaderHTML h1", timeout=60_000)
                    page.wait_for_timeout(2000)
                    seen[url] = {"title": page.evaluate(TITLE_JS), "final_url": page.url}
                except Exception as e:  # a code reference to localhost, a placeholder host, ...
                    seen[url] = {"title": None, "error": str(e).splitlines()[0][:200], "final_url": page.url}
            return seen[url]

        for r in refs:
            old, new = r["old_url"], r.get("new_url") or ""
            if "/grapher/" not in new or r["surface"].startswith("Repo:"):
                continue
            old = "https://ourworldindata.org" + old if old.startswith("/") else old
            query = urlparse(new).query
            new_rendered = multidim_url + (("&" if "?" in multidim_url else "?") + query if query else "")
            o, n = title(old), title(new_rendered)
            out.append({"where": r["where"], "old_url": r["old_url"], "new_url": new, "rendered_new": new_rendered,
                        "old_title": o["title"], "new_title": n["title"], "old_final": o["final_url"],
                        "error": o.get("error") or n.get("error")})
            print(f"{'same' if o['title'] == n['title'] else 'DIFF'} | {r['where'][:50]:50} | {o['title']} || {n['title']}", flush=True)
        browser.close()
    (review / "render_check.json").write_text(json.dumps(out, indent=1, ensure_ascii=False))
    print(f"{sum(x['old_title'] == x['new_title'] for x in out)} of {len(out)} show the same title -> {review / 'render_check.json'}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--review", type=Path, required=True)
    ap.add_argument("--multidim-url", required=True, help="the multidim's page; the new link's query is appended")
    a = ap.parse_args()
    main(a.review, a.multidim_url)
