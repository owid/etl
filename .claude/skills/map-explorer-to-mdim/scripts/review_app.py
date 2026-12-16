"""Local app for reviewing explorer migrations, with the explorer and the multidim as live iframes.

Serves every review folder under `--root` (default `ai/`) that `build_review_page.py` has set up
(a `<slug>-review/` with `review.json` and `eval.json`): `/` lists them, `/<slug>/` is one
migration's page with both sides embedded live. Pages are rebuilt on every request, so re-running
`compare_views.py`, `scan_references.py` or `build_review_page.py` shows up on reload.

Live iframes need a page served over http (an https page can't frame the http staging server) and
the staging server reachable from the browser (Tailscale). Binds to localhost only.

Usage:
    .venv/bin/python .claude/skills/map-explorer-to-mdim/scripts/review_app.py [--port 8771] [--root ai]
"""

import argparse
import html
import importlib
import json
import mimetypes
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

sys.path.insert(0, str(Path(__file__).parent))
import build_review_page  # noqa: E402


def reviews(root: Path) -> dict[str, Path]:
    return {
        d.name.removesuffix("-review"): d
        for d in sorted(root.glob("*-review"))
        if (d / "review.json").exists() and (d / "eval.json").exists()
    }


# What each review stage means for the explorer, in the order a migration goes through them.
STATUS = {
    "review": ("In review", "Multidim on staging; checking it against the explorer."),
    "links": ("Cut-over: links", "Merged; swapping the links that lose their view on redirect."),
    "redirects": ("Cut-over: redirects", "Links swapped; redirect JSON ready to paste."),
    "retire": ("Migrated", "Redirects live, explorer unpublished and retired."),
}

# Statuses for explorers in migration_status.json's "in_progress" (no review folder yet): label, hint, sort key.
PENDING = {
    "awaiting-review": ("Awaiting review", "Ported or scoped in a PR or issue; waiting for its reviewer.", -3),
    "porting": ("Porting", "Being ported in a PR; no review page yet.", -2),
    "queued": ("Queued", "Not started yet.", -1),
}


def hub(root: Path) -> str:
    # Optional overrides: explorers on hold, and migrations done before review folders existed.
    status_file = root / "migration_status.json"
    status = json.loads(status_file.read_text()) if status_file.exists() else {}
    on_hold = status.get("on_hold", {})
    rows = []
    for slug, d in reviews(root).items():
        ev = json.loads((d / "eval.json").read_text())
        cfg = json.loads((d / "review.json").read_text())
        pairs = ev["pairs"]
        # A view matches when every difference readers could see is explained in the review's notes.
        notes = json.loads(Path(cfg["notes"]).read_text()) if cfg.get("notes") else {}
        build_review_page.classify(pairs, notes)
        same = sum(1 for p in pairs if p["verdict"] != "differs")
        stage = cfg["stage"]
        label, hint = STATUS.get(stage, (stage, ""))
        note = ""
        if slug in on_hold:
            stage, label, hint = "hold", "On hold", on_hold[slug]["reason"]
            link = on_hold[slug].get("link")
            note = f"<div class='note'>{html.escape(hint)}" + (f" <a href='{html.escape(link)}'>Thread</a>" if link else "") + "</div>"
        rows.append(
            (
                -4 if stage == "hold" else (list(STATUS).index(stage) if stage in STATUS else -1),
                slug,
                f"<tr class='{html.escape(stage)}'><td><a href='/{html.escape(slug)}/'>{html.escape(slug)}</a>{note}</td>"
                f"<td><span class='badge' title='{html.escape(hint)}'>{html.escape(label)}</span></td><td>{len(pairs)}</td>"
                f"<td>{same} / {len(pairs)}</td><td>{html.escape(cfg['payload_env'])}</td></tr>",
            )
        )
    for m in status.get("in_progress", []):
        # An explorer not yet in review shows here until its review folder exists.
        if m["slug"] in reviews(root):
            continue
        prs = ", ".join(f"<a href='https://github.com/owid/etl/pull/{n}'>#{n}</a>" for n in m.get("prs", []))
        kind = m.get("status", "porting")
        label, hint, order = PENDING[kind]
        rows.append(
            (
                order,
                m["slug"],
                f"<tr class='{kind}'><td>{html.escape(m['slug'])}<div class='note'>{html.escape(m.get('note', ''))} {prs}</div></td>"
                f"<td><span class='badge' title='{html.escape(hint)}'>{html.escape(label)}</span></td>"
                f"<td>{m.get('views') or '—'}</td><td>—</td><td>—</td></tr>",
            )
        )
    for m in status.get("migrated_without_review", []):
        prs = ", ".join(f"<a href='https://github.com/owid/etl/pull/{n}'>#{n}</a>" for n in m.get("prs", []))
        name = f"<a href='{html.escape(m['url'])}'>{html.escape(m['slug'])}</a>" if m.get("url") else html.escape(m["slug"])
        rows.append(
            (
                len(STATUS),
                m["slug"],
                f"<tr class='retire'><td>{name}<div class='note'>Migrated before review pages existed: {prs}</div></td>"
                f"<td><span class='badge' title='{html.escape(STATUS['retire'][1])}'>Migrated</span></td>"
                f"<td>{m.get('views') or '—'}</td><td>—</td><td>—</td></tr>",
            )
        )
    # Work in progress first (earliest stage first), migrated explorers last.
    body = "".join(r for _, _, r in sorted(rows)) or "<tr><td colspan=5>No review folders yet: run build_review_page.py.</td></tr>"
    done = sum(1 for _, _, r in rows if "class='retire'" in r)
    return f"""<!doctype html><meta charset="utf-8"><title>Explorer migration reviews</title>
<style>body{{font:15px system-ui,sans-serif;margin:32px;color:#18202b;background:#f5f6f8}}
table{{border-collapse:collapse;background:#fff}}td,th{{padding:8px 14px;border-bottom:1px solid #dfe3e8;text-align:left}}
th{{font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:#5d6775}}a{{color:#2457a6}}
.badge{{display:inline-block;padding:2px 9px;border-radius:999px;font-size:12px;font-weight:600;background:#e6ebf2;color:#3a4656}}
tr.links .badge,tr.redirects .badge{{background:#fdf0d5;color:#8a5a00}}
tr.retire{{background:#eef8f0}}tr.retire .badge{{background:#2e7d4f;color:#fff}}tr.retire a{{color:#1f6b40}}
p.sum{{color:#5d6775}}.note{{font-size:12px;color:#5d6775;max-width:46em;margin-top:3px}}
tr.hold .badge{{background:#f6dede;color:#8f2d2d}}tr.porting .badge{{background:#e3eefc;color:#1d4f91}}tr.awaiting-review .badge{{background:#efe6fb;color:#5b2d91}}tr.queued .badge{{background:#eef0f3;color:#6b7480}}</style>
<h1>Explorer migration reviews</h1>
<p class="sum">{done} of {len(rows)} migrated. Hover a status for what it means.</p>
<table><tr><th>Explorer</th><th>Status</th><th>Views</th><th>Match on what readers see (differences explained)</th><th>Redirect JSON built on</th></tr>{body}</table>"""


def make_handler(root: Path):
    class Handler(BaseHTTPRequestHandler):
        def send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # noqa: N802
            parts = [p for p in unquote(urlsplit(self.path).path).split("/") if p]
            found = reviews(root)
            try:
                if not parts:
                    return self.send(200, hub(root).encode(), "text/html; charset=utf-8")
                if parts[0] not in found:
                    return self.send(404, b"Unknown review", "text/plain")
                d = found[parts[0]]
                if len(parts) == 1:
                    if not self.path.endswith("/"):
                        self.send_response(301)
                        self.send_header("Location", f"/{parts[0]}/")
                        return self.end_headers()
                    page = "<!doctype html><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
                    # Reload the builder too, so edits to its template show without a restart.
                    importlib.reload(build_review_page)
                    body = page + build_review_page.render_page(d, live=True)
                    return self.send(200, body.encode(), "text/html; charset=utf-8")
                f = (d / "/".join(parts[1:])).resolve()
                if d.resolve() not in f.parents or not f.is_file():
                    return self.send(404, b"Not found", "text/plain")
                return self.send(200, f.read_bytes(), mimetypes.guess_type(f.name)[0] or "application/octet-stream")
            except Exception as e:  # show the error in the browser rather than a dropped connection
                return self.send(500, f"{type(e).__name__}: {e}".encode(), "text/plain")

        def log_message(self, *args):
            pass

    return Handler


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--port", type=int, default=8771)
    ap.add_argument("--root", type=Path, default=Path("ai"))
    a = ap.parse_args()
    # Take the next free port if this one is busy (another local server may hold it).
    for port in range(a.port, a.port + 20):
        try:
            srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(a.root))
            break
        except OSError:
            continue
    else:
        raise SystemExit(f"No free port in {a.port}-{a.port + 19}")
    print(f"Reviews: http://localhost:{port}/  ({', '.join(reviews(a.root)) or 'none yet'})")
    srv.serve_forever()
