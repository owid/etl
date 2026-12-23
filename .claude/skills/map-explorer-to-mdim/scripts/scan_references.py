"""Find every place that names an explorer's URL, with its replacement URL and where to edit it.

Wider than `audit_references.py`, which reads the gdoc link index: this
scans every text and JSON column of the production DB for `/explorers/<slug>` (except history,
analytics and the explorer's own bookkeeping, listed in the output), and greps the ETL repo and
owid-grapher's `origin/master`. Each hit gets its surface, how the URL is used there (embed,
card, link), an edit link, and the URL it should become, resolved with the same rules the
redirects use (`redirect_rules.py`). Read-only.

Writes `<out>/references_full.json`; `build_review_page.py` renders it.

Usage:
    .venv/bin/python .claude/skills/map-explorer-to-mdim/scripts/scan_references.py \
        --mapping-dir ai/<slug>-mdim-mapping --prod-env-file <prod creds> --out ai/<slug>-review \
        [--grapher-repo ~/repos/owid-grapher]
"""

import argparse
import csv
import html
import json
import re
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from etl.config import OWIDEnv
from etl.paths import BASE_DIR

sys.path.insert(0, str(BASE_DIR / ".claude/skills/map-explorer-to-mdim/scripts"))
from redirect_rules import build_source_rules, choice_values, resolve_explorer_url  # noqa: E402

sys.path.insert(0, str(BASE_DIR / ".claude/skills/find-chart-references/scripts"))
from reference_report import embed_url  # noqa: E402

SITE = "https://ourworldindata.org"
ADMIN = "https://admin.owid.io/admin"
# History, analytics and the explorer's own bookkeeping: an old revision or a pageview row is not a
# reference anyone has to edit. `redirects` and `featured_metrics` are scanned (they do need edits).
SKIP_TABLES = {
    "chart_revisions",
    "jobs",
    "migrations",
    "users",
    "sessions",
    "explorer_views",
    "explorer_view_dimensions",
    "explorer_variables",
    "multi_dim_redirects",
    "chart_diff_conflicts",
    "chart_diff_approvals",
}
SKIP_PREFIXES = ("analytics_", "archived_")
TEXT_TYPES = ("text", "mediumtext", "longtext", "tinytext", "json", "varchar")


def url_pattern(slug: str) -> re.Pattern:
    # Stop at the slug's end so `/explorers/<slug>` doesn't match `/explorers/<slug>-and-more`. A query value
    # can hold a balanced pair of parentheses (`Gas=All GHGs (CO₂eq)` in an old link), so keep those; an unmatched `)`
    # still ends the URL, as in a markdown link `[text](url)`.
    char = r"[^\s\"'<>()\[\]\\]"
    return re.compile(
        r"(?:https?://[^\s\"'<>()\[\]]*)?/explorers/" + re.escape(slug) + rf"(?![\w-])(?:{char}|\({char}*\))*"
    )


def plain_text(node) -> str:
    """The text a reader sees in a gdoc node (spans, children, values), joined."""
    if isinstance(node, dict):
        if "text" in node and isinstance(node["text"], str):
            return node["text"]
        return "".join(plain_text(node.get(k)) for k in ("children", "value", "text") if k in node)
    if isinstance(node, list):
        return "".join(plain_text(v) for v in node)
    return ""


def gdoc_uses(content: dict, pat: re.Pattern) -> list[dict]:
    """Every URL in a gdoc's content: how it's used, and text to search for in the doc.

    A link in a doc shows only its text, so `link_text` is what to search for: the linked words
    for a text link, the title for a card. `context` is the text just before it (for an embed, the
    end of the paragraph above it), to tell repeated link texts apart.
    """
    found = []
    last_text = ""

    def walk(node, kind):
        nonlocal last_text
        if isinstance(node, dict):
            kind = node.get("type") or node.get("spanType") or kind
            url = node.get("url")
            if isinstance(url, str) and pat.search(url):
                if node.get("spanType") == "span-link":
                    link_text = plain_text(node.get("children"))
                else:
                    link_text = node.get("title") or ""
                for m in pat.finditer(url):
                    found.append(
                        {"url": m.group(0), "how": kind or "text", "link_text": link_text, "context": last_text[-90:]}
                    )
            if node.get("type") == "text" and "value" in node:
                # Walk the spans one by one so a link's context is the text right before it.
                for span in node["value"]:
                    walk(span, kind)
                    last_text = (last_text + plain_text(span))[-300:]
                return
            for k, v in node.items():
                if k != "url":
                    walk(v, kind)
        elif isinstance(node, list):
            for v in node:
                walk(v, kind)
        elif isinstance(node, str):
            for m in pat.finditer(node):
                found.append({"url": m.group(0), "how": kind or "text", "link_text": "", "context": last_text[-90:]})

    walk(content, None)
    return found


def unwrap(url: str) -> str:
    """The real target of a link pasted from Google's redirect wrapper (`google.com/url?q=<url>&sa=...`).

    Docs keep these when text is copied from a Google search or another doc. Resolving the wrapper
    itself would read Google's params (`q`, `sa`, `usg`) as explorer params.
    """
    parts = urlsplit(url)
    if parts.netloc.endswith("google.com") and parts.path == "/url":
        target = dict(parse_qsl(parts.query)).get("q")
        if target:
            return target
    return url


def breaks_on_redirect(how: str) -> bool:
    # Pages resolve embeds and cards by the explorer's slug alone, so once the redirect is live they
    # show the MDIM's default view instead of the one the author picked.
    return how in {"chart", "prominent-link", "all-charts", "key-indicator", "explorer-tiles"}


def explorer_default_view(prod: OWIDEnv, slug: str, dim_names: list[str]) -> dict[str, str]:
    """The explorer's default choices: the first `graphers` row with `defaultView` true.

    The explorer fills a choice a link leaves out (or names wrong) from this view before falling
    back to the first available choice. An explorer without one has no defaults.
    """
    tsv = prod.read_sql("SELECT tsv FROM explorers WHERE slug = %(s)s", params={"s": slug}).tsv[0]
    lines = tsv.splitlines()
    start = next((n for n, line in enumerate(lines) if line.startswith("graphers")), None)
    if start is None:
        return {}
    header = lines[start + 1].split("\t")
    for line in lines[start + 2 :]:
        if not line.startswith("\t"):
            break
        row = dict(zip(header, line.split("\t")))
        if row.get("defaultView", "").strip().lower() == "true":
            # Columns are named "<dimension> <control>", e.g. "Metric Dropdown".
            return {d: row[col] for d in dim_names for col in header if col.rsplit(" ", 1)[0] == d and col in row}
    return {}


def main(mapping_dir: Path, prod_env_file: str, out: Path, grapher_repo: Path | None) -> None:
    mapping = json.loads((mapping_dir / "mapping.json").read_text())
    slug = mapping["explorer"]["slug"]
    pat = url_pattern(slug)
    rules = build_source_rules(mapping)
    dim_names, choices = choice_values(mapping_dir)
    prod = OWIDEnv.from_env_file(prod_env_file)
    default = explorer_default_view(prod, slug, dim_names)

    def _loose(name: str) -> str:
        """A choice name lowercased, with British spellings and bracketed parts removed."""
        name = re.sub(r"\s*\([^)]*\)", "", name.lower()).replace("sulph", "sulf")
        return re.sub(r"\s+", " ", name).strip()

    def repair(q: dict) -> tuple[dict, list[str]]:
        """Fix the usual damage in old explorer links, so they can land on the view they meant.

        A value glued to the next param by a missing `&` ("…affordhideControls=false") is cut back
        to the choice it starts with; a param named after a renamed dimension ("Metric") is moved to
        the one dimension that offers its value; one that differs from a dimension name only in case
        is that dimension.
        """
        out, notes = {}, []
        for k, v in list(q.items()):
            # A `;` instead of `&` ("…ZAF;hideControls=false") glues the next param onto the value.
            if ";" in v and "=" in v.split(";", 1)[1]:
                v, rest = v.split(";", 1)
                rk, rv = rest.split("=", 1)
                out.setdefault(rk, rv)
                notes.append(f"split “{rk}={rv}” off “{k}”")
            # A dimension name in different case ("Relative to Population") is that dimension. The
            # explorer ignores such a param and shows its default, but the value is what the author
            # asked for, so it wins.
            same = [d for d in choices if d.lower() == k.lower() and d not in q]
            if k not in choices and len(same) == 1:
                notes.append(f"read “{k}” as “{same[0]}” (the explorer ignored it and showed its default)")
                k = same[0]
            if k in choices and v not in choices[k]:
                head = next((c for c in sorted(choices[k], key=len, reverse=True) if c and v.startswith(c)), None)
                # Only a value glued to the next param is cut back: "Population growth" is a choice
                # renamed to "Population growth rate", not "Population" with junk after it.
                if head and "=" in v[len(head) :]:
                    out[k] = head
                    rest = v[len(head) :]
                    if "=" in rest:
                        rk, rv = rest.split("=", 1)
                        out[rk] = rv
                    notes.append(f"cut “{v}” to “{head}”")
                    continue
                # A renamed choice ("Protein per day" → "Grams of protein per day"): the one choice
                # whose name contains the old one.
                named = [c for c in choices[k] if c and v.lower() in c.lower()]
                if len(named) > 1:
                    named = [c for c in named if c.lower().startswith(v.lower())]
                if len(named) != 1:
                    # Compare without spelling variants and bracketed suffixes
                    # ("Sulphur dioxide (SO₂)" → "Sulfur dioxide").
                    nv = _loose(v)
                    named = [c for c in choices[k] if c and (nv in _loose(c) or _loose(c) in nv)]
                if len(named) == 1:
                    out[k] = named[0]
                    notes.append(f"renamed choice “{v}” to “{named[0]}”")
                    continue
            if k not in choices and k not in {
                "country",
                "time",
                "tab",
                "facet",
                "hideControls",
                "region",
                "yScale",
                "stackMode",
            }:
                # A true/false value says nothing about which dimension it belongs to: an old
                # checkbox ("Color by test positivity=false") would overwrite a real one.
                owners = [d for d, cs in choices.items() if v in cs and d not in q]
                if len(owners) == 1 and v.lower() not in {"true", "false"}:
                    out[owners[0]] = v
                    notes.append(f"renamed “{k}” to “{owners[0]}”")
                    continue
                if not owners and k[:1].isupper():
                    # A dimension the explorer no longer has ("Fuel"): the explorer ignores it.
                    notes.append(f"dropped “{k}”, which the explorer no longer has")
                    continue
            out.setdefault(k, v)
        return out, notes

    with open(mapping_dir / "explorer_views.csv") as f:
        rows = list(csv.reader(f))
    views = [dict(zip(dim_names, r[1:])) for r in rows[1:]]

    def fall_back(q: dict) -> tuple[dict, list[str]]:
        """Pick the view the explorer shows for a combination it doesn't have.

        Like the explorer, keep the dimensions in order and, at each one whose value the link
        leaves out or no view offers alongside the earlier ones, take the default view's value if
        a remaining view has it, else the first remaining view's value
        (`ExplorerDecisionMatrix.toConstrainedOptions`).
        """
        out, notes, pool = dict(q), [], views
        if not any(d in q for d in dim_names):
            return q, []
        for d in dim_names:
            if not pool:
                return q, []
            if d in out and any(v[d] == out[d] for v in pool):
                pool = [v for v in pool if v[d] == out[d]]
                continue
            val = default.get(d) if any(v[d] == default.get(d) for v in pool) else pool[0][d]
            if d not in out:
                if val:
                    notes.append(f"added the missing “{d}={val}” (what the explorer shows)")
            else:
                notes.append(f"“{d}={out[d]}” doesn't exist here; the explorer shows “{val}”")
            if val:
                out[d] = val
            pool = [v for v in pool if v[d] == val]
        return out, notes

    def clean(r):
        """The URL to paste in a doc: without explorer params the matched view doesn't use
        (the redirect carries them along, and the multidim ignores them)."""
        if not r.leftover_params:
            return r
        parts = urlsplit(r.url)
        q = [(k, v) for k, v in parse_qsl(parts.query) if k not in r.leftover_params]
        return replace(r, url=urlunsplit(parts._replace(query=urlencode(q))))

    def new_url(old: str) -> dict:
        old = unwrap(old)
        q = dict(parse_qsl(urlsplit(old if old.startswith("http") else SITE + old).query))
        # A stray `?` before a param ("…&?country=…") makes a key the explorer doesn't read.
        stray = [k for k in q if k.startswith("?") and k.lstrip("?") not in q]
        q = {k.lstrip("?") if k in stray else k: v for k, v in q.items()}
        res = resolve(q)
        if stray:
            res["repairs"] = [f"dropped the stray “?” in “{k}”" for k in stray] + res.get("repairs", [])
            if res["match"] == "view":
                res["match"] = "view, after repairing the old link"
        # Profile templates replace the literal `$entityCode` (and the other `$` tokens), so the
        # URL keeps them unencoded: `%24entityCode` would never become a country code.
        res["new_url"] = res["new_url"].replace("%24", "$")
        return res

    def resolve(q: dict) -> dict:
        r = clean(resolve_explorer_url(rules, q, SITE, choices, dim_names))
        # A dimension name in different case must reach `repair`, even when the redirect already
        # lands on some view without it.
        cased = any(k not in choices and k.lower() in {d.lower() for d in choices} for k in q)
        if (r.match != "view" or cased) and q:
            fixed, notes = repair(q)
            fixed, more = fall_back(fixed)
            notes += more
            r2 = clean(resolve_explorer_url(rules, fixed, SITE, choices, dim_names)) if notes else None
            if r2 and r2.match == "view":
                # The redirect still sends the broken link to the default view; the doc edit fixes it.
                return {
                    "new_url": r2.url,
                    "match": "view, after repairing the old link",
                    "repairs": notes,
                    "stale_params": r.stale_params,
                }
        return {"new_url": r.url, "match": r.match, "stale_params": r.stale_params}

    cols = prod.read_sql(
        """SELECT c.TABLE_NAME AS t, c.COLUMN_NAME AS c FROM information_schema.COLUMNS c
           JOIN information_schema.TABLES t ON t.TABLE_NAME = c.TABLE_NAME AND t.TABLE_SCHEMA = c.TABLE_SCHEMA
           WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE' AND c.DATA_TYPE IN %s""",
        params=(TEXT_TYPES,),
    )
    scanned, skipped, hits = [], sorted({t for t in cols.t if t in SKIP_TABLES or t.startswith(SKIP_PREFIXES)}), []
    like = f"%/explorers/{slug}%"
    for t, group in cols.groupby("t"):
        if t in skipped:
            continue
        for c in group.c:
            n = prod.read_sql(
                f"SELECT /*+ MAX_EXECUTION_TIME(120000) */ COUNT(*) FROM `{t}` WHERE `{c}` LIKE %s", params=(like,)
            ).iloc[0, 0]
            scanned.append(f"{t}.{c}")
            if n:
                hits.append((t, c, int(n)))
    print(f"scanned {len(scanned)} columns in {len(set(s.split('.')[0] for s in scanned))} tables; hits: {hits}")

    refs = []

    seen = set()

    def add(surface, where, edit_url, old, how, **extra):
        # One entry per place and URL: a doc keeps a copy in its markdown, a line may repeat a URL.
        key = (surface, re.sub(r":\d+$", "", where), old, how, extra.get("link_text"), extra.get("context"))
        if key in seen:
            return
        seen.add(key)
        refs.append(
            {
                "surface": surface,
                "where": where,
                "edit_url": edit_url,
                "old_url": old,
                "how": how,
                "breaks_on_redirect": breaks_on_redirect(how),
                **new_url(old),
                **extra,
            }
        )
        if how == "chart" and refs[-1]["new_url"]:
            # An article's chart block embeds the view without the MDIM's dropdowns.
            refs[-1]["new_url"] = embed_url(refs[-1]["new_url"])

    for t, c, _ in hits:
        if t == "posts_gdocs" and c == "content":
            rows = prod.read_sql(
                "SELECT id, slug, published, JSON_UNQUOTE(content->'$.type') AS type, JSON_UNQUOTE(content->'$.title') AS title,"
                " content FROM posts_gdocs WHERE content LIKE %s",
                params=(like,),
            )
            for r in rows.to_dict("records"):
                for use in gdoc_uses(json.loads(r["content"]), pat):
                    old, how = use["url"], use["how"]
                    add(
                        "Google Doc" if r["published"] else "Google Doc (unpublished draft)",
                        f"{r['slug'] or r['title']} ({r['type']})",
                        f"https://docs.google.com/document/d/{r['id']}/edit",
                        old,
                        how,
                        page_url=f"{SITE}/{r['slug']}" if r["published"] else None,
                        link_text=use["link_text"],
                        context=use["context"],
                        preview_url=f"{ADMIN}/gdocs/{r['id']}/preview",
                    )
        elif t in {"posts_gdocs", "posts_gdocs_components", "posts_gdocs_links", "posts_links"}:
            continue  # same docs as `posts_gdocs.content` / `posts.content` (copies and derived indexes)
        elif t == "posts":
            if c != "content":
                continue  # archieml, markdown and the API snapshot are copies of `content`
            rows = prod.read_sql(
                "SELECT id, slug, type, status, content FROM posts WHERE content LIKE %s", params=(like,)
            )
            # A reusable block renders only on the published explorers whose `wpBlockId` names it.
            shown_on: dict[int, list[str]] = {}
            for e in prod.read_sql(
                "SELECT slug, JSON_UNQUOTE(JSON_EXTRACT(config, '$.wpBlockId')) AS b FROM explorers "
                "WHERE isPublished = 1 AND JSON_EXTRACT(config, '$.wpBlockId') IS NOT NULL"
            ).to_dict("records"):
                shown_on.setdefault(int(e["b"]), []).append(e["slug"])
            for r in rows.to_dict("records"):
                # Legacy WordPress: posts are private copies of pages now served from gdocs.
                if r["type"] == "wp_block" and shown_on.get(r["id"]):
                    pages = ", ".join(f"/explorers/{s}" for s in shown_on[r["id"]])
                    surface, how = f"WordPress block (shown on {pages})", "link in block"
                elif r["type"] == "wp_block":
                    surface, how = "WordPress block (unused, not on the site)", "legacy copy"
                else:
                    surface, how = f"Legacy WordPress {r['type']} ({r['status']}, not on the site)", "legacy copy"
                for m in pat.finditer(r["content"] or ""):
                    add(surface, f"{r['slug']} (wp {r['id']})", None, html.unescape(m.group(0)), how)
        elif t == "chart_configs":
            rows = prod.read_sql(
                f"""SELECT cc.id, cc.slug, ch.id AS chart_id, nc.id AS narrative_id, nc.name AS narrative_name,
                           mx.multiDimId AS mdim_id, cc.`{c}` AS txt
                    FROM chart_configs cc
                    LEFT JOIN charts ch ON cc.id IN (ch.configId, ch.patchConfigId)
                    LEFT JOIN narrative_charts nc ON nc.chartConfigId = cc.id
                    LEFT JOIN multi_dim_x_chart_configs mx ON mx.chartConfigId = cc.id
                    WHERE cc.`{c}` LIKE %s""",
                params=(like,),
            )
            # Missing joins come back as NaN, which is truthy: turn them into None.
            rows = rows.astype(object).where(rows.notna(), None)
            for r in rows.to_dict("records"):
                # Narrative charts always render with `hideRelatedQuestion` (article and slideshow
                # embeds), so a link there reaches no reader; it sits in their stored full config.
                related = {q.get("url") for q in json.loads(r["txt"]).get("relatedQuestions") or []}
                for m in pat.finditer(r["txt"]):
                    if r["chart_id"]:
                        add(
                            "Chart config",
                            f"chart {int(r['chart_id'])} ({r['slug']})",
                            f"{ADMIN}/charts/{int(r['chart_id'])}/edit",
                            m.group(0),
                            "config text",
                        )
                    elif r["narrative_id"]:
                        add(
                            "Narrative chart",
                            r["narrative_name"],
                            f"{ADMIN}/narrative-charts/{int(r['narrative_id'])}/edit",
                            m.group(0),
                            "hidden related question" if m.group(0) in related else "config text",
                        )
                    elif r["mdim_id"]:
                        add(
                            "Multidim view config",
                            f"multidim {r['mdim_id']}",
                            f"{ADMIN}/multi-dims/{r['mdim_id']}",
                            m.group(0),
                            "config text",
                        )
                    else:
                        add("Chart config (unattached)", r["id"], None, m.group(0), "config text")
        elif t == "variables":
            rows = prod.read_sql(
                # An archived dataset isn't shown anywhere on the site, so its text needs no swap.
                f"""SELECT v.id, v.catalogPath, v.`{c}` AS txt FROM variables v
                    JOIN datasets d ON d.id = v.datasetId
                    WHERE v.`{c}` LIKE %s AND NOT d.isArchived""",
                params=(like,),
            )
            for r in rows.to_dict("records"):
                for m in pat.finditer(r["txt"]):
                    add(
                        "Indicator metadata (fix in ETL)",
                        f"{r['catalogPath']} · {c}",
                        f"{ADMIN}/variables/{r['id']}/",
                        m.group(0),
                        "metadata text",
                    )
        elif t == "featured_metrics":
            rows = prod.read_sql("SELECT id, url FROM featured_metrics WHERE url LIKE %s", params=(like,))
            for r in rows.to_dict("records"):
                add(
                    "Featured metric",
                    f"featured metric {r['id']}",
                    f"{ADMIN}/featured-metrics",
                    r["url"],
                    "featured metric",
                )
        elif t == "redirects":
            rows = prod.read_sql(
                "SELECT id, source, target FROM redirects WHERE source LIKE %s OR target LIKE %s", params=(like, like)
            )
            for r in rows.to_dict("records"):
                if pat.search(r["target"] or ""):
                    add(
                        "Site redirect (repoint its target)",
                        r["source"],
                        f"{ADMIN}/redirects",
                        r["target"],
                        "redirect target",
                    )
        else:
            key = "slug" if t == "explorers" else "id"
            rows = prod.read_sql(f"SELECT `{key}` AS k, `{c}` AS txt FROM `{t}` WHERE `{c}` LIKE %s", params=(like,))
            for r in rows.to_dict("records"):
                if t == "explorers" and r["k"] == slug:
                    continue
                for m in pat.finditer(str(r["txt"])):
                    add(f"DB: {t}.{c}", f"{t} {r['k']}", None, m.group(0), "text")

    # Repos: hardcoded links in ETL metadata or in the site's own code. Both are read at
    # `origin/master`, so a fix merged elsewhere shows as swapped whatever branch is checked out.
    subprocess.run(["git", "-C", str(BASE_DIR), "fetch", "-q", "origin", "master"], check=False)
    repos = {
        "etl": (
            BASE_DIR,
            ["git", "grep", "-n", "-I", f"/explorers/{slug}", "origin/master", "--", ".", ":!ai", ":!data", ":!dag/archive"],
        )
    }
    if grapher_repo:
        subprocess.run(["git", "-C", str(grapher_repo), "fetch", "-q", "origin", "master"], check=False)
        repos["owid-grapher"] = (grapher_repo, ["git", "grep", "-n", "-I", f"/explorers/{slug}", "origin/master", "--"])
    for name, (root, cmd) in repos.items():
        res = subprocess.run(cmd, cwd=root, capture_output=True, text=True)
        for line in res.stdout.splitlines():
            path, lineno, text = line.removeprefix("origin/master:").split(":", 2)
            if name == "etl" and path.startswith("etl/steps/viz/explorer/"):
                continue  # the explorer step itself, retired after the redirects
            # Grapher's ArchieML component docs and our own skills use real explorers as examples;
            # no reader sees them.
            docs = (
                "/gdocTypes/archieMLComponents/" in path
                or path.endswith(".generated.json")
                or path.startswith(".claude/")
            )
            how = "docs example" if docs else "code"
            for m in pat.finditer(text):
                add(f"Repo: {name}", f"{path}:{lineno}", None, m.group(0), how)

    out.mkdir(parents=True, exist_ok=True)
    result = {
        "explorer": slug,
        "scanned_columns": len(scanned),
        "scanned_tables": sorted({s.split(".")[0] for s in scanned}),
        "skipped_tables": skipped,
        "repos": list(repos),
        "references": refs,
    }
    (out / "references_full.json").write_text(json.dumps(result, indent=1, default=str))
    n_break = sum(r["breaks_on_redirect"] for r in refs)
    print(f"{len(refs)} reference(s), {n_break} lose their view on redirect -> {out / 'references_full.json'}")
    for r in refs:
        print(f"  [{r['surface']}] {r['where']} · {r['how']} · {r['match']}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--mapping-dir", type=Path, required=True)
    ap.add_argument("--prod-env-file", required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument(
        "--grapher-repo", type=Path, default=None, help="A local owid-grapher clone (grepped at origin/master)."
    )
    a = ap.parse_args()
    main(a.mapping_dir, a.prod_env_file, a.out, a.grapher_repo)
