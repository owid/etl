"""Dataset-mode audit of entity selections with no data: the staging pass and the production grading of this skill,
as a script.

    .venv/bin/python .claude/skills/check-empty-entities/scripts/audit_entities.py \
        --branch <staging branch> --refs <references.json> [--excluded <.excluded_countries.json>] --out <report.md>

`--refs` is the `find-chart-references` sweep (`--dataset-id <id> --transitive --json`); `/update-dataset`'s
`staging verify` stage writes it to `workbench/<short_name>/references.json`. For every config-bearing surface (charts,
MDim views, explorer views, narrative charts through their merged config) it checks the selection against the
entities with data in the surface's y-variables, from the staging indicators API: every dead pin is a finding;
a y-variable with no entity at all is a finding on any chart type; scatters and Marimekko (by shape: an `x` dimension
counts) and map-only charts (`chartTypes: []` with a map tab) are skipped; a set `map.columnSlug` must name one of the
chart's variables. Article references are checked by their `country=` entities (`~`-separated, legacy `+`, ISO codes
resolved through `entities`, `$` placeholders skipped). Chart findings are then graded against production (the live
chart's config and the production API): a pin that had data there is a regression, one that didn't is pre-existing,
and a chart with no live config has no baseline. Each dead entity gets a replacement candidate only when one passes
the gates (data in that chart's own variables, not already selected), and none when the entity is in
`--excluded` (it can never have data). A failed metadata fetch is a coverage caveat, never a finding.

Left to judgment (the rest of SKILL.md): rename or drop (scheme mismatches, a target already pinned), keeping
`selectedEntityColors` in step, grading MDim, explorer, narrative and article findings, and every fix.
"""

from __future__ import annotations

import argparse
import difflib
import json
import sys
from pathlib import Path
from urllib.parse import parse_qs

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / ".claude/skills/find-chart-references/scripts"))

from indicator_availability import PRODUCTION, Availability  # noqa: E402
from sweep_configs import (  # noqa: E402
    ARTICLE_SURFACES,
    load_configs,
    load_mdim_views,
    map_ids,
    ref_key,
    subject_variables,
    y_ids,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--branch", required=True, help="the staging branch whose DB and indicators API to read")
    parser.add_argument("--refs", required=True, type=Path, help="find-chart-references --json output")
    parser.add_argument("--excluded", type=Path, help="the dataset's .excluded_countries.json")
    parser.add_argument("--out", required=True, type=Path, help="Markdown report; the JSON goes next to it")
    args = parser.parse_args(argv)

    from etl.config import OWIDEnv

    env = OWIDEnv.from_staging(args.branch)
    refs = json.loads(args.refs.read_text())
    excluded = set(json.loads(args.excluded.read_text())) if args.excluded and args.excluded.exists() else set()
    staging = Availability(env.indicators_url)
    caveats: list[str] = []
    configs = load_configs(env, refs, caveats)
    subjects = subject_variables(refs, configs, load_mdim_views(env, refs), caveats)
    staging.fetch(
        {v for cfg, _ in configs.values() for v in y_ids(cfg) + map_ids(cfg)}
        | {v for ids in subjects.values() for v in ids}
    )

    findings = []
    for (surface, surface_id), (cfg, name) in configs.items():
        findings += check_config(surface, surface_id, name, cfg, staging, excluded)
    codes, names = entity_registry(env)
    for ref in refs:
        if (
            ref["surface"] in ARTICLE_SURFACES
            and ref.get("published", True)
            and "country=" in (ref.get("query_string") or "")
        ):
            findings += check_article(ref, subjects, staging, codes, names)
        if ref["surface"] == "explorer" and not ref.get("config_id"):
            caveats.append(
                f"explorer {ref['where']}: registered on the explorer but no view config names it (unchecked)"
            )
    grade_against_production(findings)
    caveats += [f"metadata fetch failed for variable {v}: its surfaces weren't checked" for v in staging.failed()]
    caveats.append("legacy CSV-backed explorers (data://explorers/...) aren't in any DB table: check them by hand")

    checked = coverage_counts(configs, refs)
    report = render(findings, caveats, env, checked)
    args.out.write_text(report + "\n")
    args.out.with_suffix(".json").write_text(
        json.dumps({"findings": findings, "caveats": caveats, "checked": checked}, indent=1, default=sorted) + "\n"
    )
    print(report)
    return 0


def coverage_counts(configs: dict, refs: list[dict]) -> dict[str, int]:
    """How much the audit looked at, so "nothing found" can be told from "nothing checked"."""
    counts: dict[str, int] = {}
    for (surface, _), (cfg, _) in configs.items():
        counts[surface] = counts.get(surface, 0) + 1
        counts["pinned entities"] = counts.get("pinned entities", 0) + len(cfg.get("selectedEntityNames") or [])
    links = [r for r in refs if r["surface"] in ARTICLE_SURFACES and "country=" in (r.get("query_string") or "")]
    counts["article links with country="] = len(links)
    return counts


def is_scatter_like(cfg: dict) -> bool:
    """Scatters and Marimekko plot every entity; a chart with an `x` dimension renders as a scatter whatever its type."""
    types = cfg.get("chartTypes", ["LineChart"])
    has_x = any(d.get("property") == "x" for d in cfg.get("dimensions") or [])
    return has_x or bool(types and types[0] in ("ScatterPlot", "Marimekko"))


def check_config(surface, surface_id, name, cfg, availability, excluded: set[str]) -> list[dict]:
    found = []
    ys = y_ids(cfg)
    base = {"surface": surface, "id": surface_id, "name": name, "y": ys}
    if cfg.get("hasMapTab"):
        slug = (cfg.get("map") or {}).get("columnSlug")
        dims = {str(d.get("variableId")) for d in cfg.get("dimensions") or []}
        if slug is not None and str(slug) not in dims:
            found.append({**base, "kind": "map columnSlug outside the chart", "dead": [str(slug)]})
    indicators = [availability.get(v) for v in ys]
    if any(i is None for i in indicators):
        return found  # unknown availability: reported as a caveat, never graded
    empty = [v for v, i in zip(ys, indicators) if not i.entities]
    if empty:
        found.append({**base, "kind": "indicator with no entity", "dead": [str(v) for v in empty]})
    if is_scatter_like(cfg) or (cfg.get("chartTypes") == [] and cfg.get("hasMapTab")):
        return found
    available = set().union(*(i.entities for i in indicators)) if indicators else set()
    selection = cfg.get("selectedEntityNames") or []
    dead = [e for e in selection if e not in available]
    if dead:
        found.append(
            {**base, "kind": "dead selection" if len(dead) < len(selection) else "empty view", "dead": dead,
             "suggestions": suggestions(dead, selection, available, excluded)}
        )  # fmt: skip
    return found


def suggestions(dead: list[str], selection: list[str], available: set[str], excluded: set[str]) -> dict[str, str]:
    """A candidate replacement per dead entity, only when it passes the gates: it has data in this chart's own
    variables and isn't already selected. Similarity picks candidates, it never validates them (Nigeria vs Niger)."""
    found = {}
    for entity in dead:
        if entity in excluded:
            found[entity] = "(drop: in the excluded-countries file, it can never have data)"
            continue
        pool = sorted(available - set(selection))
        match = difflib.get_close_matches(entity, pool, n=1, cutoff=0.75)
        if match:
            found[entity] = match[0]
    return found


def entity_registry(env) -> tuple[dict[str, str], set[str]]:
    """Every entity's code -> name, and every name, from `entities`: a token is resolved against the registry first,
    so a multi-word name with no data stays one dead entity instead of splitting into fragments that happen to exist."""
    df = env.read_sql("SELECT code, name FROM entities")
    codes = {code: name for code, name in zip(df["code"], df["name"]) if code}
    return codes, set(df["name"].dropna())


def country_tokens(query_string: str) -> list[str]:
    """The entities of a `country=` value: `~`-separated (legacy URLs use `+`, which parse_qs reads as spaces, so a
    chunk with spaces is matched whole first by the caller); template placeholders skipped."""
    values = parse_qs(query_string.lstrip("?")).get("country") or []
    tokens = []
    for value in values:
        tokens += [t for t in value.split("~") if t and not t.startswith("$")]
    return tokens


def resolve_tokens(
    tokens: list[str], available: set[str], codes: dict[str, str], names: set[str] = frozenset()
) -> list[tuple[str, str | None]]:
    """(token, entity or None when it has no data). A token is a code or a name from the registry (or with data)
    whole; only a chunk neither is (a legacy `+`-joined run, which parse_qs reads as spaces) is split, greedily, into
    the longest known names or codes."""
    known = names | available
    resolved = []
    for token in tokens:
        name = codes.get(token, token)
        if name in known or " " not in name:
            resolved.append((token, name if name in available else None))
            continue
        words, i = name.split(" "), 0
        while i < len(words):
            for j in range(len(words), i, -1):
                candidate = " ".join(words[i:j])
                entity = codes.get(candidate, candidate)  # a word can be a code (`USA+GBR`)
                if entity in known or j == i + 1:
                    resolved.append((candidate, entity if entity in available else None))
                    i = j
                    break
    return resolved


def check_article(ref: dict, subjects: dict, availability, codes: dict[str, str], names: set[str]) -> list[dict]:
    ids = subjects.get(ref_key(ref), [])
    indicators = [availability.get(v) for v in ids]
    if not ids or any(i is None for i in indicators):
        return []
    available = set().union(*(i.entities for i in indicators))
    resolved = resolve_tokens(country_tokens(ref["query_string"]), available, codes, names)
    dead = [token for token, entity in resolved if entity is None]
    if not dead:
        return []
    return [
        {"surface": ref["surface"], "id": ref.get("surface_id"), "name": ref["where"], "y": ids,
         "kind": "article link opens empty" if len(dead) == len(resolved) else "article link loses entities",
         "dead": dead, "text": ref.get("text") or "", "query_string": ref["query_string"]}
    ]  # fmt: skip


def grade_against_production(findings: list[dict]) -> None:
    """Chart findings against the live chart: a dead pin that had data on production is a regression."""
    from etl.http import session

    production = Availability(PRODUCTION)
    for f in findings:
        if f["surface"] != "chart" or f["kind"] not in ("dead selection", "empty view"):
            f["grade"] = "not graded against production"
            continue
        try:
            response = session.get(f"https://ourworldindata.org/grapher/{f['name']}.config.json", timeout=60)
        except Exception:
            response = None
        if response is None or not response.ok:
            f["grade"] = "no production baseline (draft, unpublished or renamed)"
            continue
        live = response.json()
        indicators = [production.get(v) for v in y_ids(live)]
        if any(i is None for i in indicators):
            f["grade"] = "not graded: a production metadata fetch failed"
            continue
        had_data = set().union(*(i.entities for i in indicators)) if indicators else set()
        regressions = [e for e in f["dead"] if e in had_data]
        f["grade"] = "regression" if regressions else "pre-existing"
        f["regressions"] = regressions


def render(findings: list[dict], caveats: list[str], env, checked: dict[str, int] | None = None) -> str:
    """Findings by grade. Views of one MDim or explorer that lose the same entities (one selection applied to every
    view) collapse into one row with their count and an example view."""
    lines = ["# Empty entities", ""]
    if checked is not None:
        lines += ["Checked: " + (", ".join(f"{name}: {n}" for name, n in checked.items()) or "nothing") + ".", ""]
    groups = [
        ("Regressions (fix before merge)", [f for f in findings if f.get("grade") == "regression"]),
        ("Pre-existing gaps (still need fixing)", [f for f in findings if f.get("grade") == "pre-existing"]),
        (
            "Not graded against production",
            [f for f in findings if f.get("grade") not in ("regression", "pre-existing")],
        ),
    ]
    if not findings:
        lines.append("No dead selection, empty indicator or dead article entity on the surfaces checked.")
    for title, rows in groups:
        if not rows:
            continue
        lines += [
            "",
            f"## {title} ({len(rows)})",
            "",
            "| Surface | Where | Finding | Dead | Candidates | Grade |",
            "|---|---|---|---|---|---|",
        ]
        for f, count in collapse(rows):
            where = f"[{f['name']}]({env.chart_site(f['name'])})" if f["surface"] == "chart" else str(f["name"])
            if count > 1:
                where = f"{str(f['name']).split(':')[0]}: {count} views (e.g. `{str(f['name']).split(':', 1)[-1]}`)"
            candidates = "; ".join(f"{k} -> {v}" for k, v in (f.get("suggestions") or {}).items())
            lines.append(
                f"| {f['surface']} | {where} | {f['kind']} | {', '.join(map(str, f['dead']))} | {candidates} | {f.get('grade', '')} |"
            )
    if caveats:
        lines += ["", "## Coverage caveats", ""] + [f"- {c}" for c in caveats]
    return "\n".join(lines)


def collapse(rows: list[dict]) -> list[tuple[dict, int]]:
    groups: dict[tuple, list[dict]] = {}
    for f in rows:
        owner = (
            str(f["name"]).split(":")[0] if f["surface"] in ("mdim view", "explorer view") else (f["surface"], f["id"])
        )
        groups.setdefault((f["surface"], owner, f["kind"], tuple(map(str, f["dead"])), f.get("grade")), []).append(f)
    return [(members[0], len(members)) for members in groups.values()]


if __name__ == "__main__":
    sys.exit(main())
