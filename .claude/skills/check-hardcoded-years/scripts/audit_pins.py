"""Dataset-mode audit of hardcoded time bounds: the config pass of this skill, as a script.

    .venv/bin/python .claude/skills/check-hardcoded-years/scripts/audit_pins.py \
        --branch <staging branch> --refs <references.json> [--dataset <ns>/<version>/<short_name>] --out <report.md>

`--refs` is the `find-chart-references` sweep (`--dataset-id <id> --transitive --json`); `/update-dataset`'s
`staging verify` stage writes it to `workbench/<short_name>/references.json`. The script reads every config-bearing
surface in it (charts, MDim views, explorer views, and narrative charts through their merged config), finds the numeric
pins (`minTime`, `maxTime`, `timelineMinTime`, `timelineMaxTime`, and `map.time` / `map.startTime` only where the map
is exposed), and grades each against the indicators' latest time from the staging indicators API: the max over the
y-variables, or for map pins the map's own indicator (`map.columnSlug`, else the first y), on the chart's own axis
(a day axis counts from grapher's 2020-01-21, an indicator from its `zeroDay`). It applies the rubric's
mechanical rules: 🔴 a hiding field below the latest time, 🟡 equal to it, ℹ️ the rest; 🟡 partial for a hiding field
below the latest time but at or after the last period every y-variable reaches (the newest period is only partly
reported, so the pin may be a guard); the projection exception (a year axis whose latest time is in the future); the
single-year view (`minTime == maxTime`); and the deliberate-pin signal (the pinned year in the title, subtitle, note or
slug). It parses `time=` in article references (`a..b` ranges,
`earliest`/`latest`, ISO dates on day axes), and, with `--dataset`, scans the dataset's own `.meta.yml` files for
indicator-level pins, nested `map:` blocks included. A failed metadata fetch is a coverage caveat, never a grade.

Left to judgment (the rest of SKILL.md): the incomplete-latest-year exception (read the viz step's source before
proposing "latest"), min-side intersection checks, whether an article pin is deliberate, FAUST text that carries a
year, and every fix, which the user agrees first.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path
from urllib.parse import parse_qs

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / ".claude/skills/find-chart-references/scripts"))

from indicator_availability import Availability  # noqa: E402
from sweep_configs import (  # noqa: E402
    ARTICLE_SURFACES,
    CONFIG_SURFACES,
    load_configs,
    load_mdim_views,
    map_ids,
    ref_key,
    subject_variables,
    y_ids,
)

FIELDS = ["minTime", "maxTime", "timelineMinTime", "timelineMaxTime"]
MAP_FIELDS = ["map.time", "map.startTime"]
HIDING = {"maxTime", "timelineMaxTime", "map.time"}
PARTIAL = "🟡 partial"
PARTIAL_FIX = "none while the newest period is partial (a guard: bump it when every series reaches it); else as for 🔴"
FIX_ROUTE = {
    "chart": "chart config on staging (AdminAPI), rides Chart Diff",
    "mdim view": "the MDim YAML in etl/steps/viz/chart, then re-run the step",
    "explorer view": "the explorer config in etl/steps/viz/explorer (or the admin TSV), then re-run",
    "narrative chart": "usually deliberate; the patch via AdminAPI.update_narrative_chart, with sign-off",
    **dict.fromkeys(ARTICLE_SURFACES, "content follow-up (gdoc edit)"),
    "indicator metadata": "the .meta.yml presentation.grapher_config, then re-run with --grapher",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--branch", required=True, help="the staging branch whose DB and indicators API to read")
    parser.add_argument("--refs", required=True, type=Path, help="find-chart-references --json output")
    parser.add_argument("--dataset", help="<namespace>/<version>/<short_name>: also scan its .meta.yml files")
    parser.add_argument("--out", required=True, type=Path, help="Markdown report; the JSON goes next to it")
    args = parser.parse_args(argv)

    from etl.config import OWIDEnv

    env = OWIDEnv.from_staging(args.branch)
    refs = json.loads(args.refs.read_text())
    availability = Availability(env.indicators_url)
    findings, caveats = [], []

    configs = load_configs(env, refs, caveats)
    var_ids = {v for cfg, _ in configs.values() for v in y_ids(cfg) + map_ids(cfg)}
    subjects = subject_variables(refs, configs, load_mdim_views(env, refs), caveats)
    var_ids |= {v for ids in subjects.values() for v in ids}
    availability.fetch(var_ids)
    current_year = dt.date.today().year

    for (surface, surface_id), (cfg, slug) in configs.items():
        findings += grade_config(surface, surface_id, slug, cfg, availability, current_year)
    for ref in refs:
        if ref["surface"] in ARTICLE_SURFACES and "time=" in (ref.get("query_string") or ""):
            findings += grade_article(ref, availability, subjects, caveats)
        if ref["surface"] == "explorer" and not ref.get("config_id"):
            caveats.append(
                f"explorer {ref['where']}: the indicator is registered but no view config names it (unchecked)"
            )
    if args.dataset:
        findings += repo_pins(args.dataset, caveats)
    caveats += [f"metadata fetch failed for variable {v}: its surfaces weren't graded" for v in availability.failed()]

    report = render(findings, caveats, env)
    args.out.write_text(report + "\n")
    args.out.with_suffix(".json").write_text(json.dumps({"findings": findings, "caveats": caveats}, indent=1) + "\n")
    print(report)
    return 0


# Grapher's day zero: on a day axis a chart's minTime/maxTime count days from it, while each indicator's times count from
# its own `display.zeroDay`. Compare the two only on the chart's axis.
CHART_EPOCH = dt.date(2020, 1, 21)


def on_chart_axis(indicator) -> int | None:
    """The indicator's latest time on the chart's axis: a year, or for a day axis days since `CHART_EPOCH`."""
    if indicator is None or indicator.latest is None:
        return None
    if not indicator.zero_day:
        return indicator.latest
    return indicator.latest + (dt.date.fromisoformat(indicator.zero_day) - CHART_EPOCH).days


def as_date(days: float) -> str:
    return (CHART_EPOCH + dt.timedelta(days=int(days))).isoformat()


def pins(cfg: dict) -> list[tuple[str, float]]:
    """Numeric time pins, quoted numbers included; map pins only where the map is exposed."""
    fields = FIELDS + (MAP_FIELDS if cfg.get("hasMapTab") or cfg.get("tab") == "map" else [])
    found = []
    for path in fields:
        value = cfg
        for key in path.split("."):
            value = value.get(key) if isinstance(value, dict) else None
        if isinstance(value, str) and value not in ("earliest", "latest"):
            try:
                value = float(value)
            except ValueError:
                continue
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            found.append((path, value))
    return found


def grade(field: str, value: float, latest: int, day_axis: bool, current_year: int) -> str:
    if field in HIDING and not day_axis and latest > current_year:
        return "ℹ️ projection"  # the pin is usually the last-estimates cutoff; never propose "latest"
    if field in HIDING and value < latest:
        return "🔴"
    if field in HIDING and value == latest:
        return "🟡"
    return "ℹ️"


def grade_config(surface, surface_id, slug, cfg, availability, current_year) -> list[dict]:
    found = []
    ys = [availability.get(v) for v in y_ids(cfg)]
    known = [i for i in ys if i is not None and i.latest is not None]
    # Chart-wide pins are graded only when every y-variable is known: a failed fetch could hold the latest time.
    latest = max(on_chart_axis(i) for i in known) if known and len(known) == len(ys) else None
    # The last period every y-variable reaches: past it, the chart shows some series and not others.
    complete = min(on_chart_axis(i) for i in known) if latest is not None else None
    day_axis = any(i.zero_day for i in known)
    map_indicator = availability.get(map_ids(cfg)[0]) if map_ids(cfg) else (ys[0] if ys else None)
    if latest is None and (map_indicator is None or map_indicator.latest is None):
        return found
    text = " ".join(str(cfg.get(k) or "") for k in ("title", "subtitle", "note")) + " " + str(slug or "")
    window = dict(pins(cfg))
    for field, value in pins(cfg):
        if field.startswith("map."):
            if map_indicator is None or map_indicator.latest is None:
                continue  # the map's own indicator is unknown (a caveat), never graded on another series
            ref = on_chart_axis(map_indicator)
        else:
            ref = latest
        if ref is None:
            continue
        severity = grade(field, value, ref, day_axis, current_year)
        notes = []
        fix = FIX_ROUTE.get(surface, "")
        if severity == "🔴" and not field.startswith("map.") and complete is not None and complete <= value:
            severity, fix = PARTIAL, PARTIAL_FIX
            notes.append(
                f"the chart's indicators end at different times ({complete} to {latest}), and the pin is at or after "
                'the last one all of them reach: it may guard a partly reported period. Check before proposing "latest"'
            )
        if surface == "narrative chart":
            severity, notes = "ℹ️", ["narrative chart: a pinned period is often the point"]
        if window.get("minTime") is not None and window.get("minTime") == window.get("maxTime"):
            notes.append("single-year view (minTime == maxTime)")
            if not day_axis and ref - value >= 2 and str(int(value)) not in text:
                notes.append("snapshot 2+ years behind with no year in its text: ask whether to track the latest year")
            severity = "ℹ️" if field in ("minTime", "maxTime") else severity
        if not day_axis and str(int(value)) in text:
            notes.append("deliberate: the year is in the title, subtitle, note or slug (coupled to FAUST text)")
            if severity in ("🔴", "🟡"):
                severity = "ℹ️ coupled"
        found.append(
            {"severity": severity, "surface": surface, "id": surface_id, "slug": slug, "field": field,
             "value": value, "latest": ref, "day_axis": day_axis, "notes": notes, "fix": fix}
        )  # fmt: skip
    return found


def time_components(query_string: str) -> list[tuple[str, str]]:
    """(bound, value) for each part of `time=`: a single value is both bounds' end, `a..b` gives start and end."""
    values = parse_qs(query_string.lstrip("?")).get("time") or []
    found = []
    for value in values:
        if "$" in value:
            continue  # template placeholders in country-page embeds
        if ".." in value:
            start, end = value.split("..", 1)
            found += [("start", start), ("end", end)]
        else:
            found.append(("end", value))
    return [(bound, part) for bound, part in found if part and part not in ("earliest", "latest")]


def to_time(part: str, zero_day: str | None) -> float | None:
    """A `time=` component as a number on the indicator's axis: a year, or for a day axis the ISO date's offset."""
    if re.fullmatch(r"-?\d+", part):
        return float(part)
    if zero_day and re.fullmatch(r"\d{4}-\d{2}-\d{2}", part):
        return float((dt.date.fromisoformat(part) - dt.date.fromisoformat(zero_day)).days)
    return None


def grade_article(ref: dict, availability, subjects: dict, caveats: list[str]) -> list[dict]:
    ids = subjects.get(ref_key(ref), [])
    known = [i for i in (availability.get(v) for v in ids) if i is not None and i.latest is not None]
    if not known or len(known) < len(ids):
        # Every variable the link renders must be known: a failed fetch could hold the latest time.
        why = "whose variables aren't in the sweep's configs" if not ids else "a variable of which couldn't be fetched"
        caveats.append(
            f"article {ref['where']} pins time= on {ref['subject_type']} {ref['subject']}, {why} (unchecked)"
        )
        return []
    indicator = max(known, key=lambda i: i.latest)
    found = []
    for bound, part in time_components(ref["query_string"]):
        value = to_time(part, indicator.zero_day)
        if value is None:
            continue
        below = bound == "end" and value < indicator.latest
        severity = "🟡 article" if below else "ℹ️ article"
        found.append(
            {"severity": severity, "surface": ref["surface"], "id": ref.get("surface_id"), "slug": ref["where"],
             "field": f"time= {bound}", "value": value, "latest": indicator.latest, "day_axis": bool(indicator.zero_day),
             "notes": [f"anchor text: {ref['text']!r}" if ref.get("text") else f"context: {ref.get('context', '')}",
                       "judge it against the surrounding prose before proposing a change"],
             "fix": FIX_ROUTE.get(ref["surface"], "")}
        )  # fmt: skip
    return found


def repo_pins(dataset: str, caveats: list[str]) -> list[dict]:
    """Indicator-level pins in the dataset's own .meta.yml files: flat keys and nested `map:` blocks."""
    import yaml

    namespace, version, short_name = dataset.split("/")
    found = []
    for path in sorted(ROOT.glob(f"etl/steps/data/*/{namespace}/{version}/{short_name}*.meta.yml")):
        try:
            data = yaml.safe_load(path.read_text()) or {}
        except yaml.YAMLError:
            caveats.append(f"{path.relative_to(ROOT)} doesn't parse (Jinja?): inspect its map: and time keys by hand")
            continue
        for trail, field, value in walk_pins(data):
            found.append(
                {"severity": "ℹ️ metadata", "surface": "indicator metadata", "id": str(path.relative_to(ROOT)), "slug": trail,
                 "field": field, "value": value, "latest": None, "day_axis": False,
                 "notes": ["fans out to every view that inherits the indicator's config"], "fix": FIX_ROUTE["indicator metadata"]}
            )  # fmt: skip
    return found


def walk_pins(node, trail: tuple = ()):
    if isinstance(node, dict):
        for key in FIELDS:
            if key in node and str(node[key]) not in ("earliest", "latest"):
                yield "/".join(trail), key, node[key]
        m = node.get("map")
        if isinstance(m, dict):
            for key in ("time", "startTime"):
                if key in m and str(m[key]) not in ("earliest", "latest"):
                    yield "/".join(trail), f"map.{key}", m[key]
        for key, value in node.items():
            yield from walk_pins(value, trail + (str(key),))
    elif isinstance(node, list):
        for i, value in enumerate(node):
            yield from walk_pins(value, trail + (str(i),))


def render(findings: list[dict], caveats: list[str], env) -> str:
    order = ["🔴", PARTIAL, "🟡", "🟡 article", "ℹ️ coupled", "ℹ️ projection", "ℹ️", "ℹ️ article", "ℹ️ metadata"]
    lines = ["# Hardcoded time bounds", ""]
    counts = {s: sum(f["severity"] == s for f in findings) for s in order}
    lines.append(
        "Found: " + ", ".join(f"{s} {n}" for s, n in counts.items() if n) if findings else "No numeric pin found."
    )
    for severity in order:
        rows = [f for f in findings if f["severity"] == severity]
        if not rows:
            continue
        lines += [
            "",
            f"## {severity} ({len(rows)})",
            "",
            "| Surface | Where | Pin | Latest | Notes | Fix |",
            "|---|---|---|---|---|---|",
        ]
        for f in rows:
            where = f["slug"] or f["id"]
            if f["surface"] in CONFIG_SURFACES and f["slug"]:
                where = f"[{f['slug']}]({env.chart_site(f['slug'])})"
            value = int(f["value"]) if isinstance(f["value"], float) and f["value"].is_integer() else f["value"]
            pin, latest = f"`{f['field']}: {value}`", f["latest"] if f["latest"] is not None else "-"
            if f["day_axis"] and f["surface"] in CONFIG_SURFACES:  # days since CHART_EPOCH: show them as dates too
                pin += f" ({as_date(f['value'])})" if isinstance(f["value"], (int, float)) else ""
                latest = f"{latest} ({as_date(latest)})" if isinstance(latest, (int, float)) else latest
            lines.append(f"| {f['surface']} | {where} | {pin} | {latest} | {'; '.join(f['notes'])} | {f['fix']} |")
    if caveats:
        lines += ["", "## Coverage caveats", ""] + [f"- {c}" for c in caveats]
    return "\n".join(lines)


if __name__ == "__main__":
    sys.exit(main())
