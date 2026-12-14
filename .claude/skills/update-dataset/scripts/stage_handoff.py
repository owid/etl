"""Stage `handoff` (the final QA hand-off, item [qa], and the mechanical half of step 8, item [8]).

    update_step.py handoff <short_name>                    # the hand-off material
    update_step.py handoff <short_name> context [--apply]  # mechanical fields of update-context.yml

The hand-off runs `progress.py check --before handoff` (what's still open must be closed first), and gathers into
`workbench/<short_name>/handoff.md`: the four QA links (Anomalist, Chart Diff and Metadata Diff on the branch's staging
container, and the data-diff report, whose URL keeps the branch's dots and underscores), owidbot's data-diff summary
from the PR, and the 5 published charts and MDims on the new indicators with the most views in the past year, as
staging links, for the user to read themselves.

`context` counts the published charts, explorers and MDims on the new indicators in the staging DB (drafts listed apart),
maps the chart count to its size qualifier, reads the coverage from the built garden dataset and the release facts
from the snapshot `.dvc`, and shows them; `--apply` writes them into `update-context.yml`, keeping every other field.

Left to judgment: the user's sign-off (wait for it, and for them to have read all 5 pages), `etl approve` (see
reference/qa-handoff.md for the environment it needs), production edits made after the staging server was built,
the open-items list in the PR body, the selected views and every editorial snippet.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys

import pandas as pd
import yaml
from run_state import ROOT, catalog_path, need, read_run, staging_env, workbench

TOP_CHARTS = """
SELECT DISTINCT cc.slug, 'chart' AS kind, COALESCE(ap.views_365d, 0) AS views_365d
FROM charts c JOIN chart_configs cc ON cc.id = c.configId JOIN chart_dimensions cd ON cd.chartId = c.id
JOIN variables v ON v.id = cd.variableId
LEFT JOIN analytics_pageviews ap ON ap.url = CONCAT('https://ourworldindata.org/grapher/', cc.slug)
  AND ap.day = (SELECT MAX(day) FROM analytics_pageviews)
WHERE v.catalogPath LIKE %(path)s AND c.published
"""
# Published chart count -> the announcement's size qualifier.
SIZES = [(200, "massive"), (50, "large"), (10, "moderate"), (1, "handful")]


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py handoff", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("what", nargs="?", default="links", choices=["links", "context"])
    parser.add_argument("--apply", action="store_true", help="context: write the fields into update-context.yml")
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    branch = need(run, "branch")[0]
    OWID_ENV = staging_env(branch)
    from etl.config import get_container_name

    if args.what == "context":
        return context(OWID_ENV, run, args.apply)

    folder = workbench(args.short_name)
    check = subprocess.run(
        [sys.executable, str(ROOT / ".claude/skills/update-dataset/scripts/progress.py"), "check", args.short_name, "--before", "handoff"],
        capture_output=True, text=True,
    )  # fmt: skip
    container = get_container_name(branch)
    lines = ["# Final QA hand-off", ""]
    if check.returncode:
        lines += ["**Not ready: items due before the hand-off are still open.**", "", check.stdout.strip(), ""]
    lines += ["## Links for the user", ""] + [f"- {line}" for line in qa_links(container, branch)]
    summary = data_diff_summary(run.get("pr"))
    lines.append(f"- owidbot's data-diff summary: {summary}")
    lines += ["", "## The 5 most-viewed pages on the new indicators (staging links, for the user to read)", ""]
    pages = top_pages(OWID_ENV, run)
    for row in pages.itertuples():
        lines.append(
            f"- http://{container}/grapher/{row.slug} ({row.kind}, {int(row.views_365d):,} views in the past year)"
        )
    if not len(pages):
        lines.append("- None published on the new indicators: has the indicator upgrade run?")
    lines += [
        "",
        "Wait for the user's sign-off, and for them to have read every page. Suggest a non-expert colleague read the",
        "WYSK of these pages when the dataset matters and the update isn't urgent. Then write the open items into the",
        "PR body (reference/qa-handoff.md).",
    ]
    report = "\n".join(lines)
    (folder / "handoff.md").write_text(report + "\n")
    print(report)
    return 1 if check.returncode else 0


def mdims_using(env, path: str) -> pd.DataFrame:
    """The MDims (slug, published) with a view whose config names one of the new indicators in any slot:
    `multi_dim_x_chart_configs.variableId` records only a view's first y indicator."""
    ids = set(env.read_sql("SELECT id FROM variables WHERE catalogPath LIKE %(p)s", params={"p": path})["id"])
    views = env.read_sql(
        "SELECT mdp.slug, mdp.published, cc.config FROM multi_dim_x_chart_configs mx "
        "JOIN multi_dim_data_pages mdp ON mdp.id = mx.multiDimId JOIN chart_configs cc ON cc.id = mx.chartConfigId"
    )
    return views_naming(views, ids)


def views_naming(views: pd.DataFrame, ids: set[int]) -> pd.DataFrame:
    keep = []
    for row in views.itertuples():
        config = json.loads(row.config) if isinstance(row.config, str) else (row.config or {})
        keep.append(bool({d.get("variableId") for d in config.get("dimensions") or []} & ids))
    return views[keep][["slug", "published"]].drop_duplicates().reset_index(drop=True)


def top_pages(env, run: dict, n: int = 5) -> pd.DataFrame:
    """The n most-viewed published charts and MDims on the new indicators, in the past year."""
    path = like_path(run)
    charts = env.read_sql(TOP_CHARTS, params={"path": path})
    mdims = mdims_using(env, path)
    slugs = tuple(mdims[mdims["published"].astype(bool)]["slug"])
    if slugs:
        views = env.read_sql(
            "SELECT REPLACE(url, 'https://ourworldindata.org/grapher/', '') slug, views_365d FROM analytics_pageviews "
            "WHERE day = (SELECT MAX(day) FROM analytics_pageviews) AND url IN %(urls)s",
            params={"urls": tuple(f"https://ourworldindata.org/grapher/{s}" for s in slugs)},
        )
        counted = dict(zip(views["slug"], views["views_365d"]))
        charts = pd.concat(
            [charts, pd.DataFrame({"slug": slugs, "kind": "mdim", "views_365d": [counted.get(s, 0) for s in slugs]})]
        )
    return charts.sort_values("views_365d", ascending=False).head(n).reset_index(drop=True)


def qa_links(container: str, branch: str) -> list[str]:
    # The data-diff report path keeps dots and underscores and replaces only other characters (unlike the container).
    sanitized = re.sub(r"[^A-Za-z0-9._-]", "-", branch)
    wizard = f"http://{container}/etl/wizard"
    return [
        f"Anomalist: {wizard}/anomalist",
        f"Chart Diff: {wizard}/chart-diff",
        f"Metadata Diff: {wizard}/metadata-diff",
        f"data-diff report: https://catalog.ourworldindata.org/diffs/{sanitized}/data-diff.html",
    ]


def data_diff_summary(pr: int | None) -> str:
    if not pr:
        return "no PR in run.json (the `pr` stage records it)"
    result = subprocess.run(
        ["gh", "pr", "view", str(pr), "--json", "comments"], capture_output=True, text=True, cwd=ROOT
    )
    if result.returncode:
        return f"`gh pr view` failed ({result.stderr.strip()[:200]})"
    for comment in reversed(json.loads(result.stdout).get("comments", [])):
        m = re.search(r"<summary><b>data-diff</b>:\s*(.*?)</summary>", comment.get("body", ""))
        if m:
            return re.sub(r"<[^>]+>", "", m.group(1)).strip()
    return "not posted yet (owidbot comments once the staging build finishes)"


def like_path(run: dict) -> str:
    namespace, version, short_name = catalog_path(run).split("/")
    escape = lambda s: s.replace("_", "\\_")  # noqa: E731
    return f"grapher/{escape(namespace)}/{escape(version)}/{escape(short_name)}/%"


def context(env, run: dict, apply: bool) -> int:
    path = like_path(run)
    charts = env.read_sql(
        "SELECT DISTINCT c.id, cc.slug, c.published FROM charts c JOIN chart_configs cc ON cc.id = c.configId "
        "JOIN chart_dimensions cd ON cd.chartId = c.id JOIN variables v ON v.id = cd.variableId WHERE v.catalogPath LIKE %(p)s",
        params={"p": path},
    )
    explorers = env.read_sql(
        "SELECT DISTINCT ev.explorerSlug slug, e.isPublished published FROM explorer_variables ev "
        "JOIN variables v ON v.id = ev.variableId JOIN explorers e ON e.slug = ev.explorerSlug WHERE v.catalogPath LIKE %(p)s",
        params={"p": path},
    )
    mdims = mdims_using(env, path)
    published = int(charts["published"].astype(bool).sum())
    fields = {
        "dataset": {k: run[k] for k in ("namespace", "old_version", "new_version", "short_name")},
        "charts": {
            "published_count": published,
            "size_qualifier": size_qualifier(published),
            "explorers": sorted(explorers[explorers["published"].astype(bool)]["slug"]),
            "mdims": [{"slug": r.slug, "published": bool(r.published)} for r in mdims.itertuples()],
        },
        "coverage": coverage(run),
        "source": release_facts(run),
    }
    drafts = sorted(charts[~charts["published"].astype(bool)]["slug"].dropna())
    print(yaml.safe_dump(fields, sort_keys=False, allow_unicode=True).rstrip())
    if drafts:
        print(f"Unpublished charts (not counted; list under pending follow-ups): {', '.join(drafts)}")
    if not apply:
        print("\nRun with --apply to write these into update-context.yml.")
        return 0
    from etl.files import ruamel_dump, ruamel_load

    target = workbench(run["short_name"]) / "update-context.yml"
    data = ruamel_load(target) if target.exists() else {}
    for section, values in fields.items():
        data.setdefault(section, {})
        for key, value in values.items():
            data[section][key] = value
    target.write_text(ruamel_dump(data))
    print(f"\nWrote {target}.")
    return 0


def size_qualifier(count: int) -> str | None:
    return next((name for floor, name in SIZES if count >= floor), None)


def coverage(run: dict) -> dict:
    from owid.catalog import Dataset

    path = ROOT / f"data/garden/{run['namespace']}/{run['new_version']}/{run['short_name']}"
    if not (path / "index.json").exists():
        return {}
    ds = Dataset(path)
    years, entities = [], set()
    for name in ds.table_names:
        tb = ds.read(name, reset_index=True, safe_types=False)
        if "year" in tb.columns:
            years += [int(tb["year"].min()), int(tb["year"].max())]
        if "country" in tb.columns:
            entities |= set(tb["country"].dropna().astype(str))
    return {
        "year_min": min(years) if years else None,
        "year_max": max(years) if years else None,
        "countries": len(entities),
    }


def release_facts(run: dict) -> dict:
    """The release facts of this dataset's own snapshot: one of the run's snapshots, never another `.dvc` that happens
    to share the version folder (several datasets can be updated on the same day)."""
    candidates = []
    for uri in run.get("snapshots", []):
        ns, _, file = uri.partition("://")[2].split("/")
        path = ROOT / f"snapshots/{ns}/{run['new_version']}/{file}.dvc"
        if path.exists():
            candidates.append(path)
    candidates.sort(key=lambda p: not p.name.startswith(run["short_name"]))
    for path in candidates:
        origin = ((yaml.safe_load(path.read_text()) or {}).get("meta") or {}).get("origin") or {}
        if origin:
            fields = (("release_date", "date_published"), ("url_main", "url_main"), ("citation_full", "citation_full"))
            return {key: str(origin[field]) for key, field in fields if origin.get(field)}
    return {}


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
