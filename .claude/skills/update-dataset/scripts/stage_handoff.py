"""Stage `handoff` (the final QA hand-off, item [qa], and the mechanical half of step 8, item [8]).

    update_step.py handoff <short_name>                    # the hand-off material
    update_step.py handoff <short_name> context [--apply]  # mechanical fields of update-context.yml
    update_step.py handoff <short_name> production         # after the merge: the deploy, and the live charts

The hand-off runs `progress.py check --before handoff` for every dataset of the update (what's still open must be closed
first), and gathers into
`workbench/<short_name>/handoff.md`: the four QA links (Anomalist, Chart Diff and Metadata Diff on the branch's staging
container, and the data-diff report, whose URL keeps the branch's dots and underscores), owidbot's data-diff summary
from the PR, what changed in each chart, live against staging (`etl approve --report`, into `chart_changes.md` and
`.json`, in the order Chart Diff shows them; it approves nothing), and the 5 published charts and MDims on the new indicators with the most views in the past year, as
staging links, for the user to read themselves.

`context` counts the published charts, explorers and MDims on the new indicators in the staging DB (drafts listed apart),
maps the chart count to its size qualifier, reads the coverage from the built garden dataset and the release facts
from the snapshot `.dvc`, and shows them; `--apply` writes them into `update-context.yml`, keeping every other field.

`production` reads the merge commit's `etl-deploy-master` statuses, and for the pages the hand-off listed compares the
last period of the live chart's default view with the dataset's. It reads the view's data (`.csv?csvType=filtered`),
not the drawing: a bar chart can draw a period without labeling it. It exits with 1 until the merge has deployed.

Left to judgment: the user's sign-off (wait for it, and for them to have read all 5 pages), approving charts
(only on the user's yes), production edits made after the staging server was built,
the open-items list in the PR body, the selected views and every editorial snippet.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pandas as pd
import progress
import yaml
from run_state import ROOT, catalog_path, gh, need, read_run, staging_env, update_run, workbench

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
    parser.add_argument("what", nargs="?", default="links", choices=["links", "context", "production"])
    parser.add_argument("--apply", action="store_true", help="context: write the fields into update-context.yml")
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    if args.what == "production":  # the branch's staging server may be gone by now
        return production(run)
    branch = need(run, "branch")[0]
    OWID_ENV = staging_env(branch)
    from etl.config import get_container_name

    if args.what == "context":
        return context(OWID_ENV, run, args.apply)

    folder = workbench(args.short_name)
    members = run.get("group") or [args.short_name]
    blockers = open_before_handoff(members)
    container = get_container_name(branch)
    lines = ["# Final QA hand-off", ""]
    if blockers:
        lines += ["**Not ready: items due before the hand-off are still open.**", ""]
        for member, problems in blockers.items():
            lines += ([f"### {member}", ""] if len(members) > 1 else []) + [problems, ""]
    lines += ["## Links for the user", ""] + [f"- {line}" for line in qa_links(container, branch)]
    summary = data_diff_summary(run.get("pr"))
    lines.append(f"- owidbot's data-diff summary: {summary}")
    caveat = data_diff_caveat(run, summary)
    if caveat:
        lines.append(f"  - {caveat}")
    lines += ["", "## What changed in each chart (give the user the table, next to the Chart Diff link)", ""]
    lines += [f"- {line}" for line in chart_changes(branch, folder / "chart_changes.md")]
    lines += ["", "## The 5 most-viewed pages on the new indicators (staging links, for the user to read)", ""]
    pages = group_top_pages(OWID_ENV, run)
    # `production` reads them once staging is gone; each with its dataset, since a group's end at different periods.
    # The end periods are kept too: the built data can be gone by then, with the update's worktree.
    ends = {m: latest_period(run if m == run["short_name"] else read_run(m)) for m in set(pages["dataset"])}
    update_run(args.short_name, top_pages=dict(zip(pages["slug"], pages["dataset"])), latest_periods=ends)
    for row in pages.itertuples():
        lines.append(
            f"- http://{container}/grapher/{row.slug} ({row.kind}, {int(row.views_365d):,} views in the past year)"
        )
    if not len(pages):
        lines.append("- None published on the new indicators: has the indicator upgrade run?")
    in_part = [(member, *item) for member in members for item in progress.partials(member)]
    if in_part:
        lines += ["", '## Checklist items done in part (say so under "Still open")', ""]
        lines += [
            f"- {f'{member} ' if len(members) > 1 else ''}[{key}] not done: {left}" for member, key, left in in_part
        ]
    lines += [
        "",
        "Before sending it: write to the workbench what isn't there yet (decisions, what background agents found), and say",
        "in the message that this is a good moment to run `/compact`, since every later turn re-reads the conversation.",
        "",
        "Wait for the user's sign-off, and for them to have read every page. Suggest a non-expert colleague read the",
        "WYSK of these pages when the dataset matters and the update isn't urgent. Then write the open items into the",
        "PR body (reference/qa-handoff.md).",
    ]
    report = "\n".join(lines)
    (folder / "handoff.md").write_text(report + "\n")
    print(report)
    return 1 if blockers else 0


def open_before_handoff(members: list[str]) -> dict[str, str]:
    """{dataset: what `progress.py check --before handoff` lists} for each dataset of the update that isn't ready. A
    grouped update has one hand-off, so every dataset's checklist counts."""
    script = str(ROOT / ".claude/skills/update-dataset/scripts/progress.py")
    found = {}
    for member in members:
        check = subprocess.run(
            [sys.executable, script, "check", member, "--before", "handoff"], capture_output=True, text=True
        )
        if check.returncode:
            found[member] = (check.stdout + check.stderr).strip()
    return found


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


def group_top_pages(env, run: dict, n: int = 5, read=read_run) -> pd.DataFrame:
    """The most-viewed pages across a grouped update's datasets (one dataset's when it isn't a group)."""
    members = run.get("group") or [run["short_name"]]
    frames = [top_pages(env, run if m == run["short_name"] else read(m), n).assign(dataset=m) for m in members]
    pages = pd.concat(frames) if frames else pd.DataFrame(columns=["slug", "kind", "views_365d", "dataset"])
    return pages.sort_values("views_365d", ascending=False).drop_duplicates("slug").head(n).reset_index(drop=True)


DEPLOY = "buildkite/etl-deploy-master"
DEPLOY_STEPS = (f"{DEPLOY}/build-etl", f"{DEPLOY}/sync-charts-to-production", DEPLOY)


def production(run: dict) -> int:
    pr = need(run, "pr")[0]
    merged = gh_json("pr", "view", str(pr), "-R", "owid/etl", "--json", "state,mergeCommit")
    if merged["state"] != "MERGED":
        print(f"PR #{pr} is {merged['state'].lower()}, not merged: run this after the merge.")
        return 1
    sha = merged["mergeCommit"]["oid"]
    statuses = gh_json("api", f"repos/owid/etl/commits/{sha}/status?per_page=100")["statuses"]
    states = {s["context"]: s["state"] for s in statuses}
    deployed = all(states.get(step) == "success" for step in DEPLOY_STEPS)
    lines = [f"# Production after the merge of #{pr} ({sha[:10]})", "", "## Deploy", ""]
    lines += [f"- {step}: {states.get(step, 'not reported yet')}" for step in DEPLOY_STEPS]
    lines += ["", "## Live charts (last period of the default view)", ""]
    pages = run.get("top_pages") or {}
    saved = run.get("latest_periods") or {}
    expected = {
        m: latest_period(run if m == run["short_name"] else read_run(m)) or saved.get(m) for m in set(pages.values())
    }
    if not deployed:
        lines.append("- Not checked: the deploy hasn't finished, so the live charts may still show the old data.")
    elif not pages:
        lines.append("- No page in run.json: the hand-off lists them. Check a chart of the dataset by hand.")
    for slug, dataset in pages.items() if deployed else []:
        verdict = period_verdict(live_period(slug), expected[dataset])
        lines.append(f"- https://ourworldindata.org/grapher/{slug}: {verdict}")
    path = workbench(run["short_name"]) / "production.md"
    path.write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nWritten to {path}. Left to judgment (reference/qa-handoff.md): each chart that ends before the data.")
    return 0 if deployed else 1


def gh_json(*args: str) -> dict:
    result = gh(*args)
    if result.returncode:
        sys.exit(f"`gh {' '.join(args)}` failed: {result.stderr.strip()[:300]}")
    return json.loads(result.stdout)


def live_period(slug: str) -> str | None:
    """The last year or day in the data of a live chart's default view, or None when it can't be read."""
    import io

    from etl.http import session

    url = f"https://ourworldindata.org/grapher/{slug}.csv?csvType=filtered"
    try:
        response = session.get(url, timeout=60)
        response.raise_for_status()
        return last_period(pd.read_csv(io.StringIO(response.text)))
    except Exception as e:  # reported as unread, never as a pass
        print(f"  ({slug}: {type(e).__name__})")
        return None


def last_period(frame: pd.DataFrame) -> str | None:
    """The last time of a table with a year or a date column: `2023`, or `2026-07-08`."""
    column = next((c for c in frame.columns if str(c).lower() in ("date", "day", "year")), None)
    values = frame[column].dropna() if column is not None else []
    if not len(values):
        return None
    if str(column).lower() == "year":
        return str(int(values.astype(int).max()))
    return str(values.astype(str).max())[:10]


def latest_period(run: dict) -> str | None:
    """The last period of the new garden dataset, across its tables."""
    from owid.catalog import Dataset

    path = ROOT / f"data/garden/{run['namespace']}/{run['new_version']}/{run['short_name']}"
    if not (path / "index.json").exists():
        return None
    ds = Dataset(path)
    periods = [
        last_period(ds.read(n, reset_index=False, safe_types=False).index.to_frame(index=False)) for n in ds.table_names
    ]
    return max((p for p in periods if p), default=None)


def period_verdict(live: str | None, expected: str | None) -> str:
    if live is None:
        return "couldn't read its data: open it and look"
    if expected is None:
        return f"ends at {live} (the garden dataset isn't built here, so there's nothing to compare with)"
    if live == expected:
        return f"ends at {live}, like the dataset"
    return (
        f"ends at {live}, but the dataset reaches {expected}: an indicator that stops earlier is fine; otherwise look for "
        "a pinned end time, a chart that wasn't synced, or a cached page"
    )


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


def chart_changes(branch: str, path: Path, run=subprocess.run) -> list[str]:
    """Compare every chart to review, live against staging, into `path` (`etl approve --report`, which only reads), and
    give the lines for the hand-off: the counts, and how to approve the unchanged ones once the user says yes."""
    command = [str(ROOT / ".venv/bin/etl"), "approve", "--report", str(path)]
    result = run(command, capture_output=True, text=True, cwd=ROOT, env=os.environ | {"STAGING": branch})
    if result.returncode:
        tail = (result.stderr or result.stdout).strip()[-400:]
        return [
            f"NOT COMPARED: `etl approve --report` failed ({tail}). Say so to the user: every chart is still pending."
        ]
    found = json.loads(path.with_suffix(".json").read_text())
    charts, unchanged = found["charts"], found["unchanged"]
    groups = Counter(c["status"] for c in charts)
    lines = [
        f"{len(charts)} to review: {groups['visible']} changed in the view they open on, {groups['hidden']} only in what "
        f"they don't show when they open, {groups['unchanged']} unchanged. The table is in {path}"
        + ("." if found["order_is_exact"] else ", in an approximate order.")
    ]
    if unchanged:
        lines.append(
            f"On the user's yes, approve the {len(unchanged)} unchanged: `STAGING={branch} .venv/bin/etl approve "
            f"--from-report {path.with_suffix('.json')}`"
        )
    return lines


def data_diff_summary(pr: int | None) -> str:
    if not pr:
        return "no PR in run.json (the `pr` stage records it)"
    result = gh("pr", "view", str(pr), "--json", "comments")
    if result.returncode:
        return f"`gh pr view` failed ({result.stderr.strip()[:200]})"
    for comment in reversed(json.loads(result.stdout).get("comments", [])):
        m = re.search(r"<summary><b>data-diff</b>:\s*(.*?)</summary>", comment.get("body", ""))
        if m:
            return re.sub(r"<[^>]+>", "", m.group(1)).strip()
    return "not posted yet (owidbot comments once the staging build finishes)"


def data_diff_caveat(run: dict, summary: str, mentions=None) -> str | None:
    """A "no differences" from data-diff after the old version left the DAG is a comparison with nothing: the report
    found no predecessor (reference/downstream.md, "Check which old version the data-diff compared against")."""
    if "no differences" not in summary.lower():
        return None
    if mentions is None:
        # Imported here: it loads etl.config, which must not happen before `staging_env` sets STAGING.
        from dag_checks import mentions
    if mentions(f"/{run['namespace']}/{run['old_version']}/{run['short_name']}"):
        return None
    return (
        "the old version is no longer in the DAG, so data-diff had nothing to compare with: this says nothing about "
        f"the data. Use workbench/{run['short_name']}/changes.md (reference/downstream.md)."
    )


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
            if is_empty(value) and not is_empty(data[section].get(key)):
                print(f"Kept {section}.{key} as it was: the stage found nothing to put there.")
                continue
            data[section][key] = value
    target.write_text(ruamel_dump(data))
    print(f"\nWrote {target}.")
    return 0


def is_empty(value) -> bool:
    return value is None or value == "" or value == [] or value == {}


def size_qualifier(count: int) -> str | None:
    return next((name for floor, name in SIZES if count >= floor), None)


def coverage(run: dict) -> dict:
    from owid.catalog import Dataset

    path = ROOT / f"data/garden/{run['namespace']}/{run['new_version']}/{run['short_name']}"
    if not (path / "index.json").exists():
        return {}
    ds = Dataset(path)
    years, entities, found_entity = [], set(), False
    for name in ds.table_names:
        tb = ds.read(name, reset_index=False, safe_types=False)
        span, values = time_and_entities(tb.index.to_frame(index=False))
        years += span
        if values is not None:
            found_entity = True
            entities |= values
    return {
        "year_min": min(years) if years else None,
        "year_max": max(years) if years else None,
        "countries": len(entities) if found_entity else None,
    }


def time_and_entities(index: pd.DataFrame) -> tuple[list[int], set[str] | None]:
    """The year span and the entities of a table's index, whatever the levels are called: the time level is `year` or
    `date` (its year counts), the entity level `country`, else the first other level (`group`, `entity`)."""
    time = next((c for c in ("year", "date") if c in index.columns), None)
    years = []
    if time is not None and len(index):
        values = index[time].astype(str).str[:4].astype(int)
        years = [int(values.min()), int(values.max())]
    others = [c for c in index.columns if c != time]
    entity = "country" if "country" in others else (others[0] if others else None)
    entities = set(index[entity].dropna().astype(str)) if entity else None
    return years, entities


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
