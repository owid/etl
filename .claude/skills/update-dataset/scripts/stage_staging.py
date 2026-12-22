"""Stage `staging` (step 7, items [7] and the sweep the [7-*] audits share): the indicator upgrade on the branch's
staging server.

    update_step.py staging <short_name> upsert [--apply]  # did the new variables land? dataset ids old and new
    update_step.py staging <short_name> map [--apply]     # shortName mapping from every older version
    update_step.py staging <short_name> upgrade --apply   # remap the charts with the stored mapping
    update_step.py staging <short_name> verify            # what still points at old versions, and the shared sweep

`upsert` counts the new variables in the staging DB and checks that their metadata is served (a local upsert can
fail on R2 after the rows are written), records both dataset ids in `run.json`, and says how the staging server's
build of the current commit went. When no variable is there, `--apply` runs the upsert (`etlr grapher://… --grapher`
with `STAGING`), and reads a failure: an "Unknown column" means the branch is behind master.

`map` pairs variables by table and `shortName` from every older version of the dataset (namespace-scoped, with `_` escaped in
every `LIKE`, since short names recur across namespaces and `_` is a wildcard) to the new one. It reports the pairs
whose `name` changed (why `etl indicator-upgrade auto` matches nothing after a title edit), the new shortNames with no
old twin (cross-checked against the new indicators the garden comparison found) and the charted old variables with
no new twin (renamed or retired: pair a rename by hand). The mapping covers every variable, not only charted ones,
which also gives Anomalist's upgrade detectors full coverage. `--apply` replaces the wizard's stored mapping with it
(for a grouped update, with every dataset of the group's, since the wizard holds one mapping at a time), previews the
remap (`cli_upgrade_indicators(dry_run=True)`) and lists the charts it will touch; `upgrade --apply` runs the remap.

`verify` sweeps every version for charts still on old variables (drafts count), counts the charts on the new ones,
lists MDims still reading an old version (their `viz://chart` steps must be re-run), narrative charts pinning an old
variable in their own config (the upgrader can't reach those), narrative charts whose pinned FAUST looks like a
stale copy of the parent's, or that still show the parent's old text (each with the command that fixes it), and charts
whose own config pins FAUST over the indicator metadata. It then runs the
`find-chart-references` sweep once (`references.json`, `reference_gaps.json`) for the step-7 audits to share, with the
documents that write about the topic without linking a chart (`text_mentions.json`; `--terms "<word>,<word>"` adds the
words articles use for the data to the topic names it searches). It also looks for the static images built from the
dataset (`static_images.md` and `.json`): the pages that place one join the pages the referencing-prose audit reads.

Everything is written to `workbench/<short_name>/staging_<subcommand>.md`, whole; the terminal shows the first lines of
a long list and says how many more are in the file. The upgrader's own log goes to `staging_<subcommand>.log`, and its
warnings into the report. Left to judgment: hand pairings of renames, retired indicators, the remap of stale narrative
pins (map to the parent's current indicator), and every FAUST change, which needs the user's agreement
(reference/indicator-upgrade.md).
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
from run_state import ROOT, need, read_run, shorten, staging_build, staging_env, update_run, workbench
from stage_compare import changed_columns

FAUST_FIELDS = ("title", "subtitle", "note", "sourceDesc")
NARRATIVE_EDITOR = ".venv/bin/python .claude/skills/edit-faust-metadata/scripts/update_narrative_chart.py"
# The config of a narrative chart's parent, by the column that names it.
PARENT_CONFIGS = {
    "parentChartId": "SELECT c.id, cc.config FROM charts c JOIN chart_configs cc ON cc.id = c.configId WHERE c.id IN %(ids)s",
    "parentMultiDimXChartConfigId": "SELECT mx.id, cc.config FROM multi_dim_x_chart_configs mx "
    "JOIN chart_configs cc ON cc.id = mx.chartConfigId WHERE mx.id IN %(ids)s",
}


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py staging", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("action", choices=list(ACTIONS))
    parser.add_argument(
        "--apply",
        action="store_true",
        help="upsert: run it when nothing landed; map: store the mapping; upgrade: remap the charts",
    )
    parser.add_argument(
        "--terms", help="verify: comma-separated words articles use for this data, besides its charts' topic names"
    )
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    if args.terms:
        run = update_run(args.short_name, text_terms=args.terms)
    OWID_ENV = staging_env(need(run, "branch")[0])
    report = globals()[ACTIONS[args.action]](OWID_ENV, run, args.apply)
    path = workbench(args.short_name) / f"staging_{args.action}.md"
    path.write_text(report + "\n")
    print(shorten(report, path))
    print(f"\nWritten to {path}.")
    return 0


ACTIONS = {
    "upsert": "upsert",
    "map": "map_variables",
    "upgrade": "upgrade",
    "verify": "verify",
}


def like(*parts: str) -> str:
    """A MySQL LIKE pattern from literal parts joined by `/`, each with its wildcards escaped; `%` parts stay
    wildcards."""
    escaped = [p if p == "%" else p.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%") for p in parts]
    return "/".join(escaped)


# upsert


def upsert(env, run: dict, apply: bool) -> str:
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    datasets = env.read_sql(
        "SELECT id, version, catalogPath FROM datasets WHERE catalogPath LIKE %(p)s",
        params={"p": like(namespace, "%", short_name)},
    )
    ids = {row.version: int(row.id) for row in datasets.itertuples()}
    count = env.read_sql(
        "SELECT COUNT(*) n, MIN(id) first FROM variables WHERE catalogPath LIKE %(p)s",
        params={"p": like("grapher", namespace, new, short_name, "%")},
    ).iloc[0]
    lines = ["## Staging upsert", "", build_line()]
    if not count.n:
        command = [str(ROOT / ".venv/bin/etlr"), f"grapher://grapher/{namespace}/{new}/{short_name}", "--grapher"]
        if not apply:
            lines += [
                f"No variable of {namespace}/{new}/{short_name} is in the staging DB. Run this again with --apply to "
                f"upsert it (`STAGING={run['branch']} .venv/bin/etlr {command[1]} --grapher`)."
            ]
            return "\n".join(lines)
        result = subprocess.run(
            command, capture_output=True, text=True, cwd=ROOT, env=os.environ | {"STAGING": run["branch"]}
        )
        log = workbench(short_name) / "staging_upsert.log"
        log.write_text(result.stdout + result.stderr)
        if result.returncode:
            lines += [f"- The upsert failed (exit {result.returncode}); its output is in {log}."]
            lines += [f"  - {advice}" for advice in upsert_advice(result.stdout + result.stderr)]
            return "\n".join(lines)
        lines.append(f"- Ran the upsert ({log.name}).")
        count = env.read_sql(
            "SELECT COUNT(*) n, MIN(id) first FROM variables WHERE catalogPath LIKE %(p)s",
            params={"p": like("grapher", namespace, new, short_name, "%")},
        ).iloc[0]
        datasets = env.read_sql(
            "SELECT id, version, catalogPath FROM datasets WHERE catalogPath LIKE %(p)s",
            params={"p": like(namespace, "%", short_name)},
        )
        ids = {row.version: int(row.id) for row in datasets.itertuples()}
        if not count.n:
            return "\n".join(lines + [f"- Still no variable in the staging DB: read {log}."])
    lines.append(f"- {int(count.n)} variables of {namespace}/{new}/{short_name} in the staging DB.")
    lines.append(f"- Dataset ids: old ({old}) {ids.get(old, 'not found')}, new ({new}) {ids.get(new, 'not found')}.")
    other = sorted(v for v in ids if v not in (old, new))
    if other:
        lines.append(f"- Other versions in the DB: {', '.join(other)} (`map` sweeps them too).")
    update_run(run["short_name"], dataset_id_old=ids.get(old), dataset_id_new=ids.get(new))

    from etl.http import session

    url = f"{env.indicators_url}/{int(count.first)}.metadata.json"
    try:
        status = session.get(url, timeout=30).status_code
    except Exception as e:
        status = f"failed ({e})"
    if status == 200:
        lines.append(f"- Metadata is served ({url}).")
    else:
        lines.append(
            f"- Metadata isn't served ({url}: {status}). A local upsert can fail on R2 after writing the rows: push, "
            "wait for a green `etl-build` check on your latest push, and check again before the upgrade."
        )
    return "\n".join(lines)


def build_line() -> str:
    """How the staging server's build of the current commit went: a failed build means the server doesn't hold this
    branch's data, whatever the DB says."""
    sha = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, cwd=ROOT).stdout.strip()
    state, url = staging_build(sha)
    line = f"- Staging build of {sha[:10]}: {state}" + (f" ({url})" if url else "") + "."
    if state in ("failure", "error"):
        line += " Read its log before going on: the server doesn't have this commit's data."
    elif state != "success":
        line += " Until it is green, what the server holds is an earlier commit's."
    return line


def upsert_advice(output: str) -> list[str]:
    """What a failed upsert's output asks for."""
    advice = []
    if "Unknown column" in output:
        advice.append(
            "`Unknown column`: the staging database follows master's schema and this branch's code doesn't. Merge "
            "master into the branch (`git merge origin/master`), push, wait for the staging build, then run this again."
        )
    if "AccessDenied" in output:
        advice.append(
            "`AccessDenied`: no write access to the staging bucket from here. Push and let the staging build upload it, "
            "then run this again without --apply."
        )
    return advice or ["Read the log: the step itself failed."]


# map


def mapping_for(env, run: dict) -> dict:
    """The shortName pairs from every older version of one dataset to its new one, from the staging DB."""
    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")
    variables = env.read_sql(
        "SELECT v.id, v.shortName, v.name, v.catalogPath, d.id dataset_id, d.version, "
        "(SELECT COUNT(DISTINCT cd.chartId) FROM chart_dimensions cd WHERE cd.variableId = v.id) charts "
        "FROM variables v JOIN datasets d ON d.id = v.datasetId WHERE d.catalogPath LIKE %(p)s",
        params={"p": like(namespace, "%", short_name)},
    )
    return shortname_mapping(variables, new)


def map_variables(env, run: dict, apply: bool) -> str:
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    result = mapping_for(env, run)
    if not result["new_dataset_id"]:
        return f"No {namespace}/{new}/{short_name} in the staging DB: run `update_step.py staging {short_name} upsert`."
    folder = workbench(short_name)
    (folder / "indicator_mapping.json").write_text(json.dumps(result, indent=1, default=str) + "\n")

    new_indicators = garden_new_indicators(folder)
    lines = ["## Indicator mapping", ""]
    for dataset_id, pairs in result["mappings"].items():
        version = result["versions"][dataset_id]
        lines.append(f"- {version} (dataset {dataset_id}) -> {new}: {len(pairs)} variables paired by shortName.")
    if result["name_changed"]:
        lines.append(
            f"- {len(result['name_changed'])} pairs changed `name` (why `etl indicator-upgrade auto` can match nothing):"
        )
        lines += [f"  - `{s}`" for s in result["name_changed"]]
    lines.append(
        f"- New shortNames with no twin in {old} ({len(result['unpaired_new'])}):"
        + ("" if result["unpaired_new"] else " none.")
    )
    lines += [f"  - `{s}`" for s in result["unpaired_new"]]
    if new_indicators is not None:
        unexplained = sorted(k for k in result["unpaired_new"] if k.split("#")[-1] not in new_indicators)
        if unexplained:
            lines.append("- Of those, not among the garden comparison's new indicators, so check for a missed rename:")
            lines += [f"  - `{s}`" for s in unexplained]
    if result["unpaired_charted"]:
        lines.append("- Charted variables with no twin in the new version (renamed or retired; pair renames by hand):")
        for row in result["unpaired_charted"]:
            lines.append(f"  - {row['version']} `{row['shortName']}` (id {row['id']}, {row['charts']} chart(s))")
    if not apply:
        lines.append("\nRun with --apply to store this mapping in the wizard DB and preview the affected charts.")
        return "\n".join(lines)

    from apps.wizard.utils.db import WizardDB

    # The wizard holds one mapping at a time: a group's datasets are stored together, or each replaces the last.
    results = {short_name: result}
    for member in run.get("group") or []:
        if member != short_name:
            results[member] = mapping_for(env, read_run(member))
            if not results[member]["new_dataset_id"]:
                return "\n".join(lines + [f"\n{member} isn't in the staging DB yet: upsert it, then map the group."])
    WizardDB.delete_variable_mapping()
    for member, res in results.items():
        for dataset_id, pairs in res["mappings"].items():
            WizardDB.add_variable_mapping(
                mapping={int(o): int(n) for o, n in pairs.items()},
                dataset_id_old=int(dataset_id),
                dataset_id_new=int(res["new_dataset_id"]),
                comments=f"update-dataset: shortName pairs {res['versions'][dataset_id]} -> {new} ({member})",
            )
    stored = sum(len(p) for res in results.values() for p in res["mappings"].values())
    lines.append(f"\nStored {stored} pairs in the wizard DB ({', '.join(results)}). Preview:")
    preview, logged = run_upgrader(dry_run=True, log=folder / "staging_map.log")
    lines.append(f"- Dry run {'succeeded' if preview['success'] else 'failed'} (the upgrader's log: staging_map.log).")
    old_ids = sorted({int(o) for res in results.values() for pairs in res["mappings"].values() for o in pairs})
    charts = affected_charts(env, old_ids)
    lines.append(f"- Charts the remap will touch ({len(charts)}):")
    lines += [f"  - {row.id} `{row.slug}`" for row in charts.itertuples()]
    narratives = narrative_charts_named(logged)
    if narratives:
        lines.append(f"- Narrative charts it will visit ({len(narratives)}):")
        lines += [f"  - {name}" for name in narratives]
    lines += upgrader_warnings(logged)
    lines.append(f"Next: `update_step.py staging {short_name} upgrade --apply` (GRAPHER_USER_ID must be yours).")
    return "\n".join(lines)


def run_upgrader(dry_run: bool, log: Path) -> tuple[dict, list[dict]]:
    """Run the indicator upgrader with its log captured: written whole to `log`, and returned for the report. Left on
    the terminal it is tens of kilobytes (the whole mapping, every chart), which hides the stage's own findings."""
    from structlog.testing import capture_logs

    from apps.indicator_upgrade.upgrade import cli_upgrade_indicators

    with capture_logs() as logged:
        result = cli_upgrade_indicators(dry_run=dry_run)
    log.write_text("".join(f"[{entry.get('log_level', '')}] {entry.get('event', '')}\n" for entry in logged))
    return result, logged


def upgrader_warnings(logged: list[dict]) -> list[str]:
    """The upgrader's warnings and errors, whole: stale text on a narrative chart, a pin its mapping can't reach."""
    events = [str(e.get("event", "")).strip() for e in logged if e.get("log_level") in ("warning", "error", "critical")]
    return [f"- The upgrader's warnings ({len(events)}):"] + [f"  - {event}" for event in events] if events else []


def narrative_charts_named(logged: list[dict]) -> list[str]:
    found = [re.match(r"\s*- Narrative chart (\d+: .*)", str(entry.get("event", ""))) for entry in logged]
    return [m.group(1) for m in found if m]


def affected_charts(env, old_ids: list[int]):
    """The charts (drafts included) with a dimension on one of the mapped old variables: what the remap rewrites."""
    import pandas as pd

    if not old_ids:
        return pd.DataFrame(columns=["id", "slug"])
    return env.read_sql(
        "SELECT DISTINCT c.id, cc.slug FROM chart_dimensions cd JOIN charts c ON c.id = cd.chartId "
        "JOIN chart_configs cc ON cc.id = c.configId WHERE cd.variableId IN %(ids)s ORDER BY c.id",
        params={"ids": tuple(old_ids)},
    )


def variable_key(row) -> str:
    """`<table>#<short_name>`: a shortName alone can repeat across a dataset's tables (annual and monthly tables with
    the same column), and the DB no longer forces it unique, so pairing on it alone could remap a chart onto another
    table's indicator."""
    path = getattr(row, "catalogPath", None)
    return str(path).rsplit("/", 1)[-1] if path and isinstance(path, str) else row.shortName


def shortname_mapping(variables: pd.DataFrame, new_version: str) -> dict:
    """Pair every older version's variables to the new version's by table and shortName.

    `variables` has one row per variable: id, shortName, name, catalogPath, dataset_id, version, charts (how many
    charts use it)."""
    new = variables[variables["version"] == new_version]
    by_key = {variable_key(r): int(r.id) for r in new.itertuples()}
    names = {variable_key(r): r.name for r in new.itertuples()}
    result = {"new_dataset_id": int(new["dataset_id"].iloc[0]) if len(new) else None, "mappings": {}, "versions": {}}
    paired_new, name_changed, unpaired_charted = set(), set(), []
    older = variables[variables["version"] != new_version]
    latest_old = older["version"].max() if len(older) else None
    for dataset_id, group in older.groupby("dataset_id"):
        pairs = {}
        for row in group.itertuples():
            key = variable_key(row)
            if key in by_key:
                pairs[int(row.id)] = by_key[key]
                if row.version == latest_old:
                    paired_new.add(key)
                    if row.name != names[key]:
                        name_changed.add(key)
            elif row.charts:
                unpaired_charted.append(
                    {"id": int(row.id), "shortName": key, "version": row.version, "charts": int(row.charts)}
                )
        if pairs:
            result["mappings"][str(int(dataset_id))] = pairs
            result["versions"][str(int(dataset_id))] = group["version"].iloc[0]
    result["name_changed"] = sorted(name_changed)
    result["unpaired_new"] = sorted(set(by_key) - paired_new) if latest_old else sorted(by_key)
    result["unpaired_charted"] = sorted(unpaired_charted, key=lambda r: -r["charts"])
    return result


def garden_new_indicators(folder: Path) -> set[str] | None:
    """The new columns the garden comparison found, if it ran (a grapher shortName is the column name). A column that
    moved from a removed table isn't new: it needs a mapping."""
    path = folder / "changes_garden.json"
    if not path.exists():
        return None
    added, removed = changed_columns(json.loads(path.read_text()))
    return added - removed


# upgrade


def upgrade(env, run: dict, apply: bool) -> str:
    from etl import config

    if not apply:
        return "The upgrade writes to the staging DB: run it with --apply, after checking `map --apply`'s preview."
    if not config.ENV_GRAPHER_USER_ID:
        sys.exit(
            "GRAPHER_USER_ID isn't set: add your own grapher user id to .env (`SELECT id, fullName FROM users` on "
            "staging shows it; another .env may carry a colleague's), then run this again."
        )
    result, logged = run_upgrader(dry_run=False, log=workbench(run["short_name"]) / "staging_upgrade.log")
    lines = ["## Indicator upgrade", ""]
    lines.append(
        f"- {'Succeeded' if result['success'] else 'Finished with errors'} (the upgrader's log: staging_upgrade.log)."
    )
    for err in result["chart_errors"]:
        lines.append(f"  - chart {err['chart_id']} ({err['chart_slug']}): {err['error']}")
    for err in result["narrative_chart_errors"]:
        lines.append(f"  - narrative chart {err['narrative_chart_id']} ({err['name']}): {err['error']}")
    lines += upgrader_warnings(logged)
    lines.append(f"Next: `update_step.py staging {run['short_name']} verify`.")
    return "\n".join(lines)


# verify


def verify(env, run: dict, apply: bool) -> str:
    # "Published" is the `charts.published` column: `publishedAt` is the first-publish date and stays set after a
    # chart is unpublished.
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    dataset_pattern = like(namespace, "%", short_name)
    lines = ["## After the indicator upgrade", ""]

    charts = env.read_sql(
        "SELECT d.version, COUNT(DISTINCT c.id) charts, "
        "COUNT(DISTINCT CASE WHEN c.published THEN c.id END) published "
        "FROM charts c JOIN chart_dimensions cd ON cd.chartId = c.id JOIN variables v ON v.id = cd.variableId "
        "JOIN datasets d ON d.id = v.datasetId WHERE d.catalogPath LIKE %(p)s GROUP BY d.version ORDER BY d.version",
        params={"p": dataset_pattern},
    )
    on_new = charts[charts["version"] == new]
    stranded = charts[charts["version"] != new]
    lines.append(f"- Charts on the new version: {int(on_new['charts'].sum()) if len(on_new) else 0}.")
    if len(stranded):
        lines.append("- Charts still on older versions (drafts included; remap renames by hand, retire the rest):")
        for row in stranded.itertuples():
            lines.append(f"  - {row.version}: {row.charts} chart(s), {row.published} published")
    elif not len(on_new):
        lines.append("  - No chart uses the dataset at all: did the upgrade run?")

    old_ids = set(
        env.read_sql(
            "SELECT v.id FROM variables v JOIN datasets d ON d.id = v.datasetId "
            "WHERE d.catalogPath LIKE %(p)s AND d.version <> %(new)s",
            params={"p": dataset_pattern, "new": new},
        )["id"]
    )
    # `multi_dim_x_chart_configs.variableId` records only a view's first y indicator, so scan each view's whole config:
    # an old indicator as x, size, color or a second y still needs the MDim's step re-run.
    views = env.read_sql(
        "SELECT mdp.slug, cc.config FROM multi_dim_x_chart_configs mx JOIN multi_dim_data_pages mdp ON mdp.id = mx.multiDimId "
        "JOIN chart_configs cc ON cc.id = mx.chartConfigId"
    )
    stale_mdims = mdims_on_old_variables(views, old_ids)
    if stale_mdims:
        lines.append(
            "- MDims still reading an older version (re-run their `viz://chart` steps with STAGING and --grapher):"
        )
        for slug, count in stale_mdims.items():
            lines.append(f"  - {slug} ({count} view(s))")

    narratives = env.read_sql(
        "SELECT nc.id, nc.name, nc.parentChartId, nc.parentMultiDimXChartConfigId, cc.config full, pc.config patch "
        "FROM narrative_charts nc JOIN chart_configs cc ON cc.id = nc.chartConfigId "
        "JOIN chart_configs pc ON pc.id = nc.patchConfigId"
    )
    pins = stale_narrative_pins(narratives, old_ids)
    if pins:
        lines.append("- Narrative charts pinning an old variable (remap to the parent's current indicator):")
        for pin in pins:
            lines.append(
                f"  - {pin['id']} {pin['name']} (parent {pin['parent']}): variable {pin['variable']}; "
                f"`{NARRATIVE_EDITOR} --id {pin['id']}` shows the parent's, then `--remap {pin['variable']}=<id>`"
            )

    new_ids = set(
        env.read_sql(
            "SELECT v.id FROM variables v JOIN datasets d ON d.id = v.datasetId WHERE d.catalogPath = %(p)s",
            params={"p": f"{namespace}/{new}/{short_name}"},
        )["id"]
    )
    stale = stale_faust(env, narratives, new_ids)
    if stale:
        lines.append(
            "- Narrative charts whose pinned text looks like a stale copy of the parent's (ask before resetting):"
        )
        for item in stale:
            lines.append(
                f"  - {item['id']} {item['name']}: {item['field']}; "
                f'`{NARRATIVE_EDITOR} --id {item["id"]} --reset "{item["field"]}"`'
            )
    outdated = outdated_narratives(env, narratives, new_ids)
    if outdated:
        ids = " ".join(f"--id {item['id']}" for item in outdated if not item["foreign"])
        command = f"; `{NARRATIVE_EDITOR} --refresh {ids}`" if ids else ""
        lines.append(
            "- Narrative charts that still show the parent's old text (ask, since the new one may not fit their framing"
            f"{command}):"
        )
        for item in outdated:
            data = (
                f"; its data is old too (variables {item['foreign']}), so `--remap` those instead"
                if item["foreign"]
                else ""
            )
            lines.append(f"  - {item['id']} {item['name']}: {', '.join(item['fields'])}{data}")

    pinned = env.read_sql(
        "SELECT DISTINCT c.id, cc.slug, c.published, pc.config patch FROM charts c "
        "JOIN chart_configs cc ON cc.id = c.configId JOIN chart_configs pc ON pc.id = c.patchConfigId "
        "JOIN chart_dimensions cd ON cd.chartId = c.id WHERE cd.variableId IN %(ids)s",
        params={"ids": tuple(new_ids) or (0,)},
    )
    faust = charts_pinning_faust(pinned)
    if faust:
        lines.append(
            f"- Charts whose own config pins FAUST over the indicator metadata ({len(faust)}; metadata rewrites won't reach "
            "them, so check the pinned text against the new data):"
        )
        for item in faust:
            lines.append(
                f"  - {item['slug']} (id {item['id']}{', draft' if not item['published'] else ''}): {', '.join(item['fields'])}"
            )

    lines += sweep(run)
    lines += static_images(run)
    return "\n".join(lines)


def mdims_on_old_variables(views: pd.DataFrame, old_ids: set[int]) -> dict[str, int]:
    """{MDim slug: views} for MDim views whose config names an old variable in any dimension slot."""
    found: dict[str, int] = {}
    for row in views.itertuples():
        variables = {d.get("variableId") for d in to_dict(row.config).get("dimensions") or []}
        if variables & old_ids:
            found[row.slug] = found.get(row.slug, 0) + 1
    return dict(sorted(found.items()))


def stale_narrative_pins(narratives: pd.DataFrame, old_ids: set[int]) -> list[dict]:
    """Narrative charts whose own config names a variable of an older version."""
    found = []
    for row in narratives.itertuples():
        for dim in to_dict(row.full).get("dimensions") or []:
            if dim.get("variableId") in old_ids:
                parent = (
                    int(row.parentChartId)
                    if pd.notna(row.parentChartId)
                    else f"MDim view {row.parentMultiDimXChartConfigId}"
                )
                found.append({"id": int(row.id), "name": row.name, "parent": parent, "variable": dim["variableId"]})
    return found


def stale_faust(env, narratives: pd.DataFrame, new_ids: set[int]) -> list[dict]:
    """Narrative charts carrying the new variables whose pinned FAUST looks like a stale copy of the parent's (the
    upgrader only checks those it visited)."""
    from apps.indicator_upgrade.upgrade import _find_stale_faust_overrides

    return [
        {"id": int(row.id), "name": row.name, "field": field}
        for row, parent in with_parents(env, narratives, new_ids)
        for field, _, _ in _find_stale_faust_overrides(to_dict(row.patch), parent)
    ]


def outdated_narratives(env, narratives: pd.DataFrame, new_ids: set[int]) -> list[dict]:
    """Narrative charts carrying the new variables that take a text from the parent but still show an older one: the
    parent changed after they were last saved, which is the only time they take its text."""
    from apps.indicator_upgrade.upgrade import FAUST_FIELDS as INHERITED

    found = []
    for row, parent in with_parents(env, narratives, new_ids):
        full, patch = to_dict(row.full), to_dict(row.patch)
        fields = [f for f in INHERITED if f not in patch and (full.get(f) or "") != (parent.get(f) or "")]
        if fields:
            mine, parents = ({d.get("variableId") for d in c.get("dimensions") or []} for c in (full, parent))
            found.append({"id": int(row.id), "name": row.name, "fields": fields, "foreign": sorted(mine - parents)})
    return found


def with_parents(env, narratives: pd.DataFrame, new_ids: set[int]) -> list[tuple]:
    """(row, the parent's config) for each narrative chart that carries a new variable, itself or through its parent. A
    parent is a chart or a multidim view."""
    configs: dict[tuple[str, int], dict] = {}
    for column, query in PARENT_CONFIGS.items():
        ids = tuple(narratives[column].dropna().astype(int).unique().tolist())
        if ids:
            rows = env.read_sql(query, params={"ids": ids})
            configs |= {(column, int(r.id)): to_dict(r.config) for r in rows.itertuples()}
    found = []
    for row in narratives.itertuples():
        column = next((c for c in PARENT_CONFIGS if pd.notna(getattr(row, c))), None)
        parent = configs.get((column, int(getattr(row, column)))) if column else None
        variables = {d.get("variableId") for c in (to_dict(row.full), parent or {}) for d in c.get("dimensions") or []}
        if parent is not None and variables & new_ids:
            found.append((row, parent))
    return found


def charts_pinning_faust(charts: pd.DataFrame) -> list[dict]:
    found = []
    for row in charts.itertuples():
        fields = [f for f in FAUST_FIELDS if to_dict(row.patch).get(f)]
        if fields:
            found.append({"id": int(row.id), "slug": row.slug, "published": bool(row.published), "fields": fields})
    return sorted(found, key=lambda r: (not r["published"], r["slug"] or ""))


def to_dict(value) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, (str, bytes)) and value:
        return json.loads(value)
    return {}


def static_images(run: dict) -> list[str]:
    """The static images built from the dataset, and the pages that place one without any reference the sweep found."""
    folder = workbench(run["short_name"])
    dataset = f"{run['namespace']}/{run['new_version']}/{run['short_name']}"
    script = ROOT / ".claude/skills/update-dataset/scripts/find_static_images.py"
    found_path = folder / "static_images.json"
    result = subprocess.run(
        [sys.executable, str(script), dataset, "--json", str(found_path)],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={**os.environ},
    )
    if result.returncode != 0:
        return [f"- Static images NOT searched: {(result.stderr or result.stdout).strip()[-400:]}"]
    (folder / "static_images.md").write_text(result.stdout)
    images = json.loads(found_path.read_text())
    searched = images["searched"]
    lines = [
        f"- Static images: {len(images['found'])} name the dataset's source, of {searched['images']} on "
        f"{searched['pages']} page(s); {len(images['unreadable'])} had no readable text, so they weren't checked "
        "(static_images.md)"
    ]
    refs_path = folder / "references.json"
    refs = json.loads(refs_path.read_text()) if refs_path.exists() else []
    pages = unlinked_pages(images["found"], {str(r["surface_id"]) for r in refs})
    if pages:
        lines.append("- Pages that place such an image and link none of the charts (read them in the prose audit too):")
        lines += [f"  - {slug}: https://docs.google.com/document/d/{id_}/edit" for id_, slug in pages.items()]
    return lines


def unlinked_pages(found: list[dict], linked: set[str]) -> dict[str, str]:
    """{Google Doc id: slug} of the pages placing one of the images that no reference already leads to."""
    places = {str(p["surface_id"]): p["slug"] for image in found for p in image["places"]}
    return {id_: slug for id_, slug in sorted(places.items(), key=lambda kv: kv[1]) if id_ not in linked}


def sweep(run: dict) -> list[str]:
    """The find-chart-references sweep, once, for the step-7 audits to share."""
    dataset_id = run.get("dataset_id_new")
    if not dataset_id:
        return ["- Surface sweep skipped: no new dataset id (run `upsert`)."]
    folder = workbench(run["short_name"])
    script = ROOT / ".claude/skills/find-chart-references/scripts/find_references.py"
    command = [
        sys.executable, str(script), "--dataset-id", str(dataset_id), "--transitive",
        "--json", str(folder / "references.json"), "--gaps-json", str(folder / "reference_gaps.json"),
        "--markdown", str(folder / "references.md"),
        "--text-mentions", run.get("text_terms") or "", "--mentions-json", str(folder / "text_mentions.json"),
    ]  # fmt: skip
    result = subprocess.run(command, capture_output=True, text=True, cwd=ROOT, env={**os.environ})
    if result.returncode != 0:
        return [f"- Surface sweep failed: {(result.stderr or result.stdout).strip()[-500:]}"]
    refs = json.loads((folder / "references.json").read_text())
    gaps = json.loads((folder / "reference_gaps.json").read_text())
    counts = Counter(f"{r['surface']} {r['kind']}" for r in refs)
    lines = [f"- Surface sweep ({len(refs)} references; the step-7 audits read references.json):"]
    lines += [f"  - {name}: {n}" for name, n in counts.most_common()]
    mentions = json.loads((folder / "text_mentions.json").read_text())
    lines.append(
        f"  - {len(mentions)} more document(s) write about the topic with figures and link none of its charts: read the "
        "ones that may use this data in the referencing-prose audit (text_mentions.json)"
    )
    if gaps:
        lines.append(f"  - Coverage gaps ({len(gaps)}, an empty result there means unknown): reference_gaps.json")
    refs_path = folder / "references.json"
    dataset = f"{run['namespace']}/{run['new_version']}/{run['short_name']}"
    excluded = f"etl/steps/data/garden/{dataset}.excluded_countries.json"
    lines += [
        "- The audits' scripts, on this sweep:",
        f"  - `.venv/bin/python .claude/skills/check-hardcoded-years/scripts/audit_pins.py --branch {run['branch']} "
        f"--refs {refs_path} --dataset {dataset} --out {folder / 'hardcoded_years_audit.md'}`",
        f"  - `.venv/bin/python .claude/skills/check-empty-entities/scripts/audit_entities.py --branch {run['branch']} "
        f"--refs {refs_path} --excluded {excluded} --out {folder / 'empty_entities_audit.md'}`",
    ]
    return lines


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
