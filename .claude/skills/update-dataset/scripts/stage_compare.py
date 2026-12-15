"""Stage `compare` (steps 3, 4, 5 and 5-new): what changed between the old and the new version.

    update_step.py compare <short_name> snapshot                 # each snapshot file, old against new
    update_step.py compare <short_name> meadow [--rebuild-old]   # the built tables
    update_step.py compare <short_name> garden [--rebuild-old]
    update_step.py compare <short_name> grapher [--rebuild-old]

The snapshot comparison reads both files (pulling the old one from R2 when it isn't on disk) and reports size, sheets,
columns, rows, and the year and entity range. The table comparison reads both built datasets from `data/` and
reports, per table: columns and tables added or removed, rows, new and dropped combinations of the dimensions (a new
series in a long table adds rows, not columns), and per indicator the values that changed, counting a value present
on one side only as a change, with the year range, the entities and the latest values. A table in one version only is
described on its own, so its columns count as added or removed.

`--rebuild-old` first rebuilds the old version on the current catalog (`etlr --force --only`, meadow then garden), so
the comparison isn't polluted by drift in shared upstream datasets (population, regions, income groups) since the
old feather was built. Use it for garden; say in the PR when the drift itself is large.

Everything goes into `workbench/<short_name>/changes.md` (one section per comparison, replaced when re-run) and
`changes_<what>.json`. After meadow and garden are both compared, the garden section also sorts the added columns:
new in both (new indicators: warn the user, list them in the PR), new in meadow only (dropped by the pipeline: ask),
and added/removed pairs (likely renames: route them to the step-7 mapping).

Left to judgment: fixing the steps, what the changes mean, whether the structure verdict holds, which pairs are
renames, and whether a meadow step that selects a column subset hides new source columns.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from run_state import ROOT, RunError, need, read_run, step_uri, workbench

CHANGES = "changes.md"
# Columns that name the entity and the time of a row, in the order they are tried.
ENTITY_COLUMNS = ("country", "entity", "location", "cname", "country_name", "region", "iso3", "code", "group")
TIME_COLUMNS = ("year", "date", "period", "time")
# Relative tolerance below which two numbers are the same value.
TOLERANCE = 1e-9
# How many items a list shows before it's cut (the JSON keeps everything).
SHOWN = 15


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py compare", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("what", choices=["snapshot", "meadow", "garden", "grapher"])
    parser.add_argument("--rebuild-old", action="store_true", help="rebuild the old version on the current catalog")
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    folder = workbench(args.short_name)
    if args.what == "snapshot":
        result = compare_snapshots(run)
        section = render_snapshots(result)
    else:
        if args.rebuild_old:
            rebuild_old(run, args.what)
        result = compare_datasets(run, args.what)
        meadow = folder / "changes_meadow.json"
        if args.what == "garden" and meadow.exists():
            result["new_columns"] = sort_new_columns(json.loads(meadow.read_text()), result)
        section = render_dataset(args.what, result)

    (folder / f"changes_{args.what}.json").write_text(json.dumps(result, indent=1, default=str) + "\n")
    write_section(folder / CHANGES, args.what, section)
    print(section)
    print(f"\nWritten to {folder / CHANGES} (full detail in changes_{args.what}.json).")
    return 0


# Snapshots.


def compare_snapshots(run: dict) -> list[dict]:
    from etl.snapshot import Snapshot

    new = need(run, "new_version")[0]
    pairs = []
    for uri in run.get("snapshots", []):
        path = uri.partition("://")[2]
        ns, version, file = path.split("/")
        if version == new:
            continue
        old_snap, new_snap = Snapshot(f"{ns}/{version}/{file}"), None
        if (ROOT / f"snapshots/{ns}/{new}/{file}.dvc").exists():
            new_snap = Snapshot(f"{ns}/{new}/{file}")
        pairs.append(compare_snapshot_pair(old_snap, new_snap, file))
    return pairs


def compare_snapshot_pair(old, new, file: str) -> dict:
    result = {"file": file, "old_version": old.m.version, "new_version": new.m.version if new else None}
    if new is None:
        result["note"] = "no new .dvc for this file: not updated, or renamed"
        return result
    for side, snap in (("old", old), ("new", new)):
        if not Path(snap.path).exists():
            try:
                snap.pull(force=False)
            except Exception as e:  # The old file may be gone from R2, or need credentials.
                result[f"{side}_error"] = f"couldn't pull: {e}"
    if "old_error" in result or "new_error" in result:
        return result
    result["size"] = [Path(old.path).stat().st_size, Path(new.path).stat().st_size]
    frames_old, frames_new = read_frames(old), read_frames(new)
    if frames_old is None or frames_new is None:
        result["note"] = "not a table pandas reads: compare by hand"
        return result
    result["sheets_added"] = sorted(set(frames_new) - set(frames_old))
    result["sheets_removed"] = sorted(set(frames_old) - set(frames_new))
    # A sheet in one file only is set against an empty one, so its columns and rows are listed too.
    empty = pd.DataFrame()
    result["sheets"] = {
        name: describe_pair(frames_old.get(name, empty), frames_new.get(name, empty))
        for name in {**frames_new, **frames_old}
    }
    return result


def read_frames(snap) -> dict[str, pd.DataFrame] | None:
    """Every table in the snapshot file, by sheet name ('' for a single table), or None when it isn't one."""
    path = Path(snap.path)
    suffix = path.suffix.lower()
    try:
        if suffix in {".xlsx", ".xls", ".xlsm"}:
            return pd.read_excel(path, sheet_name=None)
        if suffix in {".csv", ".tsv", ".txt"}:
            return {"": pd.read_csv(path, sep=None, engine="python")}
        if suffix in {".parquet", ".feather", ".dta", ".json"}:
            return {"": pd.DataFrame(snap.read())}
    except Exception:
        return None
    return None


def describe_pair(old: pd.DataFrame, new: pd.DataFrame) -> dict:
    """Shape of two versions of one raw table: columns, rows, and the time and entity coverage."""
    result = {
        "rows": [len(old), len(new)],
        "columns_added": [str(c) for c in new.columns if c not in old.columns],
        "columns_removed": [str(c) for c in old.columns if c not in new.columns],
    }
    pairs = {}
    for side, frame in (("old", old), ("new", new)):
        cols = {str(c).lower(): c for c in frame.columns}
        time = next((cols[c] for c in TIME_COLUMNS if c in cols), None)
        entity = next((cols[c] for c in ENTITY_COLUMNS if c in cols), None)
        if time is not None and frame[time].notna().any():
            values = frame[time].dropna()
            result[f"{side}_time"] = [str(values.min()), str(values.max())]
        if entity is not None:
            result[f"{side}_entities"] = int(frame[entity].nunique())
        if entity is not None and time is not None:
            pairs[side] = set(zip(frame[entity].astype(str), frame[time].astype(str)))
    if len(pairs) == 2:
        result["entity_times_added"] = sorted(pairs["new"] - pairs["old"])
        result["entity_times_removed"] = sorted(pairs["old"] - pairs["new"])
    return result


def by_entity(pairs: list) -> str:
    """Entity-years grouped by entity, as `Finland 1989-2024 (28)`: readable where a flat list of pairs isn't."""
    groups: dict[str, list[str]] = {}
    for entity, time in pairs:
        groups.setdefault(entity, []).append(time)
    parts = [
        f"{entity} {min(times)}" + (f"-{max(times)} ({len(times)})" if len(times) > 1 else "")
        for entity, times in sorted(groups.items())
    ]
    return "; ".join(parts[:40]) + (f"; ... ({len(parts) - 40} more entities)" if len(parts) > 40 else "")


def render_snapshots(pairs: list[dict]) -> str:
    lines = ["## Snapshot", ""]
    if not pairs:
        lines.append("No snapshot of the chain moved to the new version.")
    for p in pairs:
        lines.append(f"### `{p['file']}` ({p['old_version']} -> {p['new_version']})")
        for key in ("note", "old_error", "new_error"):
            if key in p:
                lines.append(f"- {p[key]}")
        if "size" in p:
            old, new = p["size"]
            change = f" ({(new - old) / old:+.0%})" if old else ""
            lines.append(f"- Size: {old:,} -> {new:,} bytes{change}")
        for key, label in (("sheets_added", "Sheets added"), ("sheets_removed", "Sheets removed")):
            if p.get(key):
                lines.append(f"- {label}: {', '.join(p[key])}")
        for name, sheet in p.get("sheets", {}).items():
            prefix = f"Sheet `{name}`: rows" if name else "Rows"
            lines.append(f"- {prefix} {sheet['rows'][0]:,} -> {sheet['rows'][1]:,}")
            for key, label in (("columns_added", "columns added"), ("columns_removed", "columns removed")):
                if sheet[key]:
                    lines.append(f"  - {label}: {cut(sheet[key])}")
            for key, label in (("time", "time range"), ("entities", "entities")):
                if f"old_{key}" in sheet or f"new_{key}" in sheet:
                    old_value, new_value = (sheet.get(f"{side}_{key}") for side in ("old", "new"))
                    old_value, new_value = (
                        " to ".join(v) if isinstance(v, list) else v for v in (old_value, new_value)
                    )
                    lines.append(f"  - {label.capitalize()}: {old_value} -> {new_value}")
            for key, label in (
                ("entity_times_added", "Entity-years added"),
                ("entity_times_removed", "Entity-years removed"),
            ):
                if sheet.get(key):
                    lines.append(f"  - {label} ({len(sheet[key])}): {by_entity(sheet[key])}")
        lines.append("")
    return "\n".join(lines).rstrip()


# Built datasets.


def rebuild_old(run: dict, channel: str) -> None:
    """Rebuild the old version's steps of this channel (and its meadow, for garden) that exist in the active DAG: a
    garden built from other gardens has no meadow, and a chain can mix versions (that meadow is already on disk)."""
    from etl.dag_helpers import load_dag

    dag = load_dag()
    uris = []
    for c in ["meadow", "garden"] if channel == "garden" else [channel]:
        try:
            uris.append(step_uri(run, c, "old_version", dag))  # data-private:// for a private dataset
        except RunError as e:
            if c == channel:
                sys.exit(f"{e}, so it can't be rebuilt: compare without --rebuild-old.")
    for uri in uris:
        print(f"Rebuilding {uri} on the current catalog...")
        result = subprocess.run(
            [str(ROOT / ".venv/bin/etlr"), uri, "--force", "--only"], cwd=ROOT, capture_output=True, text=True
        )
        if result.returncode != 0:
            sys.exit(f"Rebuilding {uri} failed:\n{(result.stdout + result.stderr)[-2000:]}")


def compare_datasets(run: dict, channel: str) -> dict:
    from owid.catalog import Dataset

    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    paths = {v: ROOT / f"data/{channel}/{namespace}/{v}/{short_name}" for v in (old, new)}
    missing = [v for v, path in paths.items() if not (path / "index.json").exists()]
    if missing:
        sys.exit(
            "Not built: "
            + "; ".join(
                f"the {'old' if v == old else 'new'} version, `PREFER_DOWNLOAD=1 .venv/bin/etlr "
                f"data://{channel}/{namespace}/{v}/{short_name}`"
                for v in missing
            )
            + ". Build it, then compare (the new version once its step runs cleanly; the old one with --rebuild-old)."
        )
    ds_old, ds_new = Dataset(paths[old]), Dataset(paths[new])
    result = {
        "channel": channel,
        "versions": [old, new],
        "tables_added": sorted(set(ds_new.table_names) - set(ds_old.table_names)),
        "tables_removed": sorted(set(ds_old.table_names) - set(ds_new.table_names)),
        "tables": {},
    }
    for name in [*ds_new.table_names, *result["tables_removed"]]:
        old_table, new_table = (
            ds.read(name, reset_index=False, safe_types=False) if name in ds.table_names else None
            for ds in (ds_old, ds_new)
        )
        if old_table is None:
            result["tables"][name] = describe_added_table(new_table)
        elif new_table is None:
            result["tables"][name] = describe_removed_table(old_table)
        else:
            result["tables"][name] = compare_tables(old_table, new_table)
    return result


def describe_added_table(new: pd.DataFrame) -> dict:
    """A table only the new version has: all its columns are added. Its rows aren't listed as added entity-years."""
    new = pd.DataFrame(new)
    result = compare_tables(new.iloc[:0, :0], new)
    for key in ("indicators", "note", "entity_times_added", "entity_times_removed"):
        result.pop(key, None)
    return {**result, "status": "added"}


def describe_removed_table(old: pd.DataFrame) -> dict:
    """A table only the old version has: all its columns are removed."""
    return {
        "status": "removed",
        "index": [n for n in old.index.names if n is not None],
        "rows": [len(old), 0],
        "columns_added": [],
        "columns_removed": list(old.columns),
    }


def compare_tables(old: pd.DataFrame, new: pd.DataFrame) -> dict:
    """Two versions of a built table, indexed by its dimensions."""
    old, new = pd.DataFrame(old), pd.DataFrame(new)
    index = [n for n in new.index.names if n is not None]
    result = {
        "index": index,
        "rows": [len(old), len(new)],
        "columns_added": [c for c in new.columns if c not in old.columns],
        "columns_removed": [c for c in old.columns if c not in new.columns],
    }
    # Coverage is compared on index levels both versions have: a level renamed or added (`location` to `country`,
    # `date` to `year`) would make the old index raise, so it is reported instead.
    old_index = [n for n in old.index.names if n is not None]
    time = next((n for n in index if n in TIME_COLUMNS and n in old_index), None)
    entity = entity_level(index, time, old_index)
    if old_index != index:
        result["index_changed"] = [old_index, index]
    dims = [n for n in index if n not in (entity, time)]
    if dims and list(old.index.names) == list(new.index.names):
        combos_old = set(old.index.to_frame(index=False)[dims].astype(str).itertuples(index=False, name=None))
        combos_new = set(new.index.to_frame(index=False)[dims].astype(str).itertuples(index=False, name=None))
        result["dimension_combinations_added"] = sorted(combos_new - combos_old)
        result["dimension_combinations_removed"] = sorted(combos_old - combos_new)
    if entity:
        e_old = set(old.index.get_level_values(entity).astype(str))
        e_new = set(new.index.get_level_values(entity).astype(str))
        result["entities_added"], result["entities_removed"] = sorted(e_new - e_old), sorted(e_old - e_new)
    if time:
        result["time"] = [time_range(old, time), time_range(new, time)]
    if entity and time:
        # New entity-years: usually the new data points of the release.
        pairs_old = set(
            zip(old.index.get_level_values(entity).astype(str), old.index.get_level_values(time).astype(str))
        )
        pairs_new = set(
            zip(new.index.get_level_values(entity).astype(str), new.index.get_level_values(time).astype(str))
        )
        result["entity_times_added"] = sorted(pairs_new - pairs_old)
        result["entity_times_removed"] = sorted(pairs_old - pairs_new)

    common = [c for c in new.columns if c in old.columns]
    if list(old.index.names) == list(new.index.names) and not old.index.has_duplicates and not new.index.has_duplicates:
        joined_old, joined_new = old[common].align(new[common], join="outer")
        result["indicators"] = {c: compare_values(joined_old[c], joined_new[c]) for c in common}
    else:
        result["note"] = "the index changed or has duplicates: values weren't compared row by row"
    new_time = next((n for n in index if n in TIME_COLUMNS), None)
    new_entity = entity_level(index, new_time)
    if new_time and new_entity:
        result["latest"] = latest_values(new, new_time, new_entity)
    return result


def entity_level(index: list[str], time: str | None, old_index: list[str] | None = None) -> str | None:
    """The entity level: a known entity name (`country`, `group`, ...), else the first other non-time level (a survey
    keyed by respondent group). With `old_index`, only a level both versions have."""
    candidates = [n for n in index if n != time and (old_index is None or n in old_index)]
    return next((n for n in candidates if n in ENTITY_COLUMNS), candidates[0] if candidates else None)


def time_range(frame: pd.DataFrame, time: str) -> list[str]:
    values = frame.index.get_level_values(time)
    if isinstance(values.dtype, pd.CategoricalDtype):  # an unordered categorical (ISO date strings) has no min
        values = values.astype(str)
    return [str(values.min()), str(values.max())] if len(values) else []


def compare_values(old: pd.Series, new: pd.Series) -> dict:
    """Changed values of one indicator over the union of rows. A value present on one side only is a change: a
    tolerance test alone reads NaN as 'not different' and hides it."""
    only_old = old.notna() & new.isna()
    only_new = old.isna() & new.notna()
    both = old.notna() & new.notna()
    result = {
        "only_old": int(only_old.sum()),
        "only_new": int(only_new.sum()),
        "changed": 0,
        "max_relative_change": None,
    }
    if both.any():
        a, b = old[both], new[both]
        if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
            a, b = a.astype(float), b.astype(float)
            scale = np.maximum(np.abs(a), np.abs(b))
            diff = np.abs(a - b)
            changed = diff > TOLERANCE * np.where(scale == 0, 1, scale)
            result["changed"] = int(changed.sum())
            relative = (diff / np.abs(a))[changed & (a != 0)]
            if len(relative):
                result["max_relative_change"] = float(relative.max())
                where = relative.idxmax()
                result["largest_change"] = {
                    "row": [str(x) for x in np.atleast_1d(where)],
                    "old": float(a[where]),
                    "new": float(b[where]),
                    "relative": float((b[where] - a[where]) / abs(a[where])),
                }
        else:
            result["changed"] = int((a.astype(str) != b.astype(str)).sum())
    return result


def latest_values(frame: pd.DataFrame, time: str, entity: str, entities: int = 5) -> dict:
    """A few values of each numeric indicator in the latest time, for the report to the user."""
    times = frame.index.get_level_values(time)
    if isinstance(times.dtype, pd.CategoricalDtype):  # an unordered categorical (ISO date strings) has no max
        times = times.astype(str)
    latest = times.max()
    rows = frame[times == latest]
    found = {"time": str(latest), "values": {}}
    for column in rows.select_dtypes("number").columns[:10]:
        values = rows[column].dropna()
        if len(values):
            sample = values.head(entities)
            found["values"][column] = {
                str(dict(zip(rows.index.names, i))[entity]) if isinstance(i, tuple) else str(i): float(v)
                for i, v in sample.items()
            }
    return found


def sort_new_columns(meadow: dict, garden: dict) -> dict:
    """5-new: the added columns of meadow and garden, sorted into new indicators, columns the pipeline drops, and
    added/removed pairs that may be renames. A column removed from one table and added to another (a renamed table)
    moved: it isn't new, but stays among the possible renames, since step 7 pairs indicators within a table."""
    added_meadow, removed_meadow = changed_columns(meadow)
    added_garden, removed_garden = changed_columns(garden)
    new_meadow, new_garden = added_meadow - removed_meadow, added_garden - removed_garden
    return {
        "new_in_meadow_and_garden": sorted(new_meadow & new_garden),
        "new_in_garden_only": sorted(new_garden - new_meadow),
        "new_in_meadow_dropped_in_garden": sorted(new_meadow - added_garden),
        "possible_renames": {"added": sorted(added_garden), "removed": sorted(removed_garden)}
        if removed_garden and added_garden
        else {},
    }


def changed_columns(channel: dict) -> tuple[set[str], set[str]]:
    """The columns added and removed across a channel's tables."""
    tables = channel["tables"].values()
    return {c for t in tables for c in t["columns_added"]}, {c for t in tables for c in t["columns_removed"]}


def render_dataset(channel: str, r: dict) -> str:
    lines = [f"## {channel.capitalize()} ({r['versions'][0]} -> {r['versions'][1]})", ""]
    for key, label in (("tables_added", "Tables added"), ("tables_removed", "Tables removed")):
        if r[key]:
            lines.append(f"- {label}: {', '.join(r[key])}")
    for name, t in r["tables"].items():
        status = f"{t['status']}; " if t.get("status") else ""
        lines.append(f"### Table `{name}` ({status}index: {', '.join(t['index'])})")
        lines.append(f"- Rows: {t['rows'][0]:,} -> {t['rows'][1]:,}")
        if t.get("time"):
            old_time, new_time = (" to ".join(span) or "none" for span in t["time"])
            lines.append(f"- Time: {old_time} -> {new_time}")
        for key, label in (
            ("columns_added", "Columns added"),
            ("columns_removed", "Columns removed"),
            ("dimension_combinations_added", "Dimension combinations added"),
            ("dimension_combinations_removed", "Dimension combinations removed"),
            ("entities_added", "Entities added"),
            ("entities_removed", "Entities removed"),
        ):
            if t.get(key):
                lines.append(f"- {label} ({len(t[key])}): {cut(t[key])}")
        for key, label in (
            ("entity_times_added", "Entity-years added"),
            ("entity_times_removed", "Entity-years removed"),
        ):
            if t.get(key):
                lines.append(f"- {label} ({len(t[key])}): {by_entity(t[key])}")
        if t.get("index_changed"):
            lines.append(f"- Index changed: {', '.join(t['index_changed'][0])} -> {', '.join(t['index_changed'][1])}")
        if t.get("note"):
            lines.append(f"- {t['note']}")
        indicators = t.get("indicators", {})
        added = {c: v for c, v in indicators.items() if v["only_new"] and not v["changed"] and not v["only_old"]}
        changed = {c: v for c, v in indicators.items() if v["changed"] or v["only_old"]}
        unchanged = len(indicators) - len(changed) - len(added)
        if added:
            lines.append(
                f"- Indicators with values only added, none changed or removed ({len(added)}): "
                + ", ".join(f"`{c}` (+{v['only_new']:,})" for c, v in list(added.items())[:SHOWN])
                + (f", and {len(added) - SHOWN} more" if len(added) > SHOWN else "")
            )
        if changed:
            lines.append(f"- Indicators with changed values ({len(changed)}; {unchanged} unchanged):")
            ranked = sorted(changed.items(), key=lambda kv: -(kv[1]["max_relative_change"] or 0))
            for column, v in ranked[:SHOWN]:
                largest = v.get("largest_change")
                detail = (
                    f"; largest {largest['old']:.6g} -> {largest['new']:.6g} ({largest['relative']:+.2%}) at "
                    f"{', '.join(largest['row'])}"
                    if largest
                    else ""
                )
                lines.append(
                    f"  - `{column}`: {v['changed']:,} changed, {v['only_old']:,} only in old, {v['only_new']:,} only in new{detail}"
                )
            if len(ranked) > SHOWN:
                lines.append(f"  - ... and {len(ranked) - SHOWN} more (changes_{channel}.json)")
        elif "indicators" in t and not added:
            lines.append(f"- No value changed in the {unchanged} indicator(s) both versions share.")
        lines.append("")
    if r.get("new_columns"):
        n = r["new_columns"]
        lines.append("### New columns (5-new)")
        lines.append(f"- New indicators (in meadow and garden): {cut(n['new_in_meadow_and_garden']) or 'none'}")
        if n["new_in_meadow_dropped_in_garden"]:
            lines.append(
                f"- New in meadow, dropped by garden (ask the user): {cut(n['new_in_meadow_dropped_in_garden'])}"
            )
        if n["new_in_garden_only"]:
            lines.append(f"- New in garden only (derived in garden): {cut(n['new_in_garden_only'])}")
        if n["possible_renames"]:
            lines.append(
                f"- Added and removed together, possibly renames (route to the step-7 mapping): "
                f"+{cut(n['possible_renames']['added'])} / -{cut(n['possible_renames']['removed'])}"
            )
    return "\n".join(lines).rstrip()


def cut(items: list) -> str:
    shown = ", ".join(f"`{i}`" if not isinstance(i, tuple) else str(i) for i in items[:SHOWN])
    return shown + (f", ... ({len(items) - SHOWN} more)" if len(items) > SHOWN else "")


def write_section(path: Path, name: str, section: str) -> None:
    """Replace this comparison's section of changes.md, keeping the others, in pipeline order."""
    order = ["snapshot", "meadow", "garden", "grapher"]
    sections = {}
    if path.exists():
        for block in re.split(r"(?m)^(?=## )", path.read_text()):
            head = block.split("\n", 1)[0][3:].split(" ")[0].lower()
            if head in order:
                sections[head] = block.rstrip()
    sections[name] = section
    path.write_text("# Changes in this update\n\n" + "\n\n".join(sections[k] for k in order if k in sections) + "\n")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
