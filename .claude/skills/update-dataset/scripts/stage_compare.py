"""Stage `compare` (steps 3, 4, 5 and 5-new): what changed between the old and the new version.

    update_step.py compare <short_name> snapshot                 # each snapshot file, old against new
    update_step.py compare <short_name> meadow [--rebuild-old | --old-published]   # the built tables
    update_step.py compare <short_name> garden [--rebuild-old | --old-published] [--rebuild-new]
    update_step.py compare <short_name> grapher [--rebuild-old | --old-published]

The snapshot comparison first compares the md5 of the two `.dvc` files: identical bytes are reported as such, and
nothing is read (an identical file isn't "no new data": see reference/snapshot.md). Otherwise it reads both files
(pulling the old one from R2 when it isn't on disk), the tables inside a `.zip` included, and reports size, sheets,
columns, rows, the year and entity range, the labels added to or removed from each text column, and, when the text and
time columns identify a row, how many values changed per year; when nothing identifies a row it says the values weren't
compared. The table comparison reads both built datasets from `data/` and
reports, per table: columns and tables added or removed, rows, new and dropped combinations of the dimensions (a new
series in a long table adds rows, not columns), and per indicator the values that changed, counting a value present
on one side only as a change, with the year range, the entities and the latest values. A table in one version only is
described on its own, so its columns count as added or removed.

The stage stops when the new version's build is older than its code, metadata or inputs: the comparison would describe the
step before the last edit. `--rebuild-new` (meadow, garden, grapher) rebuilds it, and first reports what the edit itself
changed: per indicator, the values lost, gained and changed against the build that was on disk, with entities and years
(`edit_<what>.md`). Use it after each edit, to see whether the edit did only what it should.

`--rebuild-old` first rebuilds the old version on the current catalog (`etlr --force --only` with `PREFER_DOWNLOAD=0`,
so it is built and not downloaded; meadow then garden), so the comparison isn't polluted by drift in shared upstream
datasets (population, regions, income groups) since the old feather was built. Use it for garden; say in the PR when
the drift itself is large. Before the rebuild overwrites it, the old build on disk is set aside and compared with the
rebuild: an indicator that lost or gained non-null values there is drift upstream, an edit to the old step since that
build, or a regression in shared code, and a regression affects both rebuilt versions alike, so the main comparison
can't show it.

`--old-published` compares with the published old version instead, downloaded from the catalog: what readers see today,
drift included.

Everything goes into `workbench/<short_name>/changes.md` (one section per comparison, replaced when re-run) and
`changes_<what>.json`. After meadow and garden are both compared, the garden section also sorts the added columns:
new in both (new indicators: warn the user, list them in the PR), new in meadow only (dropped by the pipeline: ask),
and added/removed pairs (likely renames: route them to the step-7 mapping).

Left to judgment: fixing the steps, what the changes mean, whether the structure verdict holds, which pairs are
renames, and whether a meadow step that selects a column subset hides new source columns.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

# The published build is fetched by the skill that compares with it most, `/fact-check-dataset`.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "fact-check-dataset/scripts"))
import published_dataset  # noqa: E402
from run_state import ROOT, RunError, need, previous_file, read_run, shorten, step_uri, workbench

CHANGES = "changes.md"
# Columns that name the entity and the time of a row, in the order they are tried.
ENTITY_COLUMNS = ("country", "entity", "location", "cname", "country_name", "region", "iso3", "code", "group")
TIME_COLUMNS = ("year", "date", "period", "time")
# Relative tolerance below which two numbers are the same value.
TOLERANCE = 1e-9
# How many items a list shows before it's cut (the JSON keeps everything).
SHOWN = 15
# A text column with more distinct values than this holds free text or ids, not labels.
MAX_LABELS = 20_000
YEAR = re.compile(r"(?:19|20)\d\d")
# The row number, while two raw files are matched; a name no file uses.
ROW = "\0row"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py compare", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("what", choices=["snapshot", "meadow", "garden", "grapher"])
    old = parser.add_mutually_exclusive_group()
    old.add_argument("--rebuild-old", action="store_true", help="rebuild the old version on the current catalog")
    old.add_argument("--old-published", action="store_true", help="compare with the published old version")
    parser.add_argument(
        "--rebuild-new", action="store_true", help="rebuild the new version first, and report what that changed in it"
    )
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    folder = workbench(args.short_name)
    if args.what == "snapshot":
        result = compare_snapshots(run)
        section = render_snapshots(result)
    else:
        drift = None
        if args.rebuild_new:
            report = rebuild_new(run, args.what, folder)
            print(shorten(report, folder / f"edit_{args.what}.md") + "\n")
        elif problem := stale_build(run, args.what):
            sys.exit(problem)
        if args.old_published:
            published_dataset.fetch("/".join([args.what, *need(run, "namespace", "old_version", "short_name")]))
        elif args.rebuild_old:
            drift = rebuild_old(run, args.what)
        result = compare_datasets(run, args.what)
        result["old_side"] = "published" if args.old_published else "rebuilt" if args.rebuild_old else "on disk"
        if drift is not None:
            result["old_build"] = drift
        meadow = folder / "changes_meadow.json"
        if args.what == "garden" and meadow.exists():
            result["new_columns"] = sort_new_columns(json.loads(meadow.read_text()), result)
        section = render_dataset(args.what, result)

    (folder / f"changes_{args.what}.json").write_text(json.dumps(result, indent=1, default=str) + "\n")
    write_section(folder / CHANGES, args.what, section)
    print(section)
    print(f"\nWritten to {folder / CHANGES} (full detail in changes_{args.what}.json).")
    if args.what == "snapshot" and result and all(p.get("identical") for p in result):
        print(
            "\nEvery snapshot file is byte-identical to the old version's. Check the producer's newest channel for a "
            "later release (reference/snapshot.md), then stop and ask the user whether the update is still worth doing."
        )
    return 0


# Snapshots.


def old_snapshot(run: dict, uri: str, scratch: Path):
    """Keep the original URI for the data cache and R2. Only the deleted .dvc needs a temporary path."""
    from etl.snapshot import Snapshot

    if any(part in {"", ".", ".."} for part in uri.split("/")):
        raise RunError(f"Invalid snapshot path: {uri}")
    metadata = ROOT / "snapshots" / f"{uri}.dvc"
    if metadata.is_file():
        return Snapshot(uri)
    data = previous_file(run, metadata)
    if data is None:
        raise RunError(f"Cannot compare {uri} without its old .dvc in the checkout or the initial update commit.")

    class ArchivedSnapshot(Snapshot):
        @property
        def metadata_path(self) -> Path:
            return scratch / f"{self.uri}.dvc"

    restored = scratch / f"{uri}.dvc"
    restored.parent.mkdir(parents=True, exist_ok=True)
    restored.write_bytes(data)
    return ArchivedSnapshot(uri)


def compare_snapshots(run: dict) -> list[dict]:
    from etl.snapshot import Snapshot

    new = need(run, "new_version")[0]
    pairs = []
    for uri in run.get("snapshots", []):
        path = uri.partition("://")[2]
        ns, version, file = path.split("/")
        if version == new:
            continue
        new_snap = Snapshot(f"{ns}/{new}/{file}") if (ROOT / f"snapshots/{ns}/{new}/{file}.dvc").exists() else None
        with tempfile.TemporaryDirectory() as scratch:
            old_snap = old_snapshot(run, path, Path(scratch))
            pairs.append(compare_snapshot_pair(old_snap, new_snap, file))
    return pairs


def compare_snapshot_pair(old, new, file: str) -> dict:
    result = {"file": file, "old_version": old.m.version, "new_version": new.m.version if new else None}
    if new is None:
        result["note"] = "no new .dvc for this file: not updated, or renamed"
        return result
    md5 = [dvc_md5(old), dvc_md5(new)]
    if md5[1] is None:
        result["note"] = "the new .dvc has no `outs` yet: run `etls` on it, then compare"
        return result
    if md5[0] == md5[1]:
        result["identical"] = md5[1]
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
        result["note"] = "the bytes differ, and the file isn't a table pandas reads: compare by hand"
        return result
    unread = sorted({m for frames in (frames_old, frames_new) for m in frames.pop(UNREAD, [])})
    if unread:
        result["unread"] = unread
    result["sheets_added"] = sorted(set(frames_new) - set(frames_old))
    result["sheets_removed"] = sorted(set(frames_old) - set(frames_new))
    # A sheet in one file only is set against an empty one, so its columns and rows are listed too.
    empty = pd.DataFrame()
    result["sheets"] = {
        name: describe_pair(frames_old.get(name, empty), frames_new.get(name, empty))
        for name in {**frames_new, **frames_old}
    }
    return result


def dvc_md5(snap) -> str | None:
    """The md5 the `.dvc` records for the snapshot's file, or None before `etls` has run."""
    outs = getattr(snap.m, "outs", None) or []
    return outs[0].get("md5") if outs else None


EXCEL_SUFFIXES = {".xlsx", ".xls", ".xlsm"}
DELIMITED_SUFFIXES = {".csv", ".tsv", ".txt"}
# Key under which `read_frames` lists the members of an archive it couldn't read as tables.
UNREAD = "\0unread"


def read_frames(snap) -> dict[str, pd.DataFrame] | None:
    """Every table in the snapshot file, by sheet name ('' for a single table), or None when it isn't one. A `.zip`
    gives the tables of its members, by member name (and sheet), plus under `UNREAD` the members that aren't tables."""
    path = Path(snap.path)
    suffix = path.suffix.lower()
    try:
        if suffix == ".zip":
            return read_archive(path)
        if suffix in EXCEL_SUFFIXES | DELIMITED_SUFFIXES:
            return read_tables(path, suffix)
        if suffix in {".parquet", ".feather", ".dta", ".json"}:
            return {"": pd.DataFrame(snap.read())}
    except Exception:
        return None
    return None


def read_tables(source, suffix: str) -> dict[str, pd.DataFrame]:
    """The tables of one spreadsheet or delimited file (a path, or bytes in memory), by sheet name."""
    if suffix in EXCEL_SUFFIXES:
        return {str(sheet): frame for sheet, frame in pd.read_excel(source, sheet_name=None).items()}
    data = source.getvalue() if isinstance(source, io.BytesIO) else Path(source).read_bytes()
    try:
        # Sniffed from the first lines, so the fast parser can read a file of millions of rows.
        sep = csv.Sniffer().sniff(data[:65536].decode("utf-8", "replace"), delimiters=",;\t|").delimiter
    except csv.Error:
        sep = ","
    try:
        return {"": pd.read_csv(io.BytesIO(data), sep=sep, low_memory=False)}
    except UnicodeDecodeError:
        return {"": pd.read_csv(io.BytesIO(data), sep=sep, low_memory=False, encoding="latin-1")}


def read_archive(path: Path) -> dict | None:
    frames: dict = {}
    unread = []
    with zipfile.ZipFile(path) as archive:
        for member in sorted(n for n in archive.namelist() if not n.endswith("/")):
            suffix = Path(member).suffix.lower()
            if suffix not in EXCEL_SUFFIXES | DELIMITED_SUFFIXES:
                unread.append(member)
                continue
            try:
                tables = read_tables(io.BytesIO(archive.read(member)), suffix)
            except Exception as e:  # one unreadable member doesn't hide the others
                unread.append(f"{member} ({type(e).__name__})")
                continue
            for sheet, frame in tables.items():
                frames[member + (f" [{sheet}]" if sheet else "")] = frame
    if not frames:
        return None
    frames[UNREAD] = unread
    return frames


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
    if len(old) and len(new):
        result["labels"] = label_changes(old, new)
        result["values"] = raw_value_changes(old, new)
    return result


def label_changes(old: pd.DataFrame, new: pd.DataFrame) -> dict:
    """The labels each text column gained and lost: {column: {"added": [...], "removed": [...]}}. A relabeled category
    breaks a garden step that names it, and shows in neither the row count nor the columns."""
    changes = {}
    for column in text_columns(old, new):
        before, after = (set(f[column].dropna().astype(str).unique()) for f in (old, new))
        if len(before | after) > MAX_LABELS:
            continue
        if before != after:
            changes[str(column)] = {"added": sorted(after - before), "removed": sorted(before - after)}
    return changes


def text_columns(old: pd.DataFrame, new: pd.DataFrame) -> list:
    """The columns of both files that hold text, time columns left out."""
    is_text = lambda s: not pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_datetime64_any_dtype(s)  # noqa: E731
    return [
        c
        for c in new.columns
        if c in old.columns and str(c).lower() not in TIME_COLUMNS and is_text(old[c]) and is_text(new[c])
    ]


def raw_value_changes(old: pd.DataFrame, new: pd.DataFrame) -> dict:
    """How many values changed between two raw files, per time and per column, on the rows both have. Rows are matched
    on the fewest text and time columns that identify one; {"note": why} when none do."""
    time = next((c for c in new.columns if str(c).lower() in TIME_COLUMNS and c in old.columns), None)
    texts = text_columns(old, new)
    candidates = [*texts, *([time] if time is not None else [])]
    before, after, labels = coded(old, new, candidates)
    key = row_key(before, after, candidates)
    if key is None:
        return {"note": "values not compared: no set of text and time columns identifies a row in both files"}
    numeric = [
        c
        for c in new.columns
        if c in old.columns
        and c not in candidates
        and pd.api.types.is_numeric_dtype(old[c])
        and pd.api.types.is_numeric_dtype(new[c])
    ]
    before[ROW], after[ROW] = range(len(old)), range(len(new))
    matched = before[[*key, ROW]].merge(after[[*key, ROW]], on=key, suffixes=("_old", "_new"))
    result = {
        "key": [str(k) for k in key],
        "rows_matched": len(matched),
        "rows_only_old": len(old) - len(matched),
        "rows_only_new": len(new) - len(matched),
        "by_column": {},
        "by_time": {},
    }
    rows_old, rows_new = matched[f"{ROW}_old"], matched[f"{ROW}_new"]
    by_time: dict[str, list[int]] = {}
    for column in numeric:
        x = old[column].iloc[rows_old].astype(float).reset_index(drop=True)
        y = new[column].iloc[rows_new].astype(float).reset_index(drop=True)
        scale = np.maximum(x.abs(), y.abs()).replace(0, 1)
        changed = ((x - y).abs() > TOLERANCE * scale) | (x.isna() != y.isna())
        # A column that didn't change (a numeric code) stays out of the totals per time, which are about values.
        if not changed.any():
            continue
        result["by_column"][str(column)] = int(changed.sum())
        filled = x.notna() | y.notna()
        if YEAR.fullmatch(str(column)):  # a wide file: one column per year
            by_time[str(column)] = [int(changed.sum()), int(filled.sum())]
        elif time is not None and time in key:
            counts = pd.DataFrame({"changed": changed, "filled": filled}).groupby(matched[time]).sum()
            for code, n in counts.iterrows():
                total = by_time.setdefault(str(labels[time][code]), [0, 0])
                total[0] += int(n["changed"])
                total[1] += int(n["filled"])
    result["by_time"] = {t: n for t, n in sorted(by_time.items()) if n[0]}
    return result


def coded(old: pd.DataFrame, new: pd.DataFrame, columns: list) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """The columns of both files as integers, the same for the same label, with the labels of each column: matching rows
    of a file with millions of them on text takes minutes."""
    before, after, labels = {}, {}, {}
    for column in columns:
        codes, labels[column] = pd.factorize(pd.concat([old[column], new[column]], ignore_index=True).astype(str))
        before[column], after[column] = codes[: len(old)], codes[len(old) :]
    return pd.DataFrame(before), pd.DataFrame(after), labels


def row_key(old: pd.DataFrame, new: pd.DataFrame, columns: list) -> list | None:
    """The fewest of `columns` that identify a row in both files, or None. Columns whose labels changed are dropped
    first, so that a relabeled category with an unchanged code still matches."""
    unique = lambda c: not old.duplicated(c).any() and not new.duplicated(c).any()  # noqa: E731
    if not columns or not unique(columns):
        return None
    differs = lambda c: len(set(old[c].unique()) ^ set(new[c].unique()))  # noqa: E731
    key = list(columns)
    for column in sorted(columns, key=differs, reverse=True):
        rest = [c for c in key if c != column]
        if rest and unique(rest):
            key = rest
    return key


def by_entity(pairs: list, where: str = "the workbench's changes_*.json") -> str:
    """Entity-years grouped by entity, as `Finland 1989-2024 (28)`: readable where a flat list of pairs isn't."""
    groups: dict[str, list[str]] = {}
    for entity, time in pairs:
        groups.setdefault(entity, []).append(time)
    parts = [
        f"{entity} {min(times)}" + (f"-{max(times)} ({len(times)})" if len(times) > 1 else "")
        for entity, times in sorted(groups.items())
    ]
    return "; ".join(parts[:40]) + (f"; ... ({len(parts) - 40} more entities in {where})" if len(parts) > 40 else "")


def render_snapshots(pairs: list[dict]) -> str:
    lines = ["## Snapshot", ""]
    if not pairs:
        lines.append("No snapshot of the chain moved to the new version.")
    for p in pairs:
        lines.append(f"### `{p['file']}` ({p['old_version']} -> {p['new_version']})")
        for key in ("note", "old_error", "new_error"):
            if key in p:
                lines.append(f"- {p[key]}")
        if p.get("identical"):
            lines.append(
                f"- Identical bytes to {p['old_version']} (md5 {p['identical'][:8]}): nothing in the file to compare. "
                'That isn\'t "no new data": the producer may have released on another channel.'
            )
        if p.get("unread"):
            lines.append(f"- Not read (not tables): {cut(p['unread'])}")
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
            for column, labels in sheet.get("labels", {}).items():
                for key in ("added", "removed"):
                    if labels[key]:
                        lines.append(f"  - Labels {key} in `{column}` ({len(labels[key])}): {cut(labels[key])}")
            lines += render_raw_values(sheet.get("values") or {})
        lines.append("")
    return "\n".join(lines).rstrip()


def render_raw_values(values: dict) -> list[str]:
    if not values:
        return []
    if "note" in values:
        return [f"  - {values['note'].capitalize()}."]
    head = (
        f"  - Rows matched on {', '.join(f'`{k}`' for k in values['key'])}: {values['rows_matched']:,} "
        f"({values['rows_only_old']:,} only in old, {values['rows_only_new']:,} only in new)"
    )
    if not values["by_column"]:
        return [f"{head}. No value changed in them."]
    ranked = sorted(values["by_column"].items(), key=lambda kv: -kv[1])
    lines = [head, "  - Values changed in them, by column: " + ", ".join(f"`{c}` {n:,}" for c, n in ranked[:SHOWN])
             + (f", and {len(ranked) - SHOWN} more in changes_snapshot.json" if len(ranked) > SHOWN else "")]  # fmt: skip
    if values["by_time"]:
        times = list(values["by_time"].items())
        shown = ", ".join(f"{t}: {n:,} of {total:,}" for t, (n, total) in times[-SHOWN:])
        earlier = times[:-SHOWN]
        lines.append(
            f"  - Values changed by time: {shown}"
            + (
                f"; and {sum(n for _, (n, _) in earlier):,} in {len(earlier)} earlier ones, from {earlier[0][0]} "
                "(changes_snapshot.json)"
                if earlier
                else ""
            )
        )
    return lines


# Built datasets.


def stale_build(run: dict, channel: str) -> str | None:
    """Why the new version's build on disk can't be compared: the ETL's own checksum says its code, metadata or inputs
    changed since it was built. None when it is up to date, or isn't built (`compare_datasets` says so)."""
    from owid.catalog import Dataset

    from etl.dag_helpers import load_dag
    from etl.steps import parse_step

    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")
    built = ROOT / f"data/{channel}/{namespace}/{new}/{short_name}"
    if not (built / "index.json").exists():
        return None
    dag = load_dag()
    uri = step_uri(run, channel, dag=dag)
    found = (Dataset(built).metadata.source_checksum or "").replace("_instant", "")
    if found == parse_step(uri, dag).checksum_input():
        return None
    return (
        f"The build of {uri} on disk is older than its code, metadata or inputs, so the comparison would describe the "
        f"step as it was before. Run this again with --rebuild-new, or `PREFER_DOWNLOAD=1 .venv/bin/etlr {uri}` first."
    )


def rebuild_new(run: dict, channel: str, folder: Path) -> str:
    """Rebuild the new version and report what that changed in it, against the build that was on disk: what the last
    edit did, value by value. Written to `edit_<channel>.md` and `.json`."""
    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")
    uri = step_uri(run, channel)
    built = ROOT / f"data/{channel}/{namespace}/{new}/{short_name}"
    with tempfile.TemporaryDirectory() as scratch:
        kept = None
        if (built / "index.json").exists():
            kept = Path(shutil.copytree(built, Path(scratch) / "before"))
        print(f"Rebuilding {uri}...")
        result = subprocess.run(
            [str(ROOT / ".venv/bin/etlr"), uri],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env={**os.environ, "PREFER_DOWNLOAD": "1"},
        )
        if result.returncode != 0:
            sys.exit(f"Rebuilding {uri} failed:\n{(result.stdout + result.stderr)[-3000:]}")
        edit = None if kept is None else edit_changes(kept, built)
    report = render_edit(channel, edit)
    (folder / f"edit_{channel}.md").write_text(report + "\n")
    (folder / f"edit_{channel}.json").write_text(json.dumps(edit, indent=1, default=str) + "\n")
    return report


def edit_changes(before: Path, after: Path) -> dict:
    """Per table, what differs between two builds of the same version: columns, and per indicator the entity-years whose
    value was lost, gained or changed."""
    from owid.catalog import Dataset

    ds_before, ds_after = Dataset(before), Dataset(after)
    names = set(ds_before.table_names), set(ds_after.table_names)
    tables = {}
    for name in sorted(names[0] & names[1]):
        read = lambda ds: pd.DataFrame(ds.read(name, reset_index=False, safe_types=False))  # noqa: E731
        tables[name] = edited_values(read(ds_before), read(ds_after))
    return {
        "tables_added": sorted(names[1] - names[0]),
        "tables_removed": sorted(names[0] - names[1]),
        "tables": tables,
    }


def edited_values(old: pd.DataFrame, new: pd.DataFrame) -> dict:
    result = {
        "columns_added": [c for c in new.columns if c not in old.columns],
        "columns_removed": [c for c in old.columns if c not in new.columns],
        "indicators": {},
    }
    if list(old.index.names) != list(new.index.names) or old.index.has_duplicates or new.index.has_duplicates:
        result["note"] = "the index changed or has duplicates: values weren't compared row by row"
        return result
    index = [n for n in new.index.names if n is not None]
    time = next((n for n in index if n in TIME_COLUMNS), None)
    entity = entity_level(index, time)
    common = [c for c in new.columns if c in old.columns]
    a, b = old[common].align(new[common], join="outer")
    level = lambda i, n: i.get_level_values(n).astype(str) if n else [""] * len(i)  # noqa: E731
    for column in common:
        x, y = a[column], b[column]
        if pd.api.types.is_numeric_dtype(x) and pd.api.types.is_numeric_dtype(y):
            p, q = x.astype(float), y.astype(float)
            differs = (p - q).abs() > TOLERANCE * np.maximum(p.abs(), q.abs()).replace(0, 1)
        else:
            differs = x.astype(str) != y.astype(str)
        masks = {
            "lost": x.notna() & y.isna(),
            "gained": x.isna() & y.notna(),
            "changed": x.notna() & y.notna() & differs,
        }
        found = {
            kind: sorted(set(zip(level(rows, entity), level(rows, time))))
            for kind, mask in masks.items()
            if len(rows := a.index[mask.to_numpy(dtype=bool, na_value=False)])
        }
        if found:
            result["indicators"][column] = found
    return result


def render_edit(channel: str, edit: dict | None) -> str:
    """What an edit changed, with the indicators that changed in the same entity-years on one line."""
    lines = [f"## What the last edit changed in {channel}", ""]
    if edit is None:
        return "\n".join([*lines, "- Nothing to compare: the new version wasn't built before."])
    for key, label in (("tables_added", "Tables added"), ("tables_removed", "Tables removed")):
        if edit[key]:
            lines.append(f"- {label}: {', '.join(edit[key])}")
    for name, t in edit["tables"].items():
        found = []
        for key, label in (("columns_added", "Columns added"), ("columns_removed", "Columns removed")):
            if t[key]:
                found.append(f"- {label} ({len(t[key])}): {cut(t[key])}")
        if t.get("note"):
            found.append(f"- {t['note']}")
        for kind in ("lost", "gained", "changed"):
            same: dict[tuple, list[str]] = {}
            for column, kinds in t["indicators"].items():
                if kind in kinds:
                    same.setdefault(tuple(kinds[kind]), []).append(column)
            for pairs, columns in same.items():
                where = by_entity(list(pairs), f"edit_{channel}.json")
                found.append(f"- Values {kind} in {cut(columns)} ({len(pairs)} entity-years each): {where}")
        if found:
            lines += [f"### Table `{name}`", *found]
    if len(lines) == 2:
        lines.append("- No value, column or table changed.")
    return "\n".join(lines)


def rebuild_old(run: dict, channel: str) -> dict | None:
    """Rebuild the old version's steps of this channel (and its meadow, for garden) that exist in the active DAG: a
    garden built from other gardens has no meadow, and a chain can mix versions (that meadow is already on disk).

    `PREFER_DOWNLOAD` is 0 for the run whatever `.env` says, so the step is built and not downloaded. Returns how the
    build that was on disk differs from the result, or None when there was none."""
    from etl.dag_helpers import load_dag

    dag = load_dag()
    uris = []
    for c in ["meadow", "garden"] if channel == "garden" else [channel]:
        try:
            uris.append(step_uri(run, c, "old_version", dag))  # data-private:// for a private dataset
        except RunError as e:
            if c == channel:
                sys.exit(f"{e}, so it can't be rebuilt: compare without --rebuild-old.")
    namespace, old, short_name = need(run, "namespace", "old_version", "short_name")
    built = ROOT / f"data/{channel}/{namespace}/{old}/{short_name}"
    env = {**os.environ, "PREFER_DOWNLOAD": "0"}
    with tempfile.TemporaryDirectory() as scratch:
        kept, stamp = None, ""
        if (built / "index.json").exists():
            # The build on disk is overwritten below: keep it, to see what the rebuild changes in the old version.
            kept = Path(shutil.copytree(built, Path(scratch) / "before"))
            stamp = dt.date.fromtimestamp((built / "index.json").stat().st_mtime).isoformat()
        for uri in uris:
            print(f"Rebuilding {uri} on the current catalog...")
            result = subprocess.run(
                [str(ROOT / ".venv/bin/etlr"), uri, "--force", "--only"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                env=env,
            )
            if result.returncode != 0:
                sys.exit(f"Rebuilding {uri} failed:\n{(result.stdout + result.stderr)[-2000:]}")
        if kept is None or not (built / "index.json").exists():
            return None
        return {"built": stamp, "tables": build_drift(kept, built)}


def build_drift(before: Path, after: Path) -> dict:
    """What a rebuild changed in a dataset: per table both builds have, the indicators that lost non-null values, gained
    them, or changed value, each with its count."""
    from owid.catalog import Dataset

    ds_before, ds_after = Dataset(before), Dataset(after)
    tables = {}
    for name in ds_after.table_names:
        if name not in ds_before.table_names:
            continue
        read = lambda ds: ds.read(name, reset_index=False, safe_types=False)  # noqa: E731
        tables[name] = values_drift(compare_tables(read(ds_before), read(ds_after)))
    return tables


def values_drift(compared: dict) -> dict:
    """The lost, gained and changed counts per indicator, from `compare_tables` of a build and its rebuild."""
    indicators = compared.get("indicators") or {}
    drift = {
        "lost": {c: v["only_old"] for c, v in indicators.items() if v["only_old"]},
        "gained": {c: v["only_new"] for c, v in indicators.items() if v["only_new"]},
        "changed": {c: v["changed"] for c, v in indicators.items() if v["changed"]},
        "columns_removed": compared["columns_removed"],
        "columns_added": compared["columns_added"],
    }
    if "indicators" not in compared:
        drift["note"] = compared.get("note", "values weren't compared")
    return drift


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
    lines.append(f"- Old version compared: {OLD_SIDES[r.get('old_side', 'on disk')]}")
    lines += render_old_build(channel, r["old_build"]) if r.get("old_build") else []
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


OLD_SIDES = {
    "rebuilt": "rebuilt on the current catalog.",
    "published": "the published build, so differences include drift in shared inputs since it was published.",
    "on disk": "the build on disk, which may predate changes in shared inputs (`--rebuild-old` rebuilds it).",
}


def render_old_build(channel: str, drift: dict) -> list[str]:
    """What the rebuild changed in the old version itself: values lost or gained first, since those need a look."""
    lines = []
    for name, t in drift["tables"].items():
        for key, label in (("lost", "lost non-null values"), ("gained", "gained non-null values")):
            if t[key]:
                ranked = sorted(t[key].items(), key=lambda kv: -kv[1])
                lines.append(
                    f"  - `{name}`: {len(ranked)} indicator(s) {label} in the rebuild: "
                    + ", ".join(f"`{c}` ({n:,})" for c, n in ranked[:SHOWN])
                    + (f", and {len(ranked) - SHOWN} more in changes_{channel}.json" if len(ranked) > SHOWN else "")
                )
        for key, label in (("columns_removed", "no longer has"), ("columns_added", "now has")):
            if t[key]:
                lines.append(f"  - `{name}` {label}: {cut(t[key])}")
        if t["changed"]:
            lines.append(f"  - `{name}`: {len(t['changed'])} indicator(s) changed value (drift in shared inputs).")
        if t.get("note"):
            lines.append(f"  - `{name}`: {t['note']}")
    head = f"- The old version's build on disk (from {drift['built']}) against its rebuild:"
    if not lines:
        return [f"{head} no difference."]
    flagged = any(t["lost"] or t["gained"] or t["columns_removed"] for t in drift["tables"].values())
    tail = (
        ["  - Values lost or gained in the rebuild come from drift upstream, from an edit to the old step since that "
         "build (`git log` on its files), or from a regression in shared code: find which before trusting the "
         "comparison below, where a regression shows nothing (it affects both versions)."]
        if flagged
        else []
    )  # fmt: skip
    return [head, *lines, *tail]


def cut(items: list) -> str:
    shown = ", ".join(f"`{i}`" if not isinstance(i, tuple) else str(i) for i in items[:SHOWN])
    return shown + (
        f", ... ({len(items) - SHOWN} more in the workbench's changes_*.json)" if len(items) > SHOWN else ""
    )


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
