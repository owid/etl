"""Checks on the DAG after `etl update` (stage `bump`) and after removing the old version (stage `archive`).

Each check takes the loaded DAG (`etl.dag_helpers.load_dag()`, a `{step: {deps}}` mapping) or the DAG files' text, so
the tests can feed it a fictional one.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

from pipeline_overview import step_key
from run_state import ROOT

DAG_DIR = ROOT / "dag"
DATA_SCHEMES = ("data", "data-private")


def stale_internal_refs(dag: dict[str, set[str]], namespace: str, old: str, new: str) -> list[tuple[str, str]]:
    """New-version steps that still depend on an old-version step which has a new-version twin, e.g. the new garden
    on the old meadow: the step would load stale data."""
    steps = set(dag) | {d for deps in dag.values() for d in deps}
    news = {s for s in steps if (k := step_key(s)) and k[0] == namespace and k[1] == new}
    found = []
    for step in sorted(news):
        for dep in sorted(dag.get(step, set())):
            key = step_key(dep)
            if key and key[0] == namespace and key[1] == old and dep.replace(f"/{old}/", f"/{new}/") in steps:
                found.append((step, dep))
    return found


def same_name_deps(dag: dict[str, set[str]], namespace: str, new: str, short_name: str) -> list[tuple[str, str]]:
    """New-version steps that depend on a step with the same short name at another version. Right for a rolling
    accumulator, wrong for a fixed historical vintage: the step code decides."""
    found = []
    for step in sorted(dag):
        if step_key(step) != (namespace, new, short_name):
            continue
        for dep in sorted(dag[step]):
            key = step_key(dep)
            if key and key[2] == short_name and key[1] != new and key[0] == namespace:
                # The chain's own predecessor channel (garden -> meadow) is expected at the new version.
                found.append((step, dep))
    return found


def undeclared_reachable(dag: dict[str, set[str]], seeds: list[str]) -> list[str]:
    """Data steps reachable from the seeds that no DAG entry declares: an input the removed old block declared inline
    and the new block doesn't."""
    todo, seen = list(seeds), set()
    while todo:
        step = todo.pop()
        if step not in seen:
            seen.add(step)
            todo += dag.get(step, ())
    return sorted(s for s in seen if s.partition("://")[0] in DATA_SCHEMES and s not in dag)


def dag_files() -> list[Path]:
    return sorted(p for p in DAG_DIR.rglob("*.yml") if "archive" not in p.relative_to(DAG_DIR).parts)


def mentions(pattern: str, files: list[Path] | None = None) -> list[str]:
    """`file:line: text` for each active-DAG line containing the literal pattern."""
    found = []
    for path in files if files is not None else dag_files():
        for number, line in enumerate(path.read_text().splitlines(), 1):
            if pattern in line:
                found.append(f"{path.relative_to(ROOT)}:{number}: {line.strip()}")
    return found


def unrelated_dag_changes(diff: str, keep: list[str]) -> list[str]:
    """Changed lines in a `git diff -U0 dag/` that belong to another dataset: `etl update` can re-indent a whole nested
    DAG file, rewriting other datasets' blocks.

    A line is the dataset's when it mentions one of `keep` (its short names and versions), or sits inside the block of
    a key that does: the dependencies listed under one of its own steps name other datasets (regions, population)."""
    found = []
    sign, own_indent = "", None  # the indent of the dataset's own key whose block the lines are in
    for line in diff.splitlines():
        if line.startswith(("+++", "---")) or not line.startswith(("+", "-")):
            own_indent = None  # a hunk header, or the next file
            continue
        body = line[1:].strip()
        if not body or body.startswith("#"):
            continue
        indent = len(line[1:]) - len(line[1:].lstrip())
        if line[0] != sign or (own_indent is not None and indent <= own_indent):
            own_indent = None
        sign = line[0]
        if any(k in body for k in keep):
            if body.endswith(":") and (own_indent is None or indent < own_indent):
                own_indent = indent
        elif own_indent is None:
            found.append(line)
    return found


def git_dag_diff() -> str:
    return subprocess.run(["git", "diff", "-U0", "--", "dag/"], capture_output=True, text=True, cwd=ROOT).stdout


def flat_entries(text: str, namespace: str, version: str, short_name: str) -> list[str]:
    """The dataset's steps at `version` declared as top-level keys of a DAG file besides the chain's head: the flat
    form `etl update` writes. In the nested form only the head (usually the grapher step) is a top-level key."""
    pattern = re.compile(
        rf"^  ((?:data|data-private|snapshot|snapshot-private)://\S*/{namespace}/{version}/{short_name}\S*):\s*$"
    )
    keys = [m.group(1) for line in text.splitlines() if (m := pattern.match(line))]
    return keys if len(keys) > 1 else []
