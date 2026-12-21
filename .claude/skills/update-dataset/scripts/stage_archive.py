"""Stage `archive` (item [archive]): check the removal of the old version and the reorder of the DAG.

    update_step.py archive <short_name> --apply      # take the old entries out, put the new ones in their place
    update_step.py archive <short_name>              # what `--apply` would change, or the checks once it's done
    update_step.py archive <short_name> --scope      # after `etl archive-dag`: what in its output isn't this dataset's

`--apply` edits the DAG file: the old version's steps go, and the new version's block takes their slot, in the nested
form, with the old block's section comment, order and comments. An input of another dataset that only the old block
declared is declared again in the new one. It writes nothing unless the DAG is otherwise the same, and refuses, saying
why, when an active step still reads the old version or the block has something it can't read. Delete superseded files
separately after committing the generated archive.

The check, after the edit: no active DAG line names the old version; the new block sits where the old one was in
`origin/master` (not at the bottom of the file), in the nested form; the DAG loads; and no data step reachable from the
new version is left undeclared (an input the old block declared inline). An entry of `etl/steps/rebuilds.yml` whose
steps are all archived now is to be deleted; one with a step still active stays. It also lists the tests and apps that name
the old version's paths, which break when the old files are deleted (after the archive commit, before PR review).

`--scope` lists the changed lines in `dag/archive/` that don't name this dataset: `etl archive-dag` reconciles the
whole archive, so keep only this dataset's block (`git checkout -- dag/archive/`, then re-add the block it generated).

Left to judgment: asking the user whether to remove the old version, and the comments `--apply` lists
(reference/archive-and-reorder.md).
"""

from __future__ import annotations

import argparse
import difflib
import subprocess
import sys

import dag_checks
import dag_edit
import yaml
from run_state import ROOT, need, read_run


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py archive", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument(
        "--scope", action="store_true", help="after `etl archive-dag`: lines that aren't this dataset's"
    )
    parser.add_argument(
        "--apply", action="store_true", help="edit the DAG file: old steps out, new block in their slot"
    )
    args = parser.parse_args(argv)
    run = read_run(args.short_name)
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")

    if args.scope:
        diff = subprocess.run(
            ["git", "diff", "-U0", "--", "dag/archive/"], capture_output=True, text=True, cwd=ROOT
        ).stdout
        unrelated = dag_checks.unrelated_dag_changes(diff, [short_name, f"{namespace}/{old}"])
        print(f"{len(unrelated)} changed line(s) in dag/archive/ don't name this dataset.")
        for line in unrelated[:30]:
            print(f"  {line[:160]}")
        if unrelated:
            print(
                "Keep only this dataset's block: `git checkout -- dag/archive/`, then re-add the block archive-dag wrote."
            )
        return 0

    if dag_checks.mentions(f"{namespace}/{old}/{short_name}") and not move(run, old, new, args.apply):
        return 1

    findings = []
    leftovers = dag_checks.mentions(f"{namespace}/{old}/{short_name}")
    findings += [f"still names the old version: {line}" for line in leftovers]
    try:
        from etl.dag_helpers import load_dag

        dag = load_dag()
    except Exception as e:
        print(f"The DAG doesn't load: {e}")
        return 1
    seeds = [s for s in dag if f"/{namespace}/{new}/" in s]
    findings += [
        f"reachable from the new version but declared nowhere: {s}" for s in dag_checks.undeclared_reachable(dag, seeds)
    ]
    for path in dag_checks.dag_files():
        text = path.read_text()
        if f"/{namespace}/{new}/{short_name}" not in text:
            continue
        flat = dag_checks.flat_entries(text, namespace, new, short_name)
        if flat:
            findings.append(f"{path.relative_to(ROOT)}: the new steps are in flat form ({len(flat)} top-level keys)")
        findings += slot_findings(path, namespace, old, new, short_name)
    entries = yaml.safe_load((ROOT / "etl/steps/rebuilds.yml").read_text()) or {}
    findings += finished_rebuilds(entries, set(dag), f"{namespace}/{old}/{short_name}")
    tests = subprocess.run(
        ["git", "grep", "-n", f"{namespace}/{old}", "--", "tests/", "apps/"], capture_output=True, text=True, cwd=ROOT
    ).stdout
    print("Removal and reorder:")
    for finding in findings or [
        "nothing to fix: no old-version line, the new block in place, the DAG loads, every input declared."
    ]:
        print(f"  - {finding}")
    if tests.strip():
        print(
            "Tests and apps naming the old version's paths (they fail once the old files go; point them at the latest by glob):"
        )
        for line in tests.splitlines()[:20]:
            print(f"  {line[:160]}")
    return 1 if findings else 0


def move(run: dict, old: str, new: str, apply: bool) -> bool:
    """Put the new version's block in the old one's slot. Says whether to go on to the checks."""
    from etl.dag_helpers import load_dag

    is_old, is_new = dag_edit.own_steps(run, old), dag_edit.own_steps(run, new)
    readers = dag_edit.readers(load_dag(), is_old)
    if readers:
        print("Nothing changed: active steps still read the old version. Repoint them, or keep it:")
        for step, dep in readers:
            print(f"  - {step} reads {dep}")
        return False
    edits = []
    for path in dag_checks.dag_files():
        text = path.read_text()
        if not any(is_old(step) for step in dag_edit.graph_of(text)):
            continue
        try:
            edits.append((path, text, *dag_edit.replace_old(text, is_old, is_new)))
        except dag_edit.DagEditError as e:
            print(f"Nothing changed in {path.relative_to(ROOT)}: {e}.")
            print("Edit it by hand (reference/archive-and-reorder.md), then run this again for the checks.")
            return False
    for path, text, result, notes in edits:
        if apply:
            path.write_text(result)
        else:
            changed = difflib.unified_diff(
                text.splitlines(), result.splitlines(), "now", "with --apply", lineterm="", n=2
            )
            print("\n".join(changed))
        print(f"{path.relative_to(ROOT)}: {'moved' if apply else 'would move'} the new block into the old one's slot.")
        for note in notes:
            print(f"  - {note}")
    if not apply:
        print("Run it again with --apply, once the user agrees to remove the old version.")
    return apply


def finished_rebuilds(entries: dict[str, list[str]], active: set[str], old: str) -> list[str]:
    """What to do with the entries of `etl/steps/rebuilds.yml` that name the old version (`<namespace>/<version>/
    <short_name>`): an entry whose steps are all out of the active DAG is finished and goes; one with a step still
    active stays whole, since editing it rebuilds that step."""
    found = []
    for name, steps in entries.items():
        if not any(f"/{old}" in step for step in steps):
            continue
        left = [step for step in steps if step in active]
        if not left:
            found.append(f"etl/steps/rebuilds.yml: delete the entry `{name}`, since all its steps are archived")
    return found


def slot_findings(path, namespace: str, old: str, new: str, short_name: str) -> list[str]:
    """Where the new block sits, against where the old block sat in origin/master."""
    relative = path.relative_to(ROOT)
    master = subprocess.run(
        ["git", "show", f"origin/master:{relative}"], capture_output=True, text=True, cwd=ROOT
    ).stdout
    old_line = next(
        (i for i, line in enumerate(master.splitlines()) if f"/{namespace}/{old}/{short_name}" in line), None
    )
    lines = path.read_text().splitlines()
    new_line = next((i for i, line in enumerate(lines) if f"/{namespace}/{new}/{short_name}" in line), None)
    if old_line is None or new_line is None:
        return []
    if abs(new_line - old_line) > 40 and new_line > len(lines) - 40:
        return [
            f"{relative}: the new block is at line {new_line + 1}, near the bottom; the old one was at {old_line + 1}: move it"
        ]
    return []


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
