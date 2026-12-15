"""Stage `bump` (steps 1, 1a-bis, 1b, 1c, 1d): run `etl update`, then check what it wrote.

    update_step.py bump <short_name>            # dry run of the composed `etl update` command
    update_step.py bump <short_name> --apply    # the real run, then the checks below
    update_step.py bump <short_name> --checks   # only the checks (after an `etl update` run by hand)

The command is the one `start` composed (`run.json` `etl_update_command`). After the real run it checks:
- the DAG: new steps still pointing at an old-version step that has a new twin; dependencies on the same short name at
  another version (rolling accumulator or fixed vintage: read the step); lines of other datasets that `etl update`
  rewrote (re-indentation: revert the file and add the nested block by hand); the new entries in flat form;
- `dataset.owners` in the new garden `.meta.yml`: with `--apply`, appends the user's canonical name (1a-bis);
- the `# NOTE:` / `# TODO:` comments of the new files, and those of the old `.dvc` twins, which `etl update` drops
  (copy them into the new `.dvc` by hand), into `notes_to_check.md` (1c);
- sanity-check logic, function and inline forms, with any log-control flag, into `notes_to_check.md` (1d);
- the new step files to give `/check-outdated-practices` (1b).

For a grouped update (`run.json` `group`, from `start` with several datasets) the combined command runs once: `--apply`
on any member runs it and the checks of every member; on a member whose group already ran it, `--apply` runs only the
checks. The dry run also asks for a pause when two of the group's steps import the same helper module (`shared.py`):
`etl update` stops on the second dataset's copy of it, leaving a half-done update.

Left to judgment: approving the dry run when it bumps more than the dataset's own chain (the stage says when), the same-short-name dependencies, what each note's workaround
does and whether it still holds (6a, after the steps run), and the outdated-practices fixes.
"""

from __future__ import annotations

import argparse
import re
import shlex
import subprocess
import sys
from pathlib import Path

import dag_checks
from run_state import ROOT, need, read_run, update_run, workbench

NOTE = re.compile(r"#\s*(NOTE|TODO|FIXME|HACK|XXX):\s*(?P<text>.*)")
# Notes every template carries, which ask nothing of the next update.
BOILERPLATE = ("To learn more about the fields, hover over their names.",)
SANITY = re.compile(r"def sanity_check|sanity_check\w*\(|#\s*sanity checks?\b", re.I)
# Module-level booleans that gate sanity-check logging.
LOG_FLAG = re.compile(
    r"^(?P<flag>[A-Z][A-Z0-9_]*(?:DEBUG|LOGS?|SANITY\w*|LONG_FORMAT)\w*|DEBUG)\s*=\s*(True|False)\b", re.M
)
NOTES_FILE = "notes_to_check.md"
CHANNELS = ("meadow", "garden", "grapher")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py bump", description=__doc__)
    parser.add_argument("short_name")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="run `etl update` for real, then the checks")
    mode.add_argument("--checks", action="store_true", help="only the checks, after `etl update` already ran")
    parser.add_argument("--rewrite-notes", action="store_true", help=f"regenerate an existing {NOTES_FILE}")
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    folder = workbench(run["short_name"])
    members = run.get("group") or [run["short_name"]]
    already = args.apply and len(members) > 1 and run.get("bumped")
    if already:
        print("The group's etl update already ran (this member is bumped): running only the checks.")

    if not args.checks and not already:
        command = shlex.split(need(run, "etl_update_command")[0]) + ([] if args.apply else ["--dry-run"])
        log = folder / ("etl_update.log" if args.apply else "etl_update_dry_run.log")
        result = subprocess.run(command, capture_output=True, text=True, cwd=ROOT)
        log.write_text(result.stdout + result.stderr)
        print(f"{'Ran' if args.apply else 'Dry run of'}: {' '.join(command)}")
        print(f"Output: {log}")
        print(tail(result.stdout + result.stderr, 25))
        if result.returncode != 0:
            print(f"etl update exited with {result.returncode}: read {log}.")
            return 1
        if not args.apply:
            reasons = dry_run_scope(result.stdout + result.stderr, run, command) + shared_helper_warnings(run)
            if reasons:
                print("\nPause for the user's approval of the set of steps above:")
                for reason in reasons:
                    print(f"  - {reason}")
                print("With their approval, run the stage again with --apply.")
            else:
                print(
                    "\nThe dry run bumps only this dataset's own chain: run the stage again with --apply, no need to ask."
                )
            return 0

    # After the group's one real run every member's checks are due; `--checks` covers the one named.
    for member in members if args.apply and not already else [run["short_name"]]:
        checks(read_run(member) if member != run["short_name"] else run, args)
    return 0


def checks(run: dict, args) -> None:
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    folder = workbench(short_name)
    findings = check_dag(namespace, old, new, short_name, run)
    findings += check_owners(namespace, new, short_name, apply=args.apply)
    notes, sanity = catalog_notes(namespace, old, new, run)
    notes_file = folder / NOTES_FILE
    if notes_file.exists() and not args.rewrite_notes:
        print(f"Kept the existing {notes_file} (--rewrite-notes regenerates it, dropping what was written in it).")
    else:
        write_notes(notes_file, notes, sanity)
    files = new_step_files(namespace, new)
    update_run(short_name, bumped=True)

    print(f"\nChecks after etl update ({short_name}):")
    for finding in findings or ["DAG and owners: nothing to fix."]:
        print(f"  - {finding}")
    print(f"  - {len(notes)} note(s) and {len(sanity)} sanity-check site(s) in {folder / NOTES_FILE}")
    dvc_notes = [n for n in notes if n["copy_to"]]
    if dvc_notes:
        print(f"    {len(dvc_notes)} of the notes are in old .dvc files: copy each into the new .dvc at the same spot.")
    print(f"  - Give /check-outdated-practices these {len(files)} file(s), plus any helper module copied by hand:")
    for path in files:
        print(f"      {path}")
    print("\nLeft to judgment (reference/etl-update.md, 1-1d): the findings above; what each note's workaround does.")


HELPER_IMPORT = re.compile(r"^\s*(?:from \.?(\w+) import|from \. import (\w+)|import (\w+))", re.M)


def shared_helper_warnings(run: dict) -> list[str]:
    """Helper modules that steps of two or more of the group's datasets import from the same folder."""
    members = run.get("group") or []
    if len(members) < 2:
        return []
    users: dict[Path, set[str]] = {}
    for member in members:
        for channel in CHANNELS:
            script = ROOT / f"etl/steps/data/{channel}/{run['namespace']}/{run['old_version']}/{member}.py"
            if not script.exists():
                continue
            for groups in HELPER_IMPORT.findall(script.read_text(errors="replace")):
                helper = script.with_name(f"{next(g for g in groups if g)}.py")
                if helper.exists():
                    users.setdefault(helper, set()).add(member)
    return [
        f"{helper.relative_to(ROOT)} is imported by {', '.join(sorted(names))}: `etl update` stops when the "
        "second dataset's copy already exists, leaving a half-done update, and separate runs fail the same way. Until "
        "`apps/step_update/cli.py` accepts an identical copy, this needs a local patch there (revert it afterwards)."
        for helper, names in sorted(users.items())
        if len(names) > 1
    ]


# `etl update` logs a step as "Updating <step> to version <new>.", or, for a `latest` step it only rewires,
# "Updating <step> (by simply updating the DAG)."
UPDATING = re.compile(r"Updating (\S+) (?:to version|\(by simply updating the DAG\))")


def dry_run_scope(log: str, run: dict, command: list[str]) -> list[str]:
    """Reasons to pause before `bump --apply`. A dry run that bumps only the dataset's own chain (its snapshots and
    the data steps of its short name, at the old version) needs no approval; anything beyond that does: a step of
    another dataset, the companions `start` added as seeds, or `--direct-only`, which is there because the dataset
    has consumers the bump must leave alone."""
    namespace, old, short_name = run["namespace"], run["old_version"], run["short_name"]
    names = {short_name, *run.get("group", [])} | {s.rsplit("/", 1)[-1].split(".")[0] for s in run.get("snapshots", [])}
    steps = UPDATING.findall(log)
    if not steps:
        return ["no `Updating <step>` lines in the dry run: read the log before going on"]
    reasons = []
    outside = [step for step in steps if not own_step(step, namespace, old, names)]
    if outside:
        reasons.append(f"{len(outside)} step(s) beyond the dataset's own chain: " + ", ".join(outside))
    if run.get("companions"):
        reasons.append("companions bump with it (confirm each really belongs): " + ", ".join(run["companions"]))
    if "--direct-only" in command:
        reasons.append("`--direct-only`: a dataset others depend on; confirm the set is exactly its chain")
    return reasons


def own_step(step: str, namespace: str, old: str, names: set[str]) -> bool:
    """Whether a step URI is one of the dataset's own: `snapshot://ns/old/name.ext` or `data://channel/ns/old/name`."""
    scheme, _, path = step.partition("://")
    parts = path.split("/")
    if scheme == "snapshot":
        return len(parts) == 3 and parts[:2] == [namespace, old] and parts[2].split(".")[0] in names
    return len(parts) == 4 and parts[1:3] == [namespace, old] and parts[3] in names


def tail(text: str, lines: int) -> str:
    return "\n".join(text.rstrip().splitlines()[-lines:])


def check_dag(namespace: str, old: str, new: str, short_name: str, run: dict) -> list[str]:
    from etl.dag_helpers import load_dag

    dag = load_dag()
    findings = [
        f"{step} still depends on {dep}: point it at the new version"
        for step, dep in dag_checks.stale_internal_refs(dag, namespace, old, new)
    ]
    findings += [
        f"{step} depends on {dep}: right for a rolling accumulator, wrong for a fixed vintage (read the step)"
        for step, dep in dag_checks.same_name_deps(dag, namespace, new, short_name)
    ]
    keep = [short_name, old, new] + [s.rsplit("/", 1)[-1].split(".")[0] for s in run.get("snapshots", [])]
    unrelated = dag_checks.unrelated_dag_changes(dag_checks.git_dag_diff(), keep)
    if unrelated:
        findings.append(
            f"{len(unrelated)} changed DAG line(s) name none of this dataset's steps (first: {unrelated[0][:100]}): "
            "`etl update` re-indented the file; revert it and add the nested block by hand"
        )
    for path in dag_checks.dag_files():
        flat = dag_checks.flat_entries(path.read_text(), namespace, new, short_name)
        if flat:
            findings.append(
                f"{path.relative_to(ROOT)} declares the new steps in flat form ({len(flat)} top-level keys): convert to "
                "the nested form now (reference/archive-and-reorder.md, step 4)"
            )
    return findings


def check_owners(namespace: str, new: str, short_name: str, apply: bool) -> list[str]:
    """1a-bis: the user's canonical name at the end of `dataset.owners` in the new garden `.meta.yml`."""
    from etl.files import ruamel_dump, ruamel_load
    from etl.owners import resolve_owner

    meta = ROOT / f"etl/steps/data/garden/{namespace}/{new}/{short_name}.meta.yml"
    if not meta.exists():
        return [f"no {meta.relative_to(ROOT)}: add yourself to `dataset.owners` wherever the garden metadata lives"]
    user = subprocess.run(["git", "config", "user.name"], capture_output=True, text=True, cwd=ROOT).stdout.strip()
    owner = resolve_owner(user)
    if owner is None:
        return [f"`{user}` has no canonical owner name: add it to etl/owners.py and schemas/dataset-schema.json"]
    data = ruamel_load(meta)
    dataset = data.setdefault("dataset", {})
    owners = dataset.get("owners") or []
    if owner in owners:
        return []
    if not apply:
        return [f"{owner} isn't in `dataset.owners` of {meta.relative_to(ROOT)} (--apply appends it)"]
    if "owners" in dataset and dataset["owners"] is not None:
        dataset["owners"].append(owner)
    else:
        dataset["owners"] = [owner]
    meta.write_text(ruamel_dump(data))
    return [f"appended {owner} to `dataset.owners` in {meta.relative_to(ROOT)}"]


def new_folders(namespace: str, new: str) -> list[Path]:
    return [ROOT / f"snapshots/{namespace}/{new}"] + [ROOT / f"etl/steps/data/{c}/{namespace}/{new}" for c in CHANNELS]


def catalog_notes(namespace: str, old: str, new: str, run: dict) -> tuple[list[dict], list[dict]]:
    """The notes and sanity-check sites in the new files, and the notes of the old `.dvc` twins."""
    notes, sanity = [], []
    for folder in new_folders(namespace, new):
        if not folder.exists():
            continue
        for path in sorted(p for p in folder.rglob("*") if p.is_file() and "__pycache__" not in p.parts):
            notes += notes_in(path, copy_to=None)
            if path.suffix == ".py":
                sanity += sanity_in(path)
    # `etl update` rewrites a `.dvc` through a YAML load and dump, which drops its comments: they survive only in the
    # old twin. Companion snapshots may sit in another namespace or version folder.
    for uri in run.get("snapshots", []):
        scheme, _, path = uri.partition("://")
        ns, version, file = path.split("/")
        old_dvc = ROOT / f"snapshots/{ns}/{version}/{file}.dvc"
        new_dvc = ROOT / f"snapshots/{ns}/{new}/{file}.dvc"
        if old_dvc.exists() and version != new:
            notes += notes_in(old_dvc, copy_to=new_dvc if new_dvc.exists() else None)
    return notes, sanity


def notes_in(path: Path, copy_to: Path | None) -> list[dict]:
    found = []
    for number, line in enumerate(path.read_text(errors="replace").splitlines(), 1):
        if (m := NOTE.search(line)) and not any(b in m.group("text") for b in BOILERPLATE):
            found.append(
                {
                    "path": rel(path),
                    "line": number,
                    "step": channel_of(path),
                    "text": line.strip(),
                    "copy_to": rel(copy_to),
                }
            )
    return found


def sanity_in(path: Path) -> list[dict]:
    text = path.read_text(errors="replace")
    flags = sorted({m.group("flag") for m in LOG_FLAG.finditer(text)})
    found = []
    for number, line in enumerate(text.splitlines(), 1):
        if SANITY.search(line):
            form = "inline comment" if line.lstrip().startswith("#") else "function"
            found.append(
                {
                    "path": rel(path),
                    "line": number,
                    "form": form,
                    "flags": flags if form == "function" else [],
                    "text": line.strip(),
                }
            )
    return found


def channel_of(path: Path) -> str:
    parts = path.relative_to(ROOT).parts
    return "snapshot" if parts[0] == "snapshots" else parts[3] if len(parts) > 3 else "?"


def rel(path: Path | None) -> str | None:
    return str(path.relative_to(ROOT)) if path else None


def write_notes(path: Path, notes: list[dict], sanity: list[dict]) -> None:
    """notes_to_check.md: the two catalogs, each entry with a blank for what it does (filled by Claude, judged at
    6a and 5b)."""
    lines = ["# Notes to check", "", "## Notes carried over (1c; re-evaluate at 6a)", ""]
    for n in notes:
        where = f"`{n['path']}:{n['line']}` ({n['step']})"
        copy = f" — copy into `{n['copy_to']}`" if n["copy_to"] else ""
        lines += [f"- {where}{copy}: {n['text']}", "  - What it does: "]
    if not notes:
        lines.append("None.")
    lines += ["", "## Sanity checks (1d; review at 5b)", ""]
    for s in sanity:
        flags = f", log flag {', '.join(s['flags'])}" if s["flags"] else ""
        lines += [f"- `{s['path']}:{s['line']}` ({s['form']}{flags}): {s['text']}", "  - What it asserts: "]
    if not sanity:
        lines.append("None.")
    path.write_text("\n".join(lines) + "\n")


def new_step_files(namespace: str, new: str) -> list[str]:
    return [
        rel(p)
        for folder in new_folders(namespace, new)
        if folder.exists()
        for p in sorted(folder.rglob("*.py"))
        if "__pycache__" not in p.parts
    ]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
