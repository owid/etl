"""Stage `bump` (steps 1, 1a-bis, 1b, 1c, 1d): run `etl update`, then check what it wrote.

    update_step.py bump <short_name>            # dry run of the composed `etl update` command
    update_step.py bump <short_name> --apply    # the real run, then the checks below
    update_step.py bump <short_name> --checks   # only the checks (after an `etl update` run by hand)

The command is the one `start` composed (`run.json` `etl_update_command`). After the real run it checks:
- the DAG: new steps still pointing at an old-version step that has a new twin; dependencies on the same short name at
  another version (rolling accumulator or fixed vintage: read the step); lines of other datasets that `etl update`
  rewrote (re-indentation: revert the file and add the nested block by hand); the new entries in flat form, which
  `--apply` converts to the nested one, checking that the DAG stays the same;
- `dataset.owners` in the new garden `.meta.yml`: with `--apply`, appends the user's canonical name (1a-bis);
- the `# NOTE:` / `# TODO:` comments of the new files, and those of the old `.dvc` twins, which `etl update` drops
  (copy them into the new `.dvc` by hand), into `notes_to_check.md` (1c);
- sanity-check logic, function and inline forms, with any log-control flag, into `notes_to_check.md` (1d);
- the new step files to give `/check-outdated-practices` (1b): each step's `.py` and its `.yml` files, since some rules
  read the metadata.

With `--apply` it also puts the comments of each old `.dvc` back into its new twin, next to the same field, and lists
the ones it couldn't place.

For a grouped update (`run.json` `group`, from `start` with several datasets) the combined command runs once: `--apply`
on any member runs it and the checks of every member; on a member whose group already ran it, `--apply` runs only the
checks.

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
import dag_edit
from run_state import ROOT, RunError, need, read_run, update_run, workbench

NOTE = re.compile(r"#\s*(NOTE|TODO|FIXME|HACK|XXX):\s*(?P<text>.*)")
# Notes every template carries, which ask nothing of the next update.
BOILERPLATE = ("To learn more about the fields, hover over their names.",)
SANITY = re.compile(r"def sanity_check|sanity_check\w*\(|#\s*sanity checks?\b", re.I)
# Module-level booleans that gate sanity-check logging.
LOG_FLAG = re.compile(
    r"^(?P<flag>[A-Z][A-Z0-9_]*(?:DEBUG|LOGS?|SANITY\w*|LONG_FORMAT)\w*|DEBUG)\s*=\s*(True|False)\b", re.M
)
SANITY_DEF = re.compile(r"^\s*def (sanity_check\w*)", re.M)
# A comment after a field, on the same line (a `#` inside a URL has no space before it).
INLINE_COMMENT = re.compile(r"^(?P<code>[^#]*?\S)\s+(?P<comment>#\s.*)$")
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
    if not args.checks:
        check_group(members)
    already = args.apply and len(members) > 1 and group_is_bumped(members)
    if already:
        print("The group's etl update already ran: running only the checks.")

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
            reasons = dry_run_scope(result.stdout + result.stderr, run, command)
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


def group_is_bumped(members: list[str]) -> bool:
    """Whether the group's one `etl update` ran: any member says so, as the checks of a later one may have failed."""
    return any(read_run(member).get("bumped") for member in members)


def check_group(members: list[str]) -> None:
    """Every member's run must hold the same group: one started again without the others leaves them with a combined
    command that would update it twice."""
    for member in members if len(members) > 1 else []:
        if set(read_run(member).get("group") or []) != set(members):
            raise RunError(
                f"{member} is no longer in the group {', '.join(members)}: run `update_step.py start` with all the "
                "datasets that update together, or with one and --fresh to update it alone"
            )


def checks(run: dict, args) -> None:
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    folder = workbench(short_name)
    if args.apply:
        for line in nest_new_steps(namespace, new, run):
            print(line)
    findings = check_dag(namespace, old, new, short_name, run)
    findings += check_owners(namespace, new, short_name, apply=args.apply)
    notes, sanity = catalog_notes(namespace, old, new, run)
    copied = restore_dvc_comments(notes) if args.apply else []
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
    for line in copied:
        print(f"    {line}")
    if dvc_notes and not args.apply:
        print(
            f"    {len(dvc_notes)} of the notes are in old .dvc files, which `etl update` drops: copy each into the new "
            ".dvc at the same spot (`bump --apply` does it when it runs `etl update`)."
        )
    print(f"  - Give /check-outdated-practices these {len(files)} file(s), plus any helper module copied by hand:")
    for path in files:
        print(f"      {path}")
    print("\nLeft to judgment (reference/etl-update.md, 1-1d): the findings above; what each note's workaround does.")
    if not run.get("pr"):
        print(
            f"Next: `update_step.py pr {short_name} open --apply`, before fixing any of this: a fix made first goes "
            "into the update's own commit, where the PR's link to the changes after it doesn't show it."
        )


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
                "the nested form by hand now (reference/archive-and-reorder.md, step 4)"
            )
    return findings


def nest_new_steps(namespace: str, new: str, run: dict) -> list[str]:
    """Convert the flat entries `etl update` wrote to the nested form (reference/archive-and-reorder.md, step 4)."""
    own = dag_edit.own_steps(run, new)
    done = []
    for path in dag_checks.dag_files():
        text = path.read_text()
        if f"{namespace}/{new}/" not in text:
            continue
        try:
            nested = dag_edit.nest(text, own)
        except dag_edit.DagEditError as e:
            done.append(f"{path.relative_to(ROOT)}: left in flat form, since {e}")
            continue
        if nested != text:
            path.write_text(nested)
            done.append(f"{path.relative_to(ROOT)}: nested the new steps; the DAG is the same")
    return done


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
    """The sanity-check sites of a step file: each function once, at its definition (a call to a function the file
    defines isn't listed again), with its docstring's first line; calls to functions defined elsewhere; and inline
    `# Sanity check` blocks."""
    text = path.read_text(errors="replace")
    flags = sorted({m.group("flag") for m in LOG_FLAG.finditer(text)})
    lines = text.splitlines()
    defined = set(SANITY_DEF.findall(text))
    found = []
    for number, line in enumerate(lines, 1):
        if not SANITY.search(line):
            continue
        is_definition = bool(SANITY_DEF.search(line))
        if not is_definition and any(re.search(rf"\b{re.escape(name)}\(", line) for name in defined):
            continue
        form = "inline comment" if line.lstrip().startswith("#") else "function"
        found.append(
            {
                "path": rel(path),
                "line": number,
                "form": form,
                "flags": flags if form == "function" else [],
                "text": line.strip(),
                "asserts": docstring_after(lines, number) if is_definition else "",
            }
        )
    return found


def docstring_after(lines: list[str], number: int) -> str:
    """The first line of the docstring of the function defined at line `number` (1-based), or ''."""
    for line in lines[number : number + 6]:
        stripped = line.strip()
        if stripped.startswith(('"""', "'''")):
            return stripped.strip("\"'").strip()
        if stripped and not stripped.endswith((",", "(", ":")) and "->" not in stripped:
            break
    return ""


def restore_dvc_comments(notes: list[dict]) -> list[str]:
    """Put the comments of each old `.dvc` back into its new twin, and say what was done."""
    said = []
    for old, new in sorted({(n["path"], n["copy_to"]) for n in notes if n["copy_to"]}):
        text, placed, unplaced = copy_comments((ROOT / old).read_text(), (ROOT / new).read_text())
        if placed:
            (ROOT / new).write_text(text)
            said.append(f"copied {placed} comment line(s) from {old} into {new}")
        # Whatever the parsing above made of it, a note of the old file that isn't in the new one is said.
        text = (ROOT / new).read_text()
        missing = {n["text"][n["text"].index("#") :] for n in notes if n["path"] == old and n["copy_to"] == new}
        for comment in sorted({c.strip() for c in unplaced} | {c for c in missing if c not in text}):
            said.append(f"couldn't place in {new} (its field changed or repeats): copy by hand: {comment}")
    return said


def copy_comments(old: str, new: str) -> tuple[str, int, list[str]]:
    """`new` with the comments of `old` put back, how many lines were placed, and the ones that couldn't be.

    `etl update` writes a `.dvc` through a YAML load and dump, which keeps the fields and drops every comment. A
    comment block goes back above the line it preceded, an inline comment after its field; the line is found by its
    whole text, else by its key, and only when exactly one line matches."""
    old_lines, new_lines = old.splitlines(), new.splitlines()
    placed, unplaced = 0, []
    i = 0
    while i < len(old_lines):
        line = old_lines[i]
        if line.lstrip().startswith("#"):
            j = i
            while j < len(old_lines) and old_lines[j].lstrip().startswith("#"):
                j += 1
            block = [c for c in old_lines[i:j] if c not in new_lines]
            anchor = next((later for later in old_lines[j:] if later.strip()), None)
            at = len(new_lines) if anchor is None else line_like(new_lines, anchor)
            if block and at is not None:
                new_lines[at:at] = block
                placed += len(block)
            else:
                unplaced += block
            i = j
            continue
        if (m := INLINE_COMMENT.match(line)) and m.group("comment") not in new:
            at = line_like(new_lines, m.group("code"))
            if at is not None and not INLINE_COMMENT.match(new_lines[at]):
                new_lines[at] += "  " + m.group("comment")
                placed += 1
            else:
                unplaced.append(m.group("comment"))
        i += 1
    return "\n".join(new_lines) + "\n", placed, unplaced


def line_like(lines: list[str], wanted: str) -> int | None:
    """The index of the one line that reads like `wanted`: the same text, else the same YAML key."""
    wanted = INLINE_COMMENT.sub(lambda m: m.group("code"), wanted).strip()
    same = [k for k, line in enumerate(lines) if INLINE_COMMENT.sub(lambda m: m.group("code"), line).strip() == wanted]
    if len(same) != 1 and ":" in wanted:
        key = wanted.split(":", 1)[0] + ":"
        same = [k for k, line in enumerate(lines) if line.strip().startswith(key)]
    return same[0] if len(same) == 1 else None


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
        lines += [
            f"- `{s['path']}:{s['line']}` ({s['form']}{flags}): {s['text']}",
            f"  - What it asserts: {s.get('asserts', '')}",
        ]
    if not sanity:
        lines.append("None.")
    path.write_text("\n".join(lines) + "\n")


# What `/check-outdated-practices`' detector reads: some of its rules are on the metadata, not the code.
CHECKED_SUFFIXES = (".py", ".yml", ".yaml")


def new_step_files(namespace: str, new: str) -> list[str]:
    return [
        rel(p)
        for folder in new_folders(namespace, new)
        if folder.exists()
        for p in sorted(folder.rglob("*"))
        if p.is_file() and p.suffix in CHECKED_SUFFIXES and "__pycache__" not in p.parts
    ]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
