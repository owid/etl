"""Track the /update-dataset checklist in workbench/<short_name>/progress.md, and report what is still open.

    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py init <short_name>
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name> --before handoff
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name> --before merge
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name>
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py tick <short_name> <id> --evidence "<artifact, link or reason>"
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py tick <short_name> <id> --evidence "<...>" --partial "<what wasn't done>"
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py reopen <short_name> <id> [<id> ...]

`init` copies every item of the skill's checklist (`checklist.md`, next to SKILL.md) into progress.md (it refuses to
overwrite an existing file, so a resumed update keeps its state). Close an item by ticking it and writing what shows it
was done after " | evidence: ", for example:

    - [x] [7-entities] Run the empty-entity audit ... | evidence: workbench/<short_name>/empty_entities.md
    - [x] [6] Grapher step: run + verify ... | evidence: N/A, the dataset has no grapher step
    - [x] [7-years] Run `check-hardcoded-years` ... | evidence: skipped at the user's request (listed in the PR's open items)

Each item starts with its id in brackets. The id names the item, so an item can be reworded in the skill without
breaking an update that is resumed on an older progress.md; a progress.md written before items had ids is matched by
its items' text.

`tick` does that edit for one item, named by its id (or, for an item added during the update, by the start of its
text): it ticks the box and writes the evidence, replacing any evidence already there. It refuses an empty evidence
and an id that matches no item or several.

An item done only in part (a skill's script run without the rest of the skill, one note tested out of six) is ticked
with `--partial "<what wasn't done>"`: it stops blocking the checkpoints, and `check`, `status`, the hand-off and the
PR body list it with what is left, until it is ticked again without `--partial`. Keep it under "Still open" in every
message until then. `tick` reminds of this when the item names a skill.

An audit ([6b], [6b-docs], [6c-bis], [7-years], [7-entities], [7-prose]) is only as good as the files it read. `tick`
fingerprints them in workbench/<short_name>/audits.json, with the dependencies the DAG gives the dataset's steps, and
`check` lists each closed audit whose files or dependencies changed since, committed or not, with what changed: run it again on what changed and tick it again. These reopened audits block the
"merge" checkpoint, not "handoff": during the user's review the edits keep coming, so run them once, at the end. An audit closed as N/A or skipped is
not followed. Chart configs edited on staging aren't files, so after such an edit `reopen` the audits that read them.

Checks you tell the user you'll run go in the "Added during this update" section, as new `- [ ]` items.

`check` lists every item due by the given checkpoint that is still open, ticked without evidence, or reopened by a later
edit, and exits with 1 when there is any. The checkpoints are `<!-- checkpoint: <name> -->` lines in the checklist: `--before handoff`
covers the skill items above the "handoff" marker, `--before merge` those above the "merge" marker, and no flag covers
them all. Items added during the update are always due. `check` also fails when progress.md lacks an item the skill's
checklist now has (an update resumed from a file written by an older version of the skill).

`check` with no flag runs after the merge, so it also asks GitHub whether the tracking issue is closed. The issue is
`source.tracking_issue` in workbench/<short_name>/update-context.yml (`owid/owid-issues#NNNN`, or null when the update
has none); the check fails while that issue is open, when the field is missing, or when `gh` can't tell.
"""

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

import yaml

# Next to this file, so the script runs from anywhere.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_state import gh  # noqa: E402

CHECKLIST = Path(__file__).resolve().parents[1] / "checklist.md"
# The repository root (scripts/ -> update-dataset/ -> skills/ -> .claude/ -> root), so the script runs from anywhere.
WORKBENCH = Path(__file__).resolve().parents[4] / "workbench"
ADDED_HEADING = "## Added during this update"
ITEM = re.compile(r"^- \[(?P<mark>[ xX])\] (?P<text>.+)$")
CHECKPOINT = re.compile(r"^<!-- checkpoint: (?P<name>[a-z]+) -->$")
# An item's text starts with its id in brackets, e.g. "[5c] Country harmonization audit: ...".
ITEM_ID = re.compile(r"^\[(?P<id>[\w.-]+)\] ")
# Evidence follows the item text after " | evidence: " (item texts contain dashes, so a dash can't mark it).
EVIDENCE_MARKER = " | evidence:"
EVIDENCE = re.compile(r" \| evidence: (?P<evidence>\S.*)$")
# What is left of an item ticked with `--partial` follows its evidence.
PARTIAL_MARKER = " | partial:"
PARTIAL = re.compile(r" \| partial: (?P<left>\S.*)$")
SKILLS = Path(__file__).resolve().parents[2]
# A skill an item names: `/check-metadata-style`, `check-empty-entities`, `/owid-staff:draft-data-update-post`.
SKILL_NAME = re.compile(r"`/?(?P<plugin>[a-z-]+:)?(?P<name>[a-z][a-z0-9-]+)`")
# What each audit reads: the metadata text, the time bounds set in it, the data (step code, snapshots, dependencies) and
# the charts authored in ETL.
AUDITS = {
    "6b": {"metadata"},
    "6b-docs": {"metadata", "charts"},
    "6c-bis": {"metadata", "data"},
    "7-years": {"time_bounds", "data", "charts"},
    "7-entities": {"data", "charts"},
    "7-prose": {"metadata", "data", "charts"},
}
AUDITS_FILE = "audits.json"
# A line of a `.meta.yml` that sets a time bound: minTime, timelineMaxTime, a map's `time`, ... Only these count for an
# audit of the time bounds, so a wording edit doesn't reopen it.
TIME_BOUND = re.compile(rb"^.*\b(?:\w+T|t)ime:.*$", re.M)
NOT_RUN = re.compile(r"^(n/?a\b|skipped)", re.I)
TRACKING_ISSUE = re.compile(r"^(?P<repo>[\w.-]+/[\w.-]+)#(?P<number>\d+)$")


def checklist() -> tuple[list[str], dict[str, int]]:
    """Return the skill's checklist items in order, and the number of items above each checkpoint."""
    items, checkpoints = [], {}
    for line in CHECKLIST.read_text().splitlines():
        if m := ITEM.match(line):
            items.append(m.group("text"))
        elif m := CHECKPOINT.match(line):
            checkpoints[m.group("name")] = len(items)
    assert items, f"No checklist items found in {CHECKLIST}."
    ids = [item_id(text) for text in items]
    assert all(ids), f"Every item in {CHECKLIST} needs an id in brackets: '- [ ] [<id>] <text>'."
    assert len(set(ids)) == len(ids), f"Duplicate item ids in {CHECKLIST}."
    return items, checkpoints


def item_id(text: str) -> str | None:
    """The id an item's text starts with, or None for an item without one."""
    m = ITEM_ID.match(text)
    return m.group("id") if m else None


def item_keys(items: list[str]) -> dict[str, str]:
    """Map each way progress.md can name a skill item (its id, or its text without the id) to the item's id."""
    keys = {}
    for text in items:
        id_ = item_id(text)
        assert id_ is not None
        keys[id_] = id_
        keys[ITEM_ID.sub("", text)] = id_
    return keys


def init(short_name: str) -> None:
    path = WORKBENCH / short_name / "progress.md"
    if path.exists():
        sys.exit(f"{path} already exists; keep it (resumed update), or delete it first for a fresh start.")
    items, _ = checklist()
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"# Progress: {short_name}", "", "## Checklist", ""]
    lines += [f"- [ ] {text}" for text in items]
    lines += ["", ADDED_HEADING, "", "<!-- Checks you told the user you'd run, as `- [ ] ...` items. -->", ""]
    path.write_text("\n".join(lines))
    print(f"Wrote {path} with {len(items)} items.")


def check(short_name: str, before: str | None) -> None:
    path = WORKBENCH / short_name / "progress.md"
    if not path.exists():
        sys.exit(f"{path} doesn't exist. Run `progress.py init {short_name}` first.")
    items, checkpoints = checklist()
    if before is not None and before not in checkpoints:
        sys.exit(f"Unknown checkpoint '{before}'; the skill's checklist defines: {', '.join(checkpoints)}.")
    keys = item_keys(items)
    # Skill items below the checkpoint aren't due yet; items added during the update always are.
    not_due = {item_id(text) for text in items[checkpoints[before] :]} if before is not None else set()

    # Read progress.md. A skill item is keyed by its id, whether progress.md names it by id or (a file written before
    # items had ids) by its text; an item added during the update is keyed by its text.
    rows = {}
    for line in path.read_text().splitlines():
        if m := ITEM.match(line):
            text = m.group("text")
            name = text.split(EVIDENCE_MARKER)[0].rstrip()
            key = keys.get(item_id(name) or name, name)
            rows[key] = (name, m.group("mark") != " ", bool(EVIDENCE.search(text)))

    missing = [text for text in items if item_id(text) not in rows]
    open_items = [name for key, (name, ticked, _) in rows.items() if not ticked and key not in not_due]
    no_evidence = [name for name, ticked, evidence in rows.values() if ticked and not evidence]
    closed = {key for key, (_, ticked, _) in rows.items() if ticked}
    reopened = [
        f"[{key}] {', '.join(files[:5])}" + (f" and {len(files) - 5} more" if len(files) > 5 else "")
        for key, files in changed_since_closed(short_name).items()
        if key in closed
    ]
    in_part = [f"[{key}] not done: {left}" for key, left in partials(short_name)]
    # While the user reviews, edits keep coming: the audits they reopen run once, on the final version.
    later = before == "handoff"
    for title, found in [
        ("Missing from progress.md (copy them in from the skill's checklist)", missing),
        ("Open", open_items),
        ("Ticked without evidence (add ' | evidence: <artifact, link or reason>')", no_evidence),
        (
            "Closed before a later edit to what they read ("
            + (
                "not due yet: run each once, on the final version, before the merge"
                if later
                else "run again on these files, then tick again"
            )
            + ")",
            reopened,
        ),
        ("Done in part (not blocking; list each under 'Still open' until it is finished)", in_part),
    ]:
        if found:
            print(f"{title} ({len(found)}):")
            for text in found:
                print(f"  - {text}")
    # After the merge, the tracking issue must be closed on GitHub, not only ticked in progress.md.
    issue_problem = tracking_issue_problem(short_name) if before is None else None
    if issue_problem:
        print(f"Tracking issue: {issue_problem}")
    if missing or open_items or no_evidence or (reopened and not later) or issue_problem:
        sys.exit(1)
    pending = sum(1 for key, (_, ticked, _) in rows.items() if not ticked and key in not_due)
    scope = f"due before '{before}' " if before is not None else ""
    print(f"Every item {scope}is closed with evidence." + (f" {pending} later item(s) still open." if pending else ""))


def tracking_issue_problem(short_name: str) -> str | None:
    """Return why the tracking issue in update-context.yml isn't confirmed closed, or None when it is (or there's none)."""
    path = WORKBENCH / short_name / "update-context.yml"
    if not path.exists():
        return f"{path} doesn't exist, so the tracking issue can't be checked."
    source = (yaml.safe_load(path.read_text()) or {}).get("source") or {}
    if "tracking_issue" not in source:
        return f"record `source.tracking_issue` in {path} (`owid/owid-issues#NNNN`, or null when there is none)."
    issue = source["tracking_issue"]
    if issue is None:
        return None
    m = TRACKING_ISSUE.match(str(issue).strip())
    if m is None:
        return f"`source.tracking_issue: {issue}` isn't in the form `owid/owid-issues#NNNN`."
    result = gh("issue", "view", m.group("number"), "-R", m.group("repo"), "--json", "state,url")
    if result.returncode != 0:
        return f"`gh issue view` failed for {issue}: {result.stderr.strip()}"
    state = json.loads(result.stdout)
    if state["state"] != "CLOSED":
        return f"{issue} is still {state['state'].lower()}; close it ({state['url']})."
    return None


def partials(short_name: str) -> list[tuple[str, str]]:
    """(id or text, what wasn't done) for each item ticked with `--partial`."""
    path = WORKBENCH / short_name / "progress.md"
    if not path.exists():
        return []
    keys = item_keys(checklist()[0])
    found = []
    for line in path.read_text().splitlines():
        m = ITEM.match(line)
        if m and m.group("mark") != " " and (left := PARTIAL.search(m.group("text"))):
            name = m.group("text").split(EVIDENCE_MARKER)[0].rstrip()
            found.append((keys.get(item_id(name) or name, name), left.group("left")))
    return found


def skills_named(text: str) -> list[str]:
    """The skills an item's text names: a backticked name with a SKILL.md in this repo, or one from a plugin."""
    found = []
    for m in SKILL_NAME.finditer(text):
        if m.group("plugin") or (SKILLS / m.group("name") / "SKILL.md").exists():
            found.append((m.group("plugin") or "") + m.group("name"))
    return list(dict.fromkeys(found))


def fingerprint(short_name: str, reads: set[str]) -> dict[str, str] | None:
    """A hash per file an audit reads, and per step whose dependencies it relies on, for this dataset's new version; None
    without a run.json to say which that is.
    Hashes rather than a commit: they don't change when the same content is committed or rebased."""
    run_file = WORKBENCH / short_name / "run.json"
    if not run_file.exists():
        return None
    run = json.loads(run_file.read_text())
    namespace, version = run.get("namespace"), run.get("new_version")
    if not namespace or not version:
        return None
    root = WORKBENCH.parent
    # A version folder can hold other datasets updated the same day; `shared.*` helpers count for every one.
    names = {short_name, "shared"} | {uri.rsplit("/", 1)[-1].split(".")[0] for uri in run.get("snapshots", [])}
    found = {}

    def add(path: Path, content: bytes) -> None:
        found[str(path.relative_to(root))] = hashlib.sha1(content).hexdigest()

    folders = [root / "snapshots" / namespace / version]
    folders += [root / "etl/steps/data" / c / namespace / version for c in ("meadow", "garden", "grapher")]
    for folder in folders:
        for path in sorted(folder.rglob("*")) if folder.exists() else []:
            if path.is_dir() or "__pycache__" in path.parts:
                continue
            if path.relative_to(folder).parts[0].split(".")[0] not in names:
                continue
            content = path.read_bytes()
            if path.suffix == ".dvc":
                # The `.dvc` holds both: the source's metadata, and after `outs:` the data file's own hash.
                text, _, outs = content.partition(b"\nouts:")
                if "metadata" in reads:
                    add(path, text + (outs if "data" in reads else b""))
                elif "data" in reads:
                    add(path, outs)
            elif path.name.endswith(".meta.yml"):
                if "metadata" in reads:
                    add(path, content)
                elif "time_bounds" in reads and (bounds := TIME_BOUND.findall(content)):
                    add(path, b"\n".join(bounds))
            elif "data" in reads:
                add(path, content)
    if "charts" in reads:
        for folder in sorted((root / "etl/steps/viz").glob(f"*/{namespace}")):
            for path in sorted(p for p in folder.rglob("*") if p.is_file() and "__pycache__" not in p.parts):
                add(path, path.read_bytes())
    for step, deps in dag_steps(root, namespace).items():
        kind, _, uri = step.partition("://")
        parts = uri.split("/")
        if kind == "viz":
            read = "charts" in reads and parts[1] == namespace
        else:
            own = parts[-3:-1] == [namespace, version] and parts[-1].split(".")[0] in names
            read = "data" in reads and own
        if read and deps:
            found[f"dependencies of {step}"] = hashlib.sha1("\n".join(sorted(deps)).encode()).hexdigest()
    return found


def dag_steps(root: Path, namespace: str) -> dict[str, set[str]]:
    """The dependencies of each active step, from the DAG files that name the namespace. Repointing one of them to
    another version changes the data and no file of the dataset."""
    from etl.dag_helpers import load_single_dag_file

    steps = {}
    for path in sorted((root / "dag").glob("*.yml")):
        if f"/{namespace}/" in path.read_text():
            steps |= load_single_dag_file(path)
    return steps


def read_audits(short_name: str) -> dict[str, dict[str, str]]:
    path = WORKBENCH / short_name / AUDITS_FILE
    return json.loads(path.read_text()) if path.exists() else {}


def record_audit(short_name: str, key: str | None, evidence: str | None) -> None:
    """Remember what an audit read when it closed; forget it when it reopens or didn't run."""
    if key not in AUDITS:
        return
    audits = read_audits(short_name)
    audits.pop(key, None)
    files = None if evidence is None or NOT_RUN.match(evidence) else fingerprint(short_name, AUDITS[key])
    if files is not None:
        audits[key] = files
    (WORKBENCH / short_name / AUDITS_FILE).write_text(json.dumps(audits, indent=1) + "\n")


def changed_since_closed(short_name: str) -> dict[str, list[str]]:
    """For each audit with a record, the files it reads that were edited, added or removed since it closed."""
    changed = {}
    for key, before in read_audits(short_name).items():
        now = fingerprint(short_name, AUDITS.get(key, set())) or {}
        files = sorted(path for path in before.keys() | now.keys() if before.get(path) != now.get(path))
        if files:
            changed[key] = files
    return changed


def reopen(short_name: str, names: list[str]) -> None:
    path = WORKBENCH / short_name / "progress.md"
    if not path.exists():
        sys.exit(f"{path} doesn't exist. Run `progress.py init {short_name}` first.")
    keys = item_keys(checklist()[0])
    lines, found = path.read_text().splitlines(), {}
    for number, line in enumerate(lines):
        if m := ITEM.match(line):
            text = m.group("text").split(EVIDENCE_MARKER)[0].rstrip()
            key = keys.get(item_id(text) or text)
            if key in names:
                found[key] = (number, text)
    unknown = [name for name in names if name not in found]
    if unknown:
        sys.exit(f"No item {', '.join(unknown)} in {path}: nothing was reopened.")
    for key, (number, text) in found.items():
        lines[number] = f"- [ ] {text}"
        record_audit(short_name, key, None)
        print(f"Reopened: {text[:120]}")
    path.write_text("\n".join(lines) + "\n")


def tick(short_name: str, name: str, evidence: str, partial: str | None = None) -> None:
    path = WORKBENCH / short_name / "progress.md"
    if not path.exists():
        sys.exit(f"{path} doesn't exist. Run `progress.py init {short_name}` first.")
    evidence = " ".join(evidence.split())
    if not evidence:
        sys.exit("Give the evidence: the artifact, link or reason that shows the item is done.")
    if PARTIAL_MARKER.strip() in evidence:
        sys.exit("Say what wasn't done with --partial, not inside the evidence.")
    partial = " ".join(partial.split()) if partial is not None else None
    if partial == "":
        sys.exit("Say what wasn't done: --partial takes the part that is left.")
    items, _ = checklist()
    keys = item_keys(items)
    lines = path.read_text().splitlines()
    hits = []
    for number, line in enumerate(lines):
        if m := ITEM.match(line):
            text = m.group("text").split(EVIDENCE_MARKER)[0].rstrip()
            # A skill item matches by its id, whichever way progress.md names it; an added item by its text's start.
            key = keys.get(item_id(text) or text)
            if key == name or (key is None and text.startswith(name)):
                hits.append((number, text))
    if not hits:
        sys.exit(f"No item '{name}' in {path}. Ids are the bracketed names in checklist.md, e.g. 5c or 7-years.")
    if len(hits) > 1:
        found = "\n".join(f"  - {text[:120]}" for _, text in hits)
        sys.exit(f"'{name}' matches {len(hits)} items in {path}; name one exactly:\n{found}")
    number, text = hits[0]
    lines[number] = f"- [x] {text}{EVIDENCE_MARKER} {evidence}" + (f"{PARTIAL_MARKER} {partial}" if partial else "")
    path.write_text("\n".join(lines) + "\n")
    record_audit(short_name, keys.get(item_id(text) or text), evidence)
    print(f"Ticked{' in part' if partial else ''}: {text[:120]}")
    named = skills_named(text)
    if partial:
        print(f"Left: {partial}. List it under 'Still open' until the item is ticked again without --partial.")
    elif named and not NOT_RUN.match(evidence):
        print(
            f"This item names {', '.join('/' + n for n in named)}: when only part of a skill ran (its script without "
            'the rest), tick it again with --partial "<what wasn\'t run>".'
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["init", "check", "tick", "reopen"])
    parser.add_argument("short_name")
    parser.add_argument("item", nargs="*", help="tick: the item's id (an added item: its start); reopen: the ids.")
    parser.add_argument("--before", help="check: only the skill items above this checkpoint (handoff, merge).")
    parser.add_argument("--evidence", help="tick: the artifact, link or reason that shows the item is done.")
    parser.add_argument("--partial", help="tick: what wasn't done, for an item closed only in part.")
    args = parser.parse_args()
    if args.command == "init":
        init(args.short_name)
    elif args.command == "tick":
        if len(args.item) != 1 or args.evidence is None:
            parser.error("tick needs one item's id and --evidence")
        tick(args.short_name, args.item[0], args.evidence, args.partial)
    elif args.command == "reopen":
        if not args.item:
            parser.error("reopen needs the ids of the items to reopen")
        reopen(args.short_name, args.item)
    else:
        check(args.short_name, args.before)


if __name__ == "__main__":
    main()
