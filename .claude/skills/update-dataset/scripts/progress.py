"""Track the /update-dataset checklist in workbench/<short_name>/progress.md, and report what is still open.

    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py init <short_name>
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name> --before handoff
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name> --before merge
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name>
    .venv/bin/python .claude/skills/update-dataset/scripts/progress.py tick <short_name> <id> --evidence "<artifact, link or reason>"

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

Checks you tell the user you'll run go in the "Added during this update" section, as new `- [ ]` items.

`check` lists every item due by the given checkpoint that is still open, or ticked without evidence, and exits with 1
when there is any. The checkpoints are `<!-- checkpoint: <name> -->` lines in the checklist: `--before handoff`
covers the skill items above the "handoff" marker, `--before merge` those above the "merge" marker, and no flag covers
them all. Items added during the update are always due. `check` also fails when progress.md lacks an item the skill's
checklist now has (an update resumed from a file written by an older version of the skill).

`check` with no flag runs after the merge, so it also asks GitHub whether the tracking issue is closed. The issue is
`source.tracking_issue` in workbench/<short_name>/update-context.yml (`owid/owid-issues#NNNN`, or null when the update
has none); the check fails while that issue is open, when the field is missing, or when `gh` can't tell.
"""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

import yaml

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
    for title, found in [
        ("Missing from progress.md (copy them in from the skill's checklist)", missing),
        ("Open", open_items),
        ("Ticked without evidence (add ' | evidence: <artifact, link or reason>')", no_evidence),
    ]:
        if found:
            print(f"{title} ({len(found)}):")
            for text in found:
                print(f"  - {text[:160]}")
    # After the merge, the tracking issue must be closed on GitHub, not only ticked in progress.md.
    issue_problem = tracking_issue_problem(short_name) if before is None else None
    if issue_problem:
        print(f"Tracking issue: {issue_problem}")
    if missing or open_items or no_evidence or issue_problem:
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
    result = subprocess.run(
        ["gh", "issue", "view", m.group("number"), "-R", m.group("repo"), "--json", "state,url"],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return f"`gh issue view` failed for {issue}: {result.stderr.strip()}"
    state = json.loads(result.stdout)
    if state["state"] != "CLOSED":
        return f"{issue} is still {state['state'].lower()}; close it ({state['url']})."
    return None


def tick(short_name: str, name: str, evidence: str) -> None:
    path = WORKBENCH / short_name / "progress.md"
    if not path.exists():
        sys.exit(f"{path} doesn't exist. Run `progress.py init {short_name}` first.")
    evidence = " ".join(evidence.split())
    if not evidence:
        sys.exit("Give the evidence: the artifact, link or reason that shows the item is done.")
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
    lines[number] = f"- [x] {text}{EVIDENCE_MARKER} {evidence}"
    path.write_text("\n".join(lines) + "\n")
    print(f"Ticked: {text[:120]}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["init", "check", "tick"])
    parser.add_argument("short_name")
    parser.add_argument("item", nargs="?", help="tick: the item's id (an added item: the start of its text).")
    parser.add_argument("--before", help="check: only the skill items above this checkpoint (handoff, merge).")
    parser.add_argument("--evidence", help="tick: the artifact, link or reason that shows the item is done.")
    args = parser.parse_args()
    if args.command == "init":
        init(args.short_name)
    elif args.command == "tick":
        if args.item is None or args.evidence is None:
            parser.error("tick needs the item's id and --evidence")
        tick(args.short_name, args.item, args.evidence)
    else:
        check(args.short_name, args.before)


if __name__ == "__main__":
    main()
