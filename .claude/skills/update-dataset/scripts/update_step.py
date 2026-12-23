"""Run the mechanical part of one /update-dataset stage, and say what's left for judgment.

    .venv/bin/python .claude/skills/update-dataset/scripts/update_step.py status <short_name>
    .venv/bin/python .claude/skills/update-dataset/scripts/update_step.py start <namespace>/<old_version>/<short_name>
    .venv/bin/python .claude/skills/update-dataset/scripts/update_step.py <stage> <short_name> [options]

Each stage reads what earlier stages settled from `workbench/<short_name>/run.json`, writes its full result to the
workbench, and prints a short summary: what it found, what it left for judgment and which reference file covers that.
Nothing a stage prints needs copying into a later command.

A stage that would write to a shared place (the DAG, the staging or wizard database, a commit, a push, the PR) only
shows what it would do, unless given `--apply`. Local rebuilds (`etlr --force --only`), `checks sanity`'s flag flip
(reverted after the run) and `schedule`'s `git pull` of the owid-issues checkout run without it. No stage writes
reader-facing text: FAUST, descriptions and announcements stay with Claude and the user.

`<stage> --help` lists a stage's options. The stages, in the order an update reaches them, are listed by
`update_step.py --help`.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# The stage modules sit next to this file; put them on the path however the script is started.
sys.path.insert(0, str(Path(__file__).resolve().parent))

import progress  # noqa: E402
from run_state import RunError, read_run, workbench  # noqa: E402

# Each stage: the module that runs it, and one line for `--help`. Modules are imported only when their stage runs, so
# `status` stays fast and doesn't need a database.
STAGES = {
    "status": (None, "where the run is: the first open checklist item and the file to read for it"),
    "start": ("stage_start", "resolve the dataset, versions and companions; workbench, checklist, pipeline overview"),
    "bump": ("stage_bump", "run `etl update` (dry run unless --apply), then check the DAG and the copied files"),
    "compare": ("stage_compare", "old against new: the snapshot file, or a channel's built tables, into changes.md"),
    "checks": ("stage_checks", "sanity-check logs and the country harmonization audit"),
    "preflight": ("stage_preflight", "metadata coverage, .dvc freshness, links and anchors, carried-over numbers"),
    "schedule": ("stage_schedule", "the scheduled-issue workflow in owid-issues"),
    "staging": ("stage_staging", "upsert, indicator mapping and upgrade, and the sweeps after it"),
    "downstream": ("stage_downstream", "consumers still on the old version"),
    "archive": ("stage_archive", "removing the old version from the DAG: what remains, and the checks after"),
    "handoff": ("stage_handoff", "the QA hand-off: links, most-viewed pages, open items"),
    "pr": ("stage_pr", "commit and push with the branch check; the PR body's mechanical parts"),
}

# What the stages write, so `status` can show what a resumed run already has.
STAGE_OUTPUTS = {
    "pipeline_overview.md", "first_message.md", "previous_update.md", "producer_docs.md", "notes_to_check.md", "changes.md", "sanity_checks.md", "harmonization_audit.md",
    "edit_meadow.md", "edit_garden.md", "edit_grapher.md", "producer-history.md", "chart_changes.md", "text_mentions.json", "static_images.md",
    "preflight.md", "indicator_mapping.json", "staging_upsert.md", "staging_map.md", "staging_upgrade.md",
    "staging_verify.md", "references.json", "downstream.md", "handoff.md", "pr_body.md",
    "production.md",
}  # fmt: skip

REFERENCE = Path(__file__).resolve().parents[1] / "reference"
# The reference file for each checklist item, so `status` can say what to read next. The spine's stage table is the
# map for humans; this is the same map for the script, and a test keeps the two in step.
ITEM_FILES = {
    **dict.fromkeys(["0-inputs", "0-workbench", "0b", "1", "1a-bis", "1b", "1c", "1d", "2"], "etl-update.md"),
    **dict.fromkeys(["3", "3-docs"], "snapshot.md"),
    **dict.fromkeys(["4", "5", "5-new", "6", "6a"], "data-steps.md"),
    "5b": "sanity-checks.md",
    **dict.fromkeys(["5c", "5d"], "harmonization.md"),
    **dict.fromkeys(["6b", "6b-docs", "6b-changelog", "6c"], "metadata.md"),
    **dict.fromkeys(["6c-bis", "7-anomalist"], "fact-check.md"),
    "producer-log": "producer-issues.md",
    "producer-message": "producer-issues.md",
    "6d": "scheduled-issue.md",
    **dict.fromkeys(["commit", "commit-final", "pr-review", "10"], "pr-and-review.md"),
    **dict.fromkeys(["7-pull", "7"], "indicator-upgrade.md"),
    **dict.fromkeys(["7-years", "7-entities", "7-prose", "7-images"], "staging-audits.md"),
    **dict.fromkeys(["downstream", "silent-breakage"], "downstream.md"),
    "archive": "archive-and-reorder.md",
    **dict.fromkeys(["approve", "qa", "release-check", "production", "articles", "lessons"], "qa-handoff.md"),
    **dict.fromkeys(["8", "9", "9b", "9-post", "8-close"], "announcements.md"),
}


# The sections of each item whose id doesn't name its step: how their headings start.
ITEM_SECTIONS = {
    "0-inputs": ("Inputs",),
    "5b": ("5b) ", "5b-bis) "),
    **dict.fromkeys(["commit", "commit-final"], ("Committing and pushing",)),
    "pr-review": ("PR review by the author",),
    "downstream": ("Downstream dependency check",),
    "silent-breakage": ("Silent-breakage check",),
    "archive": ("Removing the old version",),
    **dict.fromkeys(["approve", "qa", "release-check"], ("Final QA hand-off",)),
    "production": ("After the merge: production",),
    "articles": ("After the merge: the articles",),
    "lessons": ("The last step: the lessons",),
    "producer-log": ("The log", "Attribution first", "The documentation check", "Earlier reports"),
    "producer-message": ("Finding the contact", "The draft", "After it is sent"),
}
# A section that closes a file and holds for every step in it.
TIPS = "Guardrails and tips"


def sections(text: str) -> list[tuple[str, int, int]]:
    """(heading, first line, last line) of each `## ` section of a reference file."""
    lines = text.splitlines()
    starts = [n for n, line in enumerate(lines, start=1) if line.startswith("## ")]
    ends = [n - 1 for n in starts[1:]] + [len(lines)]
    return [(lines[a - 1][3:].strip(), a, b) for a, b in zip(starts, ends)]


def where_to_read(key: str) -> str:
    """The reference file of an item with the lines of its section, so a run reads those and not the whole file."""
    path = REFERENCE / ITEM_FILES[key]
    # "6b-docs" is part of step 6b; "1a-bis" and "6c-bis" are steps of their own.
    step = key if key.endswith("-bis") else key.split("-")[0]
    start = ITEM_SECTIONS.get(key, (f"{step}) ",))
    found = [s for s in sections(path.read_text()) if s[0].startswith(start)]
    found += [s for s in sections(path.read_text()) if s[0] == TIPS] if found else []
    parts = [f'lines {a}-{b} "{heading}"' for heading, a, b in found]
    return f".claude/skills/update-dataset/reference/{path.name}" + (f", {'; '.join(parts)}" if parts else "")


def status(short_name: str) -> int:
    """Print the run's settled facts, the first open checklist item and the section to read for it."""
    try:
        run = read_run(short_name)
    except RunError as e:
        print(f"No run file yet ({e}).")
        run = {}
    if run:
        shown = ["namespace", "old_version", "new_version", "branch", "pr", "tracking_issue"]
        print("Run: " + ", ".join(f"{key}={run[key]}" for key in shown if run.get(key) is not None))

    path = workbench(short_name) / "progress.md"
    if not path.exists():
        print(f"No {path}: start with `update_step.py start <dataset>`.")
        return 1
    items, _ = progress.checklist()
    keys = progress.item_keys(items)
    open_items, done = [], 0
    for line in path.read_text().splitlines():
        if m := progress.ITEM.match(line):
            text = m.group("text").split(progress.EVIDENCE_MARKER)[0].rstrip()
            if m.group("mark") != " ":
                done += 1
            else:
                open_items.append((keys.get(progress.item_id(text) or text), text))
    print(f"Checklist: {done} closed, {len(open_items)} open.")
    outputs = sorted(p.name for p in workbench(short_name).iterdir() if p.name in STAGE_OUTPUTS)
    if outputs:
        print(f"Stage outputs on disk (read them before redoing a stage; tick what they settle): {', '.join(outputs)}")
    for key, left in progress.partials(short_name):
        print(f"Done in part: [{key}] {left}")
    if not open_items:
        print("Nothing open. Before merging, run `progress.py check <short_name>`.")
        return 0
    key, text = open_items[0]
    print(f"Next: {text[:200]}")
    if key in ITEM_FILES:
        print(f"Read: {where_to_read(key)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    stages = "\n".join(f"  {name:<11} {line}" for name, (_, line) in STAGES.items())
    parser = argparse.ArgumentParser(
        description=__doc__, epilog=f"stages:\n{stages}", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("stage", choices=STAGES)
    parser.add_argument("rest", nargs=argparse.REMAINDER, help="the stage's own arguments (`<stage> --help`)")
    args = parser.parse_args(argv)

    if args.stage == "status":
        if len(args.rest) != 1:
            parser.error("status takes the dataset's short name")
        return status(args.rest[0])

    module = __import__(STAGES[args.stage][0])
    try:
        return module.main(args.rest) or 0
    except RunError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
