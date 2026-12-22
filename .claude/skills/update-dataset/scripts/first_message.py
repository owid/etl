"""The material for the first message of an update (step 0b): how the dataset is organized, and what to read about it.

The `start` stage calls it and writes `workbench/<short_name>/first_message.md`:

- **How the data is organized**, from the published garden dataset's metadata: each table, what a row is (its
  dimensions), and its indicators with their units.
- **What to read**, from the producer's links in the `.dvc`, the metadata and the step code, fetched by the fact check's
  `prepare.py`: each document with its link, and whether it could be opened. A page that couldn't is listed apart, and
  no archived copy is read in its place: the user hears about it first, and it is opened in their Chrome.

Claude writes the message: what each step does, which documents are worth reading first and why.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from run_state import ROOT

NAME = "first_message.md"
# How many indicators of a table are named; the rest are counted.
NAMED = 12
# What a link is, in the order worth reading.
ROLES = {
    "url_main": "the dataset's page",
    "linked-from-main": "linked from the dataset's page",
    "metadata": "cited in our metadata",
    "code": "cited in the step code",
    "license": "the license",
}
UNREAD = {"unreachable": "couldn't be opened", "thin": "opened almost empty", "archived": "read from an archived copy"}


def write(namespace: str, version: str, short_name: str, folder: Path) -> str:
    """Write the material and return the lines for the terminal."""
    step = f"{namespace}/{version}/{short_name}"
    tables, problem = organization(f"garden/{step}")
    docs, failed = documents(step)
    lines = ["# For the first message", "", "## How the data is organized", ""]
    lines += [f"NOT READ: {problem}"] if problem else describe_tables(tables)
    lines += ["", "## What to read (the edition of the last update: look for a newer one in step 3)", ""]
    lines += [f"NOT FETCHED: {failed}"] if failed else reading_list(docs)
    (folder / NAME).write_text("\n".join(lines) + "\n")
    unread = [d for d in docs if d["status"] in UNREAD]
    said = f"First message: {folder / NAME} ({len(tables)} table(s), {len(docs) - len(unread)} document(s) read"
    return said + (f", {len(unread)} that COULDN'T BE OPENED: tell the user, with the links)." if unread else ").")


def organization(path: str) -> tuple[list[dict], str | None]:
    """The published dataset's tables, or why they couldn't be read."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "fact-check-dataset/scripts"))
    import published_dataset

    try:
        return published_dataset.structure(path), None
    except (SystemExit, Exception) as error:  # no such dataset, no credentials, no network
        return [], f"{error}. Read it from the garden step and its metadata."


def describe_tables(tables: list[dict]) -> list[str]:
    lines = []
    for t in tables:
        indicators = t["indicators"]
        title = f": {t['title']}" if t["title"] else ""
        lines.append(f"- **`{t['table']}`**{title}. One row per {', '.join(t['dimensions']) or 'record'}; "
                     f"{len(indicators)} indicator(s).")  # fmt: skip
        headings = [heading for _, heading, _ in indicators]
        for name, heading, unit in indicators[:NAMED]:
            # A title several indicators share ("Value") tells them apart less than the short name does.
            shown = heading if heading and headings.count(heading) == 1 else f"`{name}`"
            lines.append(f"  - {shown}" + (f" ({unit})" if unit else ""))
        if len(indicators) > NAMED:
            lines.append(f"  - … and {len(indicators) - NAMED} more")
    return lines


def documents(step: str) -> tuple[list[dict], str | None]:
    """The producer's documents behind a step, as the fact check's `prepare.py` fetched them, or why it failed."""
    script = ROOT / ".claude/skills/fact-check-dataset/scripts/prepare.py"
    try:
        result = subprocess.run(
            [sys.executable, str(script), step, "--context", "claims"],
            capture_output=True,
            text=True,
            cwd=ROOT,
            timeout=300,
        )
    except subprocess.TimeoutExpired:
        return [], "`prepare.py` took more than 5 minutes: run it by hand"
    index = ROOT / "ai/fact-check" / step / "docs/index.json"
    if result.returncode or not index.exists():
        return [], f"`prepare.py` failed ({(result.stderr or result.stdout).strip()[-300:]}): run it by hand"
    return [d for d in json.loads(index.read_text()) if d["status"] not in ("data", "not-fetched")], None


def reading_list(docs: list[dict]) -> list[str]:
    """The documents read live, then the ones that weren't, each with its link."""
    order = list(ROLES)
    docs = sorted(docs, key=lambda d: order.index(d["role"]) if d["role"] in order else len(order))
    link = lambda d: f"[{' '.join((d.get('title') or d['url']).split())[:100]}]({d['url']})"  # noqa: E731
    lines = [f"- {link(d)}: {ROLES.get(d['role'], d['role'])}" for d in docs if d["status"] not in UNREAD]
    unread = [f"- {link(d)}: {UNREAD[d['status']]}" for d in docs if d["status"] in UNREAD]
    if not lines:
        lines = ["- No document could be read."]
    if unread:
        lines += ["", "### Couldn't be opened: say so in the message, then open each in the user's Chrome", "", *unread]
    return lines
