"""SessionStart hook: when this branch has an open /update-dataset run, say how to resume it; otherwise print nothing.

A run is open when `workbench/<short_name>/run.json` names the current branch and its progress.md still has an
unticked item. The line it prints reaches the session's context at startup, on resume and after a compaction, which is
when the skill's own text may be gone. It reads two small files per run and imports nothing from etl, so it stays fast.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
OPEN_ITEM = re.compile(r"^- \[ \] ", re.M)


def open_runs(workbench: Path, branch: str) -> list[str]:
    found = []
    for run_file in sorted(workbench.glob("*/run.json")):
        try:
            run = json.loads(run_file.read_text())
        except (OSError, ValueError):
            continue
        progress = run_file.parent / "progress.md"
        if run.get("branch") == branch and progress.exists() and OPEN_ITEM.search(progress.read_text()):
            found.append(run_file.parent.name)
    return found


def main() -> None:
    branch = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"], capture_output=True, text=True, cwd=ROOT
    ).stdout.strip()
    if not branch or branch == "HEAD":
        return
    for short_name in open_runs(ROOT / "workbench", branch):
        print(
            f"An /update-dataset run for {short_name} is open on this branch. Before continuing it, run "
            f"`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py status {short_name}` and re-read "
            ".claude/skills/update-dataset/SKILL.md."
        )


if __name__ == "__main__":
    main()
