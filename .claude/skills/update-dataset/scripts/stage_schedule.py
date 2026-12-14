"""Stage `schedule` (item [6d]): the scheduled-issue workflow in owid-issues.

    update_step.py schedule <short_name>

It pulls the owid-issues checkout named by `OWID_ISSUES_DIR` in `.env`, finds the workflows that may cover the dataset
(exact name, fuzzy filename, content: group workflows count), and checks each: the cron's period against
`dataset.update_period_days`, the filename convention, the `.yml` extension (without it GitHub ignores the file), and
the issue body (the `/update-dataset <short_name>` command naming every dataset, no version, no generic checklist).

Left to judgment: whether the cron fires shortly after the producer's release window (propose a change with a comment
and ask before committing), the body fix (auto-applied, keeping dataset-specific steps), a new workflow when none
exists (ask first), the assignee, and the commit straight to owid-issues' main (reference/scheduled-issue.md).
"""

from __future__ import annotations

import argparse
import subprocess
import sys

import yaml
from owid_issues import body_problems, find_workflows, issues_dir
from run_state import ROOT, need, read_run


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py schedule", description=__doc__)
    parser.add_argument("short_name")
    args = parser.parse_args(argv)
    run = read_run(args.short_name)
    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")

    checkout = issues_dir()
    if checkout is None or not checkout.exists():
        print(
            "OWID_ISSUES_DIR isn't set in .env, or doesn't exist: ask the user where owid-issues is cloned (or offer to"
        )
        print("clone it), and add the path to .env. Don't guess a path.")
        return 1
    pull = subprocess.run(["git", "-C", str(checkout), "pull", "--ff-only"], capture_output=True, text=True)
    if pull.returncode:
        print(f"`git pull` in {checkout} failed: {pull.stderr.strip()[:300]}")
    period = update_period(namespace, new, short_name)
    workflows = find_workflows(checkout, namespace, short_name)
    if not workflows:
        print(f"No workflow covers {short_name}. With update_period_days {period}, propose one (ask first).")
        return 0
    for w in workflows:
        print(f"{w.path.name} ({w.matched_by})")
        problems = list(w.problems) + body_problems(w.body, [short_name])
        if w.matched_by != "content" and w.path.stem not in (f"update-{namespace}-{short_name}",):
            problems.append(f"the name isn't update-{namespace}-{short_name}.yml (flag only; don't rename)")
        for cron in w.cron:
            days = cron_period_days(cron)
            note = f"cron `{cron}`: about every {days} days" if days else f"cron `{cron}`"
            if days and period and not (0.5 * period <= days <= 1.5 * period):
                note += f", which doesn't fit update_period_days {period}"
            print(f"  - {note}")
        print(f"  - assignees: {w.assignees or 'none'}")
        for problem in problems:
            print(f"  - {problem}")
    print("\nLeft to judgment (reference/scheduled-issue.md): timing against the release window; fixes; the commit.")
    return 0


def update_period(namespace: str, version: str, short_name: str) -> int | None:
    path = ROOT / f"etl/steps/data/garden/{namespace}/{version}/{short_name}.meta.yml"
    if not path.exists():
        return None
    return ((yaml.safe_load(path.read_text()) or {}).get("dataset") or {}).get("update_period_days")


def cron_period_days(cron: str) -> int | None:
    """Roughly how many days apart a cron fires: enough to compare with update_period_days."""
    fields = cron.split()
    if len(fields) != 5:
        return None
    _, _, dom, month, dow = fields
    if dow != "*" and dom == "*":
        return 7
    if dom == "*" and month == "*":
        return 1
    if month == "*":
        return 30
    if month.startswith("*/"):
        return 30 * int(month[2:])
    if "," in month:
        return 365 // len(month.split(","))
    return 365


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
