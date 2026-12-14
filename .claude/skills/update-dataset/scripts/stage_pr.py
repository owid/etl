"""Stage `pr` (step 2 and the commits after it, items [2], [commit]): the PR, commits, and the PR body's mechanical
parts. It replaces the `etl-pr` subagent.

    update_step.py pr <short_name> open [--apply]                  # draft PR and work branch for the update
    update_step.py pr <short_name> commit -m "<message>" <paths>... [--apply]
    update_step.py pr <short_name> body [--apply]                  # mechanical sections into pr_body.md

`open` composes `etl pr "Update <namespace>/<old_version>/<short_name>" data --work-branch <branch>` (the branch cut
to 28 characters, the staging container's limit; `--base-branch` when not on master), and with `--apply` runs it,
commits the update's files with `📊🤖 Update <namespace>/<short_name> to <new_version>`, adds the empty "Finish init"
commit whose hash marks where the update's own changes start, pushes, and records the PR number, branch and that hash
in `run.json`.

`commit` checks the current branch against the run's before committing (the checkout is shared with the IDE, and a
branch switch there moves the shell too), stages only the given paths, commits, pushes, and confirms the remote moved.

`body` writes `workbench/<short_name>/pr_body.md` from the workbench: the tracking-issue line, the link to the changes
after the initial update, the structure line, new indicators, the harmonization audit, sanity-check findings,
carried-over notes, and downstream consumers, each only when there is something to say. Claude writes the summary at
the top and edits the rest; `--apply` sets the PR description from the file (attribution line first, per CLAUDE.md).

Left to judgment: every word of the summary, which per-step sections the diff needs, and the open items.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys

import dag_checks
import yaml
from run_state import ROOT, need, read_run, update_run, workbench

BRANCH_LIMIT = 28
ATTRIBUTION = "> _Written by Claude <model> — @<handle> at the wheel._"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py pr", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("action", choices=["open", "commit", "body"])
    parser.add_argument("paths", nargs="*", help="commit: the files to stage")
    parser.add_argument("-m", "--message", help="commit: the commit message")
    parser.add_argument("--apply", action="store_true")
    # Intermixed, so `-m <message>` can come before the paths on every supported Python (3.11 included).
    args = parser.parse_intermixed_args(argv)
    run = read_run(args.short_name)
    return {"open": open_pr, "commit": commit, "body": body}[args.action](run, args)


def git(*args: str, check: bool = True) -> str:
    result = subprocess.run(["git", *args], capture_output=True, text=True, cwd=ROOT)
    if check and result.returncode:
        sys.exit(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def work_branch(short_name: str) -> str:
    return f"update-{short_name}".replace("_", "-")[:BRANCH_LIMIT].rstrip("-")


def chosen_branch(run: dict) -> str:
    """The branch `start --branch` named on purpose (to share a staging server with an owid-grapher PR), else
    `update-<short_name>`."""
    return run["branch"] if run.get("branch_requested") else work_branch(run["short_name"])


def open_pr(run: dict, args) -> int:
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    current = git("branch", "--show-current")
    branch = chosen_branch(run)
    if len(branch) > BRANCH_LIMIT:
        print(f"Note: {branch} is over {BRANCH_LIMIT} characters, so its staging server's name is cut short.")
    command = [
        str(ROOT / ".venv/bin/etl"),
        "pr",
        f"Update {namespace}/{old}/{short_name}",
        "data",
        "--work-branch",
        branch,
    ]
    if current and current != "master":
        command += ["--base-branch", current]
    print("Would run:" if not args.apply else "Running:", " ".join(command[1:]))
    if not args.apply:
        print(
            "Then: commit the update's files, an empty 'Finish init' commit, push, and record PR, branch in run.json."
        )
        return 0
    result = subprocess.run(command, capture_output=True, text=True, cwd=ROOT)
    print(result.stdout[-2000:] + result.stderr[-2000:])
    if result.returncode:
        return 1
    if git("branch", "--show-current") != branch:
        sys.exit(f"After `etl pr` the checkout isn't on {branch}: check which checkout it switched before committing.")
    changed = git("ls-files", "-m", "-o", "--exclude-standard").splitlines()
    paths = update_files(run, changed, git("diff", "-U0", "--", "dag/"))
    staged = set(git("diff", "--cached", "--name-only").splitlines())
    if staged - set(paths):
        sys.exit(f"Other changes are already staged ({', '.join(sorted(staged - set(paths)))}): unstage them first.")
    print("Committing these files (DAG files whole):\n" + "\n".join(f"  {p}" for p in paths))
    keep = [short_name, new, old] + [s.rsplit("/", 1)[-1].split(".")[0] for s in run.get("snapshots", [])]
    for line in dag_checks.unrelated_dag_changes(git("diff", "-U0", "--", "dag/"), keep)[:5]:
        print(f"  warning: a DAG line that isn't this dataset's is in the commit: {line[:120]}")
    git("add", "--", *paths)
    git("commit", "-m", f"📊🤖 Update {namespace}/{short_name} to {new}", "--", *paths)
    git("commit", "--allow-empty", "-m", "Finish init")
    init_sha = git("rev-parse", "HEAD")
    git("push", "-u", "origin", branch)
    pr = json.loads(
        subprocess.run(["gh", "pr", "view", "--json", "number"], capture_output=True, text=True, cwd=ROOT).stdout
        or "{}"
    )
    update_run(short_name, branch=branch, pr=pr.get("number"), init_commit=init_sha)
    print(f"PR #{pr.get('number')} on {branch}; the update's own changes start after {init_sha[:10]}.")
    return 0


def update_files(run: dict, changed: list[str], dag_diff: str = "", read=None) -> list[str]:
    """The changed files that belong to this update: the active DAG files; the snapshots and steps at the new version
    of this dataset, its companions, and every step the DAG diff adds (`--include-usages` creates downstream steps);
    and the sibling helpers those steps import (`etl update` copies a `shared.py` along). Anything else in the
    checkout (another session's work, another dataset updated the same day) stays out."""
    read = read or (lambda path: (ROOT / path).read_text(errors="replace"))
    new = run["new_version"]
    steps = {(c, run["namespace"], run["short_name"]) for c in ("meadow", "garden", "grapher")}
    steps |= {(c, run["namespace"], c_name) for c in ("meadow", "garden", "grapher") for c_name in
              (uri.rsplit("/", 1)[-1] for uri in run.get("companions", []))}  # fmt: skip
    snapshots = {(uri.partition("://")[2].split("/")[0], uri.rsplit("/", 1)[-1]) for uri in run.get("snapshots", [])}
    snapshots.add((run["namespace"], run["short_name"]))  # the snapshot script, named after the dataset
    for uri in re.findall(r"^\+[\s-]*((?:data|data-private|snapshot|snapshot-private)://[^\s:]+)", dag_diff, re.M):
        scheme, _, path = uri.partition("://")
        parts = path.split("/")
        if scheme.startswith("snapshot") and len(parts) == 3 and parts[1] == new:
            snapshots.add((parts[0], parts[2]))
        elif len(parts) == 4 and parts[2] == new:
            steps.add((parts[0], parts[1], parts[3]))

    found = {p for p in changed if p.startswith("dag/") and p.endswith(".yml") and not p.startswith("dag/archive/")}
    for path in changed:
        parts = path.split("/")
        if parts[0] == "snapshots" and len(parts) == 4 and parts[2] == new:
            if any(parts[1] == ns and (parts[3] == f or parts[3].startswith(f + ".")) for ns, f in snapshots):
                found.add(path)
        elif path.startswith("etl/steps/data/") and len(parts) >= 7 and parts[5] == new:
            channel, namespace, rest = parts[3], parts[4], "/".join(parts[6:])
            if any(
                (channel, namespace) == (c, ns) and (rest.startswith((n + ".", n + "/")) or rest == n)
                for c, ns, n in steps
            ):
                found.add(path)
    # Sibling helpers the steps import (`from .shared import ...`, `from . import shared`).
    for path in sorted(p for p in found if p.endswith(".py") and p.startswith("etl/steps/")):
        folder = path.rsplit("/", 1)[0]
        for module in re.findall(r"^\s*from \.(\w+) import|^\s*from \. import (\w+)", read(path), re.M):
            name = module[0] or module[1]
            found |= {p for p in changed if p == f"{folder}/{name}.py" or p.startswith(f"{folder}/{name}/")}
    return sorted(found)


def commit(run: dict, args) -> int:
    branch = need(run, "branch")[0]
    if not args.message or not args.paths:
        sys.exit("commit needs -m <message> and the paths to stage.")
    current = git("branch", "--show-current")
    if current != branch:
        sys.exit(
            f"The checkout is on {current}, not the update's {branch}: switch back (or cherry-pick) before committing."
        )
    print(f"On {branch}; would commit {len(args.paths)} path(s): {args.message}")
    if not args.apply:
        return 0
    staged = set(git("diff", "--cached", "--name-only").splitlines())
    outside = sorted(p for p in staged if not any(p == q or p.startswith(q.rstrip("/") + "/") for q in args.paths))
    if outside:
        sys.exit(f"Other changes are already staged ({', '.join(outside)}): unstage them, or name them, first.")
    git("add", "--", *args.paths)
    # `-- <paths>` commits only those paths, so nothing else in the shared index can ride along.
    result = subprocess.run(
        ["git", "commit", "-m", args.message, "--", *args.paths], capture_output=True, text=True, cwd=ROOT
    )
    print((result.stdout + result.stderr)[-3000:])
    if result.returncode:
        return 1
    leftover = git("status", "--porcelain", "--", *args.paths)
    if leftover:
        print(f"The pre-commit hook left changes unstaged in the committed paths:\n{leftover}\nStage and amend them.")
    git("push", "origin", branch)
    local, remote = git("rev-parse", "HEAD"), git("rev-parse", f"origin/{branch}")
    print("Pushed." if local == remote else f"The remote is at {remote[:10]}, not {local[:10]}: the push didn't land.")
    return 0


def body(run: dict, args) -> int:
    folder = workbench(run["short_name"])
    sections = body_sections(run, folder)
    text = "\n\n".join([ATTRIBUTION, "## Summary", "<!-- Claude writes the summary here. -->", *sections])
    path = folder / "pr_body.md"
    if path.exists() and not args.apply:
        (folder / "pr_body.generated.md").write_text(text + "\n")
        print(f"{path} exists, so the generated sections went to pr_body.generated.md: merge what changed by hand.")
    elif not path.exists():
        path.write_text(text + "\n")
        print(f"Wrote {path}: write the summary, replace the attribution placeholders, and edit the rest.")
    if args.apply:
        pr = need(run, "pr")[0]
        content = path.read_text()
        if "<model>" in content or "<!-- Claude writes" in content:
            sys.exit(f"{path} still has placeholders (attribution, summary): fill them in first.")
        subprocess.run(["gh", "pr", "edit", str(pr), "--body-file", str(path)], check=True, cwd=ROOT)
        print(f"Set the description of PR #{pr}.")
    return 0


def body_sections(run: dict, folder) -> list[str]:
    sections = []
    context = (
        yaml.safe_load((folder / "update-context.yml").read_text()) if (folder / "update-context.yml").exists() else {}
    )
    issue = ((context or {}).get("source") or {}).get("tracking_issue") or run.get("tracking_issue")
    if issue and (m := re.match(r"([\w.-]+/[\w.-]+)#(\d+)$", str(issue))):
        sections.append(f"Tracks: [{issue}](https://github.com/{m.group(1)}/issues/{m.group(2)})")
    else:
        sections.append("Tracks: <!-- owid/owid-issues#NNNN, or say there is none -->")
    if run.get("pr") and run.get("init_commit"):
        sections.append(
            f"Changes after the initial update: https://github.com/owid/etl/pull/{run['pr']}/files/{run['init_commit']}..HEAD"
        )
    structure = ((context or {}).get("update_summary") or {}).get("pipeline_structure")
    sections.append(f"Pipeline structure: {structure or '<!-- unchanged, or changed — what and why -->'}")

    garden = folder / "changes_garden.json"
    new = (json.loads(garden.read_text()).get("new_columns") or {}) if garden.exists() else {}
    if new.get("new_in_meadow_and_garden"):
        sections.append("## New indicators\n\n" + "\n".join(f"- `{c}`" for c in new["new_in_meadow_and_garden"]))
    if new.get("new_in_meadow_dropped_in_garden"):
        sections.append(
            "The source now ships these columns, which garden drops: "
            + ", ".join(f"`{c}`" for c in new["new_in_meadow_dropped_in_garden"])
        )
    for name, title in (
        ("harmonization_audit.md", "Harmonization audit"),
        ("sanity_checks.md", "Sanity-check findings"),
    ):
        path = folder / name
        if path.exists() and "\n- " in path.read_text():
            inner = path.read_text().split("\n", 1)[1].strip()
            sections.append(f"<details><summary>{title}</summary>\n\n{inner}\n\n</details>")
    downstream = folder / "downstream.md"
    if downstream.exists() and "\n- " in downstream.read_text():
        sections.append(downstream.read_text().strip())
    sections.append("## Open items\n\n<!-- What's still open, who owns it, what nobody checked. -->")
    return sections


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
