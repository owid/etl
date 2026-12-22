"""Stage `pr` (step 2 and the commits after it, items [2], [commit]): the PR, commits, and the PR body's mechanical
parts. It replaces the `etl-pr` subagent.

    update_step.py pr <short_name> open [--base <branch>] [--apply]  # draft PR and work branch for the update
    update_step.py pr <short_name> commit [<paths>...]               # what is ready, for the user's yes
    update_step.py pr <short_name> commit -m "<message>" <paths>... --apply   # after it: commit and push together
    update_step.py pr <short_name> body [--apply]                  # mechanical sections into pr_body.md

`open` on master composes `etl pr "Update <dataset>" data --work-branch <branch>`, with the dataset's name as the admin
shows it (the garden `dataset.title`, else the origin title; each dataset's in a group) and the branch cut to 28
characters, the staging container's limit, and with `--apply` runs it. On any other branch (a
worktree made for the update) it adopts that branch instead: `etl pr` can't, and cutting a new branch from it would
make it the PR's base. Either way it then commits the update's files with `📊🤖 Update <namespace>/<short_name> to
<new_version>`, adds the empty "Finish init" commit whose hash marks where the update's own changes start, pushes, opens
the draft PR when the branch has none (against master, or `--base <branch>`; `etl pr --worktree` already opened one),
and records the PR number, branch and that hash in `run.json` (in a grouped update, every dataset's).

Every push names its destination (`<branch>:refs/heads/<branch>`): with `push.default=upstream`, a bare `git push origin
<branch>` updates the branch it tracks, which for a branch cut from another one is that other branch. After it, the
remote ref itself (`git ls-remote`) must equal HEAD; `origin/<branch>` doesn't move when the push lands elsewhere.

`commit` without `--apply` commits nothing: it lists the uncommitted files, so the user can say yes to them while they
still show in the editor. With it, it checks the current branch against the run's before committing (the checkout is shared with the IDE, and a
branch switch there moves the shell too), stages only the given paths, commits, pushes, and confirms the remote moved.
It also says how the staging server's build of the previous push went, so a failed build is seen at the next commit
and not at step 7: a failed build means the server doesn't hold the branch's data. The build of `open`'s own push
fails when the chain has a snapshot, since its new `.dvc` has no data until step 3.

`body` writes `workbench/<short_name>/pr_body.md` from the workbench: the tracking-issue line, the link to the changes
after the initial update, the structure line, new indicators, the harmonization audit's new findings (with a count of
the ones carried over), sanity-check findings, downstream consumers, and the checklist items closed in part, each only
when there is something to say. Claude writes the summary at the top and edits the rest; `--apply` sets the PR
description from the file (attribution line first, per CLAUDE.md).

Left to judgment: every word of the summary, which per-step sections the diff needs, and the open items.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys

import dag_checks
import progress
import yaml
from pipeline_overview import sibling_imports
from rapidfuzz import fuzz
from run_state import ROOT, gh, need, read_run, staging_build, update_run, workbench

BRANCH_LIMIT = 28
ATTRIBUTION = "> _Written by Claude <model> — @<handle> at the wheel._"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py pr", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("action", choices=["open", "commit", "body"])
    parser.add_argument("paths", nargs="*", help="commit: the files to stage")
    parser.add_argument("-m", "--message", help="commit: the commit message")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--base", default="master", help="open, on an adopted branch: the PR's base (default master)")
    parser.add_argument(
        "--trailer", action="append", default=[], help="open: a line to end its commits' messages with (repeatable)"
    )
    # Intermixed, so `-m <message>` can come before the paths on every supported Python (3.11 included).
    args = parser.parse_intermixed_args(argv)
    run = read_run(args.short_name)
    return {"open": open_pr, "commit": commit, "body": body}[args.action](run, args)


def git(*args: str, check: bool = True) -> str:
    result = subprocess.run(["git", *args], capture_output=True, text=True, cwd=ROOT)
    if check and result.returncode:
        sys.exit(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def push(branch: str, set_upstream: bool = False) -> bool:
    """Push `branch` to the same-named remote branch, and say whether the remote ref now equals HEAD."""
    git("push", *(["-u"] if set_upstream else []), "origin", push_refspec(branch))
    local, remote = git("rev-parse", "HEAD"), remote_head(branch)
    if local != remote:
        print(f"The remote {branch} is at {(remote or 'nothing')[:10]}, not {local[:10]}: the push didn't land there.")
    return local == remote


def push_refspec(branch: str) -> str:
    return f"{branch}:refs/heads/{branch}"


def remote_head(branch: str) -> str:
    """The commit the remote branch points at, read from the remote (not the local `origin/<branch>`)."""
    out = git("ls-remote", "origin", f"refs/heads/{branch}", check=False)
    return out.split()[0] if out else ""


def dataset_names(run: dict) -> list[str]:
    """The short names this run updates: the group's, or the one dataset's."""
    return run.get("group") or [run["short_name"]]


def dataset_title(run: dict, short_name: str) -> str:
    """The dataset's name as the admin shows it, for the PR title: the garden `dataset.title`, else the origin title of
    its snapshot (the one named like the dataset first), else the short name. The new version's files first, as `etl
    update` has just copied them; a catalog path or a version says nothing to a reader of the PR list."""
    namespace = run["namespace"]
    versions = [run[key] for key in ("new_version", "old_version") if run.get(key)]
    for version in versions:
        base = ROOT / f"etl/steps/data/garden/{namespace}/{version}"
        for meta in (base / f"{short_name}.meta.yml", base / short_name / f"{short_name}.meta.yml"):
            if meta.exists():
                dataset = (yaml.safe_load(meta.read_text()) or {}).get("dataset") or {}
                if str(dataset.get("title") or "").strip():
                    return " ".join(str(dataset["title"]).split())
    # The snapshot URIs are the old version's; `etl update` copies each `.dvc` into the new version's folder.
    files = [uri.partition("://")[2].split("/") for uri in run.get("snapshots", [])]
    files.sort(key=lambda parts: parts[-1].split(".")[0] != short_name)
    for ns, old_version, file in (parts for parts in files if len(parts) == 3):
        for version in dict.fromkeys([*versions[:1], old_version]):
            dvc = ROOT / f"snapshots/{ns}/{version}/{file}.dvc"
            if dvc.exists():
                origin = ((yaml.safe_load(dvc.read_text()) or {}).get("meta") or {}).get("origin") or {}
                if str(origin.get("title") or "").strip():
                    return " ".join(str(origin["title"]).split())
    return short_name


def open_pr_of(branch: str) -> dict | None:
    """The branch's open PR (`etl pr --worktree` opens one with the branch), or None. Stops when `gh` fails, before
    anything is committed."""
    result = gh("pr", "list", "--head", branch, "--state", "open", "--json", "number,baseRefName")
    if result.returncode:
        sys.exit(f"gh pr list failed: {result.stderr.strip()[:300]}")
    found = json.loads(result.stdout or "[]")
    return found[0] if found else None


def work_branch(short_name: str) -> str:
    return f"update-{short_name}".replace("_", "-")[:BRANCH_LIMIT].rstrip("-")


def chosen_branch(run: dict) -> str:
    """The branch `start --branch` named on purpose (to share a staging server with an owid-grapher PR), else
    `update-<short_name>`."""
    return run["branch"] if run.get("branch_requested") else work_branch(run["short_name"])


def open_pr(run: dict, args) -> int:
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    names = dataset_names(run)
    current = git("branch", "--show-current")
    adopt = bool(current) and current != "master"
    branch = current if adopt else chosen_branch(run)
    title = f"Update {', '.join(dataset_title(run, name) for name in names)}"
    if len(branch) > BRANCH_LIMIT:
        print(f"Note: {branch} is over {BRANCH_LIMIT} characters, so its staging server's name is cut short.")
    command = [str(ROOT / ".venv/bin/etl"), "pr", title, "data", "--work-branch", branch]
    existing = open_pr_of(branch) if adopt else None
    if existing:
        print(
            f"On {branch}, not master: adopting it and its open PR #{existing['number']} ({existing['baseRefName']})."
        )
    elif adopt:
        print(f"On {branch}, not master: adopting it; the draft PR goes against {args.base}.")
    else:
        print("Would run:" if not args.apply else "Running:", " ".join(command[1:]))
    if not args.apply:
        print(
            "Then: commit the update's files, an empty 'Finish init' commit, push, and record PR, branch in run.json."
        )
        return 0
    if not adopt:
        result = subprocess.run(command, capture_output=True, text=True, cwd=ROOT)
        print(result.stdout[-2000:] + result.stderr[-2000:])
        if result.returncode:
            return 1
        if git("branch", "--show-current") != branch:
            sys.exit(f"After `etl pr` the checkout isn't on {branch}: check which checkout it switched first.")
    changed = git("ls-files", "-m", "-o", "--exclude-standard").splitlines()
    paths = update_files(run, changed, git("diff", "-U0", "--", "dag/"))
    staged = set(git("diff", "--cached", "--name-only").splitlines())
    if staged - set(paths):
        sys.exit(f"Other changes are already staged ({', '.join(sorted(staged - set(paths)))}): unstage them first.")
    print("Committing these files (DAG files whole):\n" + "\n".join(f"  {p}" for p in paths))
    keep = [*names, new, old] + [s.rsplit("/", 1)[-1].split(".")[0] for s in run.get("snapshots", [])]
    for line in dag_checks.unrelated_dag_changes(git("diff", "-U0", "--", "dag/"), keep)[:5]:
        print(f"  warning: a DAG line that isn't this dataset's is in the commit: {line[:120]}")
    git("add", "--", *paths)
    trailers = [arg for line in args.trailer for arg in ("--trailer", line)]
    git("commit", "-m", f"📊🤖 Update {namespace}/{', '.join(names)} to {new}", *trailers, "--", *paths)
    git("commit", "--allow-empty", "-m", "Finish init", *trailers)
    init_sha = git("rev-parse", "HEAD")
    if not push(branch, set_upstream=True):
        return 1
    if adopt and not existing:
        create = ["pr", "create", "--draft", "--base", args.base, "--head", branch, "--title", f"📊🤖 {title}"]
        result = gh(*create, "--body", "", "--assignee", "@me")
        print((result.stdout + result.stderr)[-1000:])
        if result.returncode:
            return 1
    pr = json.loads(gh("pr", "view", "--json", "number").stdout or "{}")
    # The PR is the whole group's, so every member's later stages need its branch and number.
    for name in names:
        update_run(name, branch=branch, pr=pr.get("number"), init_commit=init_sha)
    print(f"PR #{pr.get('number')} on {branch}; the update's own changes start after {init_sha[:10]}.")
    print(
        "Its description is empty: write a one-line summary with `pr body`, then `pr body --apply`, so the PR carries "
        "the attribution line from the start."
    )
    if any(p.endswith(".dvc") for p in paths):
        print("The staging build of this push will fail: the new `.dvc` files have no data until step 3. Expected.")
    return 0


def update_files(run: dict, changed: list[str], dag_diff: str = "", read=None) -> list[str]:
    """The changed files that belong to this update: the active DAG files; the snapshots and steps at the new version
    of this dataset, its companions, and every step the DAG diff adds (`--include-usages` creates downstream steps,
    `viz://` and `export://` ones included); and the `shared.*` files `etl update` copies along with those steps, plus
    the sibling helpers they import. Anything else in the checkout (another session's work, another dataset updated
    the same day) stays out."""
    read = read or (lambda path: (ROOT / path).read_text(errors="replace"))
    new = run["new_version"]
    steps = {("data", c, run["namespace"], run["short_name"]) for c in ("meadow", "garden", "grapher")}
    steps |= {("data", c, run["namespace"], c_name) for c in ("meadow", "garden", "grapher") for c_name in
              (uri.rsplit("/", 1)[-1] for uri in run.get("companions", []))}  # fmt: skip
    snapshots = {(uri.partition("://")[2].split("/")[0], uri.rsplit("/", 1)[-1]) for uri in run.get("snapshots", [])}
    snapshots.add((run["namespace"], run["short_name"]))  # the snapshot script, named after the dataset
    for uri in re.findall(r"^\+[\s-]*((?:snapshot|data|viz|export)(?:-private)?://[^\s:]+)", dag_diff, re.M):
        scheme, _, path = uri.partition("://")
        kind, parts = scheme.removesuffix("-private"), path.split("/")
        if kind == "snapshot" and len(parts) == 3 and parts[1] == new:
            snapshots.add((parts[0], parts[2]))
        elif len(parts) == 4 and parts[2] == new:
            steps.add((kind, parts[0], parts[1], parts[3]))

    # A snapshot's script can have another name (`deflator.xlsx` -> `deflator.py`, or one script for a whole folder).
    scripts = {(ns, script) for ns, name in snapshots if (script := snapshot_script(ns, name, new))}

    found = {p for p in changed if p.startswith("dag/") and p.endswith(".yml") and not p.startswith("dag/archive/")}
    for path in changed:
        parts = path.split("/")
        if parts[0] == "snapshots" and len(parts) == 4 and parts[2] == new:
            if (parts[1], parts[3]) in scripts or any(
                parts[1] == ns and (parts[3] == f or parts[3].startswith(f + ".")) for ns, f in snapshots
            ):
                found.add(path)
        elif path.startswith("etl/steps/") and len(parts) >= 7 and parts[5] == new:
            folder, rest = tuple(parts[2:5]), "/".join(parts[6:])  # (data, garden, <namespace>), (viz, static, ...)
            if any(folder == tuple(step) and rest.startswith((n + ".", n + "/")) for *step, n in steps):
                found.add(path)
    folders = {p.rsplit("/", 1)[0] for p in found if p.startswith("etl/steps/")}
    found |= {p for p in changed if any(p.startswith(f"{folder}/shared.") for folder in folders)}
    # Sibling helpers the steps import: `from .shared import ...`, `from . import shared`, `import shared` and
    # `from shared import ...` (a step folder is on the path when it runs, so the absolute forms work too).
    for path in sorted(p for p in found if p.endswith(".py") and p.startswith("etl/steps/")):
        folder = path.rsplit("/", 1)[0]
        for name in sibling_imports(read(path)):
            found |= {p for p in changed if p == f"{folder}/{name}.py" or p.startswith(f"{folder}/{name}/")}
    return sorted(found)


def snapshot_script(namespace: str, name: str, new: str) -> str | None:
    """The file name of the script `etl update` copies along with a snapshot, by its own rule (`_update_snapshot_step`
    in apps/step_update/cli.py): the old folder's only script, or the one whose name is closest to the snapshot's."""
    old = [p.parent for p in (ROOT / "snapshots" / namespace).glob(f"*/{name}.dvc") if p.parent.name < new]
    scripts = sorted(max(old, key=lambda folder: folder.name).glob("*.py")) if old else []
    return max(scripts, key=lambda p: fuzz.ratio(name.split(".")[0], p.stem)).name if scripts else None


def commit(run: dict, args) -> int:
    branch = need(run, "branch")[0]
    if args.apply and not (args.message and args.paths):
        sys.exit("commit --apply needs -m <message> and the paths to stage.")
    current = git("branch", "--show-current")
    if current != branch:
        sys.exit(
            f"The checkout is on {current}, not the update's {branch}: switch back (or cherry-pick) before committing."
        )
    if not args.apply:
        print(ready_to_commit(branch, args.paths))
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
    previous = remote_head(branch)
    if not push(branch):
        return 1
    print("Pushed.")
    if previous:
        print(build_report(previous, *staging_build(previous), first_push=previous == run.get("init_commit")))
    return 0


def ready_to_commit(branch: str, paths: list[str]) -> str:
    """What a commit would hold, for the user's yes: the uncommitted files (of `paths`, or all) with their line counts,
    and any commit that was made and not pushed, which the user can't see."""
    untracked = git("ls-files", "--others", "--exclude-standard", "--", *paths).splitlines()
    changed = [line.split("\t") for line in git("diff", "HEAD", "--numstat", "--", *paths).splitlines()]
    lines = [f"Ready to commit on {branch}, nothing committed yet ({len(changed) + len(untracked)} file(s)):"]
    lines += [f"  - {name} (+{added} -{removed})" for added, removed, name in changed]
    lines += [f"  - {name} (new)" for name in untracked]
    if not changed and not untracked:
        lines = [f"Nothing to commit on {branch}."]
    remote = remote_head(branch)
    unpushed = git("log", "--oneline", f"{remote}..HEAD", check=False).splitlines() if remote else []
    if unpushed:
        lines.append(f"Committed but not pushed ({len(unpushed)}), so not on the PR: push or undo them.")
        lines += [f"  - {line}" for line in unpushed]
    return "\n".join([*lines, "Ask for the user's yes, then run this again with -m, the paths and --apply."])


def build_report(sha: str, state: str, url: str, first_push: bool = False) -> str:
    """One line on the staging server's build of the push before this one."""
    line = f"Staging build of the previous push ({sha[:10]}): {state}"
    if state in ("failure", "error"):
        if first_push:
            return f"{line}, as expected: the update's first push has `.dvc` files with no data yet."
        return (
            f"{line} ({url}). Read it now: until a build is green, the staging server doesn't hold this branch's data. "
            "On `Unknown column`, the branch is behind master: merge master and push."
        )
    return f"{line}."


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
        result = gh("pr", "edit", str(pr), "--body-file", str(path))
        if result.returncode:
            sys.exit(f"`gh pr edit {pr}` failed: {result.stderr.strip()[:500]}")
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
            # Without the list of what the old version already had: the verdict line counts those.
            inner = path.read_text().split("\n", 1)[1].split("\n## Carried over from")[0].strip()
            sections.append(f"<details><summary>{title}</summary>\n\n{inner}\n\n</details>")
    downstream = folder / "downstream.md"
    if downstream.exists() and "\n- " in downstream.read_text():
        sections.append(downstream.read_text().strip())
    partial = [f"- `[{key}]` done in part: {left}" for key, left in progress.partials(run["short_name"])]
    sections.append(
        "## Open items\n\n<!-- What's still open, who owns it, what nobody checked. -->"
        + ("\n" + "\n".join(partial) if partial else "")
    )
    return sections


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
