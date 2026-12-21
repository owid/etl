"""Stage `start` (steps 0 and 0b, checklist items [0-inputs], [0-workbench], [0b]): settle what the update is.

    update_step.py start <namespace>/<old_version>/<short_name> [--branch <branch>]
    update_step.py start <short_name>            # a bare short name, as owid-issues bodies give it
    update_step.py start <short_name> <short_name> ...   # a grouped update: one branch, PR and `etl update`

It resolves a bare short name through the active DAG (never `dag/archive`), sets the new version to today's UTC date,
lists the chain's snapshots and the companion datasets that must bump with it (same-version siblings, and garden
dependencies sharing the old version's date), composes the `etl update` command, starts the workbench and its
checklist (a workbench with a progress.md is a resumed update and is kept as it is), writes the pipeline overview and
shows the scheduled-issue workflow and open tracking issues. It also saves what the previous update's PR left open,
deferred or decided to `previous_update.md`, for the 0b brief and the fact-check lanes: a later update otherwise
reports as new what the last one had settled. `first_message.md` holds the material for the first message: how the
published dataset is organized, and the producer's documents, with the ones that couldn't be opened listed apart. It
writes `run.json`.

A grouped update (several datasets, as a group workflow's issue names them) keeps one workbench per dataset, so every
per-dataset stage runs as for one dataset, and links them: each `run.json` lists the `group`, and all carry the same
combined `etl update` command, which the `bump` stage runs once for the whole group. Naming another set of datasets than
a saved run's group relinks the saved runs, as long as no `etl update` ran for them.

Left to judgment: briefing the user from `pipeline_overview.md` and the step code (0b), the provisional structure
verdict, which companions really bump together, and approving the `etl update` dry run at the `bump` stage when it bumps more than the chain.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import first_message
import progress
from owid_issues import body_problems, find_workflows, issues_dir
from pipeline_overview import CHAIN_SCHEMES, SNAPSHOT_SCHEMES, find_upstream_members, step_key
from run_state import ROOT, RUN, gh, workbench, write_run

# A dataset with more direct consumers than this outside its own chain is foundational (income groups, regions,
# population): plain `--include-usages` would try to bump every consumer, so the command gets `--direct-only`.
FOUNDATIONAL_CONSUMERS = 10
# Files a fresh start keeps: the log of lessons can be started before the update is.
KEPT = {"lessons.md"}
# What every run of a group must agree on, or what the combined command was composed from: a saved run that joins or
# changes group takes the new values, and keeps the rest.
GROUP_FIELDS = (
    "group",
    "etl_update_command",
    "new_version",
    "branch",
    "branch_requested",
    "snapshots",
    "companions",
    "consumers_outside_chain",
)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py start", description=__doc__)
    parser.add_argument(
        "dataset", nargs="+", help="<namespace>/<old_version>/<short_name>, or a bare <short_name>; several for a group"
    )
    parser.add_argument("--branch", help="the working branch (default: the current branch)")
    parser.add_argument("--fresh", action="store_true", help="delete the dataset's workbench and start over")
    args = parser.parse_args(argv)

    from etl.dag_helpers import load_dag
    from etl.steps import reverse_graph

    dag = load_dag()
    reverse = reverse_graph(dag)
    new_version = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    plans = [plan(dataset, dag, reverse, new_version, args.fresh) for dataset in args.dataset]
    group = [p["short_name"] for p in plans]
    if len(set(group)) < len(group):
        sys.exit(f"The same dataset is named twice: {', '.join(group)}.")
    seeds = list(dict.fromkeys(s for p in plans for s in update_seeds(p["snapshots"], p["chain"])))
    chain = [s for p in plans for s in p["chain"]]
    siblings = [s for p in plans for s in p["siblings"]]
    consumers = sorted({c for p in plans for c in p["consumers"]} - set(chain + siblings))
    command = update_command(seeds, chain, siblings, consumers, new_version)
    relinked = needs_relinking(plans)
    if relinked and not args.branch:
        args.branch = requested_branch(plans)
    branch = args.branch or git("rev-parse", "--abbrev-ref", "HEAD")
    for p in plans:
        start_one(p, args, branch, command, group if len(group) > 1 else None, relinked)
    if len(group) > 1:
        print(
            f"\nGrouped update of {', '.join(group)}: one workbench each, one combined etl update (`bump` runs it once)."
        )
    print(
        "\nLeft to judgment (reference/etl-update.md, 0b): the first message to the user, from first_message.md, "
        "pipeline_overview.md and the step code, before anything else;"
    )
    print("link the producer's documentation; give the provisional structure verdict.")
    return 0


def plan(dataset: str, dag: dict, reverse: dict, new_version: str, fresh: bool) -> dict:
    """What one dataset's update is: its versions, chain, snapshots, companions and consumers."""
    namespace, old_version, short_name = resolve(dataset, dag)
    folder = workbench(short_name)
    if fresh:
        clear_workbench(folder)
    saved = saved_run(folder)
    if saved is not None:
        problem = resume_mismatch(saved, namespace, old_version, short_name)
        if problem:
            sys.exit(f"{folder} holds another run ({problem}): finish or move it, or pass --fresh to start over.")
    elif new_version == old_version:
        sys.exit(f"{namespace}/{old_version}/{short_name} is already today's version: is the update already done?")
    chain, siblings = chain_of(dag, namespace, old_version, short_name)
    return {
        "namespace": namespace,
        "old_version": old_version,
        "short_name": short_name,
        "new_version": new_version,
        "folder": folder,
        "saved": saved,
        "chain": chain,
        "siblings": siblings,
        "snapshots": [s for s in chain + siblings if s.partition("://")[0] in SNAPSHOT_SCHEMES],
        "companions": companion_steps(dag, chain, namespace, old_version, short_name),
        "consumers": consumers_outside(reverse, chain + siblings),
    }


def clear_workbench(folder: Path) -> None:
    """Empty a workbench folder for a fresh start, keeping `KEPT`, and say what was deleted and kept."""
    if not folder.exists():
        return
    deleted, kept = [], []
    for path in sorted(folder.iterdir()):
        if path.name in KEPT:
            kept.append(path.name)
        else:
            shutil.rmtree(path) if path.is_dir() else path.unlink()
            deleted.append(path.name)
    if deleted:
        print(f"Deleted from {folder}: {', '.join(deleted)}." + (f" Kept: {', '.join(kept)}." if kept else ""))


def needs_relinking(plans: list[dict]) -> bool:
    """Whether saved runs must take this group's values: one of several datasets named isn't saved with exactly this
    group. Stops when `etl update` already ran for one of them, since the combined command would run it again. One
    dataset named alone is a plain resume, and keeps the group it has."""
    names = {p["short_name"] for p in plans}
    saved = [p for p in plans if p["saved"] is not None]
    if len(plans) == 1 or not saved:
        return False
    if len(saved) == len(plans) and all(set(p["saved"].get("group") or []) == names for p in saved):
        return False
    # After an `etl update` run by hand there is no `bumped` yet, but the bare name resolves to the new version.
    done = [p["short_name"] for p in saved if p["saved"].get("bumped") or p["old_version"] != p["saved"]["old_version"]]
    if done:
        sys.exit(
            f"`etl update` already ran for {', '.join(done)}, not for this group: start the datasets that are left "
            "without it."
        )
    return True


def requested_branch(plans: list[dict]) -> str | None:
    """The branch a saved run was started with on purpose, for the whole group to share."""
    branches = sorted({p["saved"]["branch"] for p in plans if p["saved"] and p["saved"].get("branch_requested")})
    if len(branches) > 1:
        sys.exit(f"These datasets were started on different branches ({', '.join(branches)}): pass --branch.")
    return branches[0] if branches else None


def start_one(p: dict, args, branch: str, command: str, group: list[str] | None, relinked: bool = False) -> None:
    namespace, old_version, short_name, folder = p["namespace"], p["old_version"], p["short_name"], p["folder"]
    # Workbench and checklist: a progress.md means the update is being resumed, so nothing is deleted.
    resumed = (folder / "progress.md").exists()
    if not resumed:
        clear_workbench(folder)
        folder.mkdir(parents=True, exist_ok=True)
        progress.init(short_name)

    overview = folder / "pipeline_overview.md"
    result = subprocess.run(
        [sys.executable, str(ROOT / ".claude/skills/update-dataset/scripts/pipeline_overview.py"),
         f"{namespace}/{old_version}/{short_name}"],
        capture_output=True, text=True, cwd=ROOT,
    )  # fmt: skip
    overview.write_text(result.stdout + (f"\n\nstderr:\n{result.stderr}" if result.returncode else ""))

    run = {
        "namespace": namespace,
        "short_name": short_name,
        "old_version": old_version,
        "new_version": p["new_version"],
        "branch": branch,
        # A branch named on purpose (to share a staging server with an owid-grapher PR) is kept by `pr open`.
        "branch_requested": bool(args.branch),
        "snapshots": p["snapshots"],
        "companions": p["companions"],
        "consumers_outside_chain": len(p["consumers"]),
        "etl_update_command": command,
    }
    if group:
        run["group"] = group
    if p["saved"] is not None:
        # Keep what later stages settled (PR, dataset ids), and the versions the update started with.
        run = {**run, **{k: v for k, v in p["saved"].items() if not (relinked and k in GROUP_FIELDS)}}
        if args.branch:
            run["branch"], run["branch_requested"] = args.branch, True
    write_run(short_name, run)

    print(
        f"{'Resumed' if resumed else 'Started'}: {namespace}/{run['old_version']}/{short_name} -> {run['new_version']}"
    )
    print(f"Branch: {run['branch']}")
    print(f"Workbench: {folder} (run.json, progress.md, {overview.name})")
    print(save_previous_update(overview.read_text(), folder))
    if not (folder / first_message.NAME).exists():
        print(first_message.write(namespace, old_version, short_name, folder))
    print(f"Snapshots: {', '.join(p['snapshots']) or 'none in the chain'}")
    if p["companions"]:
        print("Companions on the old version's date (check whether they bump together):")
        for step in p["companions"]:
            print(f"  - {step}")
    print(f"Consumers outside the chain: {len(p['consumers'])}")
    print(f"etl update command (the bump stage runs it): {run['etl_update_command']}")
    print_schedule(namespace, short_name, group or [short_name])
    print_tracking_issues(short_name)


# The overview's line on the commit that created the garden step: a squash-merge's subject ends with its PR number.
CREATED_BY = re.compile(r"^- Garden step created \([^)]*\): .*\(#(\d+)\)\s*$", re.M)
# Headings of a PR body that hold what the next update needs.
CARRIED_HEADINGS = re.compile(
    r"summary|not covered|open|remind|follow[- ]?up|next update|to ?do|known|decision|caveat|downstream|pending|deferred",
    re.I,
)
PREVIOUS = "previous_update.md"


def save_previous_update(overview: str, folder) -> str:
    """Write what the previous update's PR left for this one to `previous_update.md`, and say so in a line."""
    m = CREATED_BY.search(overview)
    if not m:
        return "Previous update: no PR number on the commit that created the garden step; find its PR by hand."
    number = m.group(1)
    result = gh("pr", "view", number, "-R", "owid/etl", "--json", "title,url,body")
    if result.returncode:
        return f"Previous update: couldn't read PR #{number} ({result.stderr.strip()[:160]}); read it by hand."
    pr = json.loads(result.stdout)
    (folder / PREVIOUS).write_text(
        f"# The previous update: PR #{number}, {pr['title']}\n\n{pr['url']}\n\n"
        "What it left open, deferred or decided. Check each item against this update, and pass this file to the "
        "fact check (`prepare.py --known`), so what was known isn't reported as new.\n\n"
        + carried_sections(pr.get("body") or "")
        + "\n"
    )
    return f"Previous update: PR #{number} ({PREVIOUS}): its open items, reminders and decisions go in the 0b brief."


def carried_sections(body: str) -> str:
    """The sections of a PR body whose heading says they hold open items, reminders or decisions; the whole body when
    no heading does."""
    sections, current = [], []
    for line in body.replace("\r\n", "\n").splitlines():
        if re.match(r"#{1,6}\s|<details>", line) and current:
            sections.append(current)
            current = []
        current.append(line)
    sections = [s for s in [*sections, current] if s]
    # The heading's words, without the tags of a `<details><summary>` line.
    kept = [s for s in sections if CARRIED_HEADINGS.search(re.sub(r"<[^>]+>", " ", s[0]))]
    return "\n".join("\n".join(s).rstrip() + "\n" for s in (kept or sections)).strip() or "(The PR has no description.)"


def saved_run(folder) -> dict | None:
    """The run file of an update being resumed (one with a progress.md), or None."""
    if (folder / "progress.md").exists() and (folder / RUN).exists():
        return json.loads((folder / RUN).read_text())
    return None


def resume_mismatch(saved: dict, namespace: str, old_version: str, short_name: str) -> str | None:
    """Why a saved run isn't the update requested, or None when it is. After `bump --apply`, a bare short name resolves
    to the new version, so the saved new version matches too."""
    if (saved.get("namespace"), saved.get("short_name")) != (namespace, short_name):
        return f"{saved.get('namespace')}/{saved.get('short_name')}, not {namespace}/{short_name}"
    if old_version not in (saved.get("old_version"), saved.get("new_version")):
        return f"an update from {saved.get('old_version')}, not from {old_version}"
    return None


def resolve(dataset: str, dag: dict[str, set[str]]) -> tuple[str, str, str]:
    """`<namespace>/<version>/<short_name>`, checked against the active DAG; a bare short name resolves to its latest
    active version, and fails when it exists in several namespaces."""
    parts = dataset.strip("/").split("/")
    keys = {step_key(s) for s in dag if s.partition("://")[0] in CHAIN_SCHEMES} - {None}
    if len(parts) == 3:
        if tuple(parts) not in keys:
            sys.exit(f"No active DAG step matches {dataset}.")
        return parts[0], parts[1], parts[2]
    if len(parts) != 1:
        sys.exit(f"Give <namespace>/<old_version>/<short_name> or a bare short name, not {dataset}.")
    matches = sorted(key for key in keys if key[2] == parts[0])
    namespaces = sorted({ns for ns, _, _ in matches})
    if not matches:
        sys.exit(f"No active DAG step has the short name {dataset}.")
    if len(namespaces) > 1:
        found = ", ".join(f"{ns}/{max(v for n, v, _ in matches if n == ns)}/{parts[0]}" for ns in namespaces)
        sys.exit(f"{dataset} is in several namespaces ({found}): ask the user which one, then pass it in full.")
    return max(matches, key=lambda key: key[1])


def chain_of(dag: dict, namespace: str, version: str, short_name: str) -> tuple[list[str], list[str]]:
    """The dataset's chain (same short name, any version) and the same-version siblings it depends on."""
    seeds = [
        s for s in dag if s.partition("://")[0] in CHAIN_SCHEMES and step_key(s) == (namespace, version, short_name)
    ]
    members = find_upstream_members(dag, seeds, namespace, version, short_name)
    chain = sorted(s for s in members if step_key(s)[2] == short_name)
    return chain, sorted(members - set(chain))


def companion_steps(dag: dict, chain: list[str], namespace: str, version: str, short_name: str) -> list[str]:
    """Garden dependencies outside the chain that share the old version's date: usually a dataset that bumps with
    this one (a deflator, a companion series)."""
    found = set()
    for step in chain:
        if "://garden/" not in step:
            continue
        for dep in dag.get(step, set()):
            key = step_key(dep)
            if key and key[1] == version and key[2] != short_name and dep.partition("://")[0] in CHAIN_SCHEMES:
                found.add(dep)
    return sorted(found)


def consumers_outside(usages: dict[str, set[str]], members: list[str]) -> list[str]:
    inside = set(members)
    return sorted({user for step in members for user in usages.get(step, set())} - inside)


def datasets_named(body: str) -> list[str]:
    """The datasets an issue body names: the `/update-dataset` command's arguments and `<namespace>/*/<short_name>`
    paths."""
    names = []
    for line in re.findall(r"/update-dataset\s+([^\n`]+)", body):
        names += [w.rsplit("/", 1)[-1] for w in line.split() if re.fullmatch(r"[\w/.*-]+", w) and not w.startswith("-")]
    names += re.findall(r"\b[a-z0-9_]+/\*/([a-z0-9_]+)\b", body)
    return list(dict.fromkeys(names))


def update_seeds(snapshots: list[str], chain: list[str]) -> list[str]:
    """The steps one dataset's update starts from: its snapshots or, for a derived dataset without any, its garden steps
    (its whole chain when it has none). Chosen per dataset: in a group, another member's snapshots don't reach it."""
    return list(snapshots) or [s for s in chain if "://garden/" in s] or list(chain)


def update_command(seeds: list[str], chain: list[str], siblings: list[str], consumers: list[str], new: str) -> str:
    """The single `etl update` run for the whole chain: from each dataset's `update_seeds`, with the
    usages; for a foundational dataset, `--direct-only` plus the chain's data steps and the same-version siblings as
    seeds, since `--direct-only` drops every step whose namespace, version and short name no seed has (a snapshot can
    have another name than its dataset)."""
    seeds = list(seeds)
    flags = ["--include-usages"]
    if len(consumers) > FOUNDATIONAL_CONSUMERS:
        seeds += [s for s in chain + siblings if s not in seeds and s.partition("://")[0] not in SNAPSHOT_SCHEMES]
        flags.append("--direct-only")
    return " ".join([".venv/bin/etl update", *seeds, *flags, f"--step-version-new {new}"])


def print_schedule(namespace: str, short_name: str, names: list[str] | None = None) -> None:
    checkout = issues_dir()
    if checkout is None or not checkout.exists():
        print("\nScheduled issue: OWID_ISSUES_DIR isn't set in .env (or doesn't exist): ask the user where owid-issues")
        print("is cloned before step 6d (reference/scheduled-issue.md).")
        return
    workflows = find_workflows(checkout, namespace, short_name)
    if not workflows:
        print(f"\nScheduled issue: no workflow in {checkout} names {short_name} (6d proposes one).")
        return
    print("\nScheduled-issue workflows (read the body for companion datasets):")
    names = names or [short_name]
    for w in workflows:
        problems = w.problems + body_problems(w.body, names)
        others = sorted(set(datasets_named(w.body or "")) - set(names))
        if others:
            problems.append(
                f"the body also names {', '.join(others)}: start them together for one grouped update "
                f"(`start {' '.join([*names, *others])}`)"
            )
        print(f"  - {w.path.name} ({w.matched_by}); cron {', '.join(w.cron) or '-'}")
        if w.body:
            print("    " + " ".join(w.body.split())[:300])
        for problem in problems:
            print(f"    6d: {problem}")


def print_tracking_issues(short_name: str) -> None:
    result = gh(
        "issue", "list", "-R", "owid/owid-issues", "--state", "open", "--search", f'"{short_name}" in:title,body',
        "--json", "number,title,url", "--limit", "5",
    )  # fmt: skip
    if result.returncode != 0:
        print(f"\nTracking issue: `gh issue list` failed ({result.stderr.strip()[:200]}); look it up by hand.")
        return
    issues = json.loads(result.stdout or "[]")
    if not issues:
        print("\nTracking issue: no open owid-issues issue names it (record `source.tracking_issue: null`).")
        return
    print("\nOpen owid-issues issues naming it (the tracking issue is usually the scheduled one):")
    for issue in issues:
        print(f"  - owid/owid-issues#{issue['number']}: {issue['title']}")


def git(*args: str) -> str:
    return subprocess.run(["git", *args], capture_output=True, text=True, cwd=ROOT).stdout.strip()
