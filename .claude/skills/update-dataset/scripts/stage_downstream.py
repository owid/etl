"""Stage `downstream` (items [downstream] and [silent-breakage]): what still reads the old version.

    update_step.py downstream <short_name>

It lists every active DAG step that depends on a step of the old version and isn't part of the old chain itself (the
consumers to repoint, now or in a follow-up PR), grouped by DAG file, with the size of the fan-out; and, when the run
has a PR, the state of the `etl-build` check the silent-breakage check starts from. The list goes to
`workbench/<short_name>/downstream.md`, which the `pr` stage's body picks up as the "Downstream dependencies" section.

Left to judgment: bump in this PR or defer (decide with the user), and, when consumers were repointed, the data-diff
triage of the silent-breakage check (reference/downstream.md).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys

from pipeline_overview import step_key
from run_state import ROOT, need, read_run, workbench


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py downstream", description=__doc__)
    parser.add_argument("short_name")
    args = parser.parse_args(argv)
    run = read_run(args.short_name)
    namespace, old, short_name = need(run, "namespace", "old_version", "short_name")

    from etl.dag_helpers import load_dag

    dag = load_dag()
    consumers = old_version_consumers(dag, namespace, old, short_name)
    lines = ["## Downstream dependencies", ""]
    if not consumers:
        lines.append(f"No active step outside the old chain depends on {namespace}/{old}/{short_name}.")
    else:
        lines.append(
            f"{len(consumers)} step(s) still depend on {namespace}/{old}/{short_name} (repoint here or in a follow-up PR):"
        )
        lines.append("")
        lines += [f"- `{step}` (on `{dep}`)" for step, dep in consumers]
    if run.get("pr"):
        lines += ["", f"etl-build check on PR #{run['pr']}: {build_check(run['pr'])}"]
    report = "\n".join(lines)
    (workbench(args.short_name) / "downstream.md").write_text(report + "\n")
    print(report)
    print("\nLeft to judgment (reference/downstream.md): bump now or defer, with the user.")
    return 0


def old_version_consumers(dag: dict[str, set[str]], namespace: str, old: str, short_name: str) -> list[tuple[str, str]]:
    """(consumer, the old step it reads) for every step outside the old chain that depends on the old chain."""

    def in_old_chain(step: str) -> bool:
        # The old chain is the steps with the dataset's own short name; a step of another dataset on the same date
        # (a companion, a derived dataset) is a consumer like any other.
        key = step_key(step)
        return bool(key) and key[:3] == (namespace, old, short_name)

    old_steps = {
        s
        for s in set(dag) | {d for deps in dag.values() for d in deps}
        if (k := step_key(s)) and k[:3] == (namespace, old, short_name)
    }
    found = []
    for step, deps in sorted(dag.items()):
        if in_old_chain(step):
            continue
        for dep in sorted(deps & old_steps):
            found.append((step, dep))
    return found


def build_check(pr: int) -> str:
    result = subprocess.run(
        ["gh", "pr", "checks", str(pr), "--json", "name,state"], capture_output=True, text=True, cwd=ROOT
    )
    if result.returncode and not result.stdout:
        return f"`gh pr checks` failed ({result.stderr.strip()[:200]})"
    for check in json.loads(result.stdout or "[]"):
        if "etl-build" in check["name"]:
            return check["state"].lower()
    return "not reported yet"


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
