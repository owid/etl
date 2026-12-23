"""Run Anomalist's old-vs-new detectors (`upgrade_missing`, `upgrade_change`) on every indicator of a new version.

    .venv/bin/python .claude/skills/fact-check-dataset/scripts/upgrade_detectors.py \\
        <namespace>/<version>/<short_name> --staging <branch> [--apply]

Run it after the indicator upgrade and before `anomalist_candidates.py`, which only reads what is stored. The run
owidbot makes on each push can leave these two types out, or compare charted indicators only. This one:

  1. finds the version being replaced, from the upgrader's mapping or else the latest older version;
  2. fetches the published build of that old grapher dataset. The detectors compare with the copy on disk, and a local
     build from an earlier catalog makes them store changes and missing points that don't exist;
  3. writes the full mapping (the upgrader's pairs plus the ones with the same short name) to the dossier;
  4. runs `etl anomalist` with it, on every indicator (`--sample-n 0`).

It writes to the branch's staging DB, so without `--apply` it only says what it would run.
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import anomalist_candidates  # noqa: E402
import published_dataset  # noqa: E402

LOG = "upgrade_detectors.log"
MAPPING = "anomalist_mapping.json"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", help="<namespace>/<version>/<short_name> of the new version")
    parser.add_argument("--staging", required=True, metavar="BRANCH", help="the branch whose staging DB to write to")
    parser.add_argument("--apply", action="store_true", help="fetch the old version and run the detectors")
    args = parser.parse_args()

    # The Anomalist helpers use the global engine, so point it at the branch before importing them.
    os.environ["STAGING"] = args.staging
    from etl import config, paths
    from etl.db import get_engine

    if config.STAGING != args.staging:
        sys.exit(f"Could not target staging-site-{args.staging} (STAGING is ignored when ENV_FILE is set).")
    namespace, version, short_name = anomalist_candidates.parse_step(args.step)
    engine = get_engine()
    new = anomalist_candidates.dataset_row(engine, f"{namespace}/{version}/{short_name}")
    if new is None:
        sys.exit(f"{namespace}/{version}/{short_name} isn't in this branch's staging DB yet: upload it first.")
    old_path, _, why = anomalist_candidates.old_dataset(engine, new)
    old = anomalist_candidates.dataset_row(engine, old_path) if old_path else None
    if old is None or old_path is None:
        sys.exit(f"No old version to compare with ({why or f'{old_path} is not in the staging DB'}).")
    dossier = paths.BASE_DIR / "ai" / "fact-check" / namespace / version / short_name
    dossier.mkdir(parents=True, exist_ok=True)
    print(run(int(new["id"]), int(old["id"]), old_path, args.staging, dossier, args.apply))


def run(new_id: int, old_id: int, old_path: str, branch: str, dossier: Path, apply: bool) -> str:
    from etl import paths

    root, log = paths.BASE_DIR, dossier / LOG
    anomalist = [str(root / ".venv/bin/etl"), "anomalist"]
    anomalist += ["--anomaly-types", "upgrade_missing", "--anomaly-types", "upgrade_change"]
    anomalist += ["--dataset-ids", str(new_id), "--sample-n", "0", "--force"]
    if not apply:
        return (
            f"Would fetch the published grapher/{old_path} (dataset {old_id}), write the full mapping to {MAPPING}, and "
            f"run `STAGING={branch} .venv/bin/etl {' '.join(anomalist[1:])} --variable-mapping <the mapping>`.\n"
            "Run with --apply: the detectors write to the staging DB."
        )
    published_dataset.fetch(f"grapher/{old_path}")
    lines = [f"- Fetched the published grapher/{old_path}."]

    from structlog.testing import capture_logs

    from apps.wizard.app_pages.anomalist.utils import load_variable_mapping

    with capture_logs():  # the helper logs to stdout
        mapping = load_variable_mapping([new_id], {new_id: old_id})
    text = json.dumps({int(old): int(new) for old, new in mapping.items()})
    (dossier / MAPPING).write_text(text + "\n")
    lines.append(f"- Mapping: {len(mapping)} old-new pairs ({MAPPING}).")
    result = subprocess.run(
        [*anomalist, "--variable-mapping", text],
        capture_output=True,
        text=True,
        cwd=root,
        env=os.environ | {"STAGING": branch},
    )
    log.write_text(result.stdout + result.stderr)
    if result.returncode:
        sys.exit("\n".join([*lines, f"`etl anomalist` failed (exit {result.returncode}): read {log}."]))
    lines += [
        f"- `etl anomalist` ran ({LOG}).",
        f"Next: `STAGING={branch} .venv/bin/etl anomalist-view --dataset-ids {new_id}` for the coverage, then "
        "`anomalist_candidates.py`.",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    main()
