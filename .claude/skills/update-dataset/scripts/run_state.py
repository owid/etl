"""An update's run file: `workbench/<short_name>/run.json`.

It holds what the update has settled, so a value one stage works out is on disk for the next and nobody copies it
between commands or carries it across a compaction: the dataset's namespace and versions, the branch and its staging
container, the PR, the tracking issue, the grapher dataset ids. `update_step.py` reads and writes it; a stage that
needs a value no stage has settled yet says which stage settles it.

Only facts go here. Progress is `progress.md` (`progress.py`), and what the announcement skills read is
`update-context.yml`.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

# The repository root (scripts/ -> update-dataset/ -> skills/ -> .claude/ -> root), so the scripts run from anywhere.
ROOT = Path(__file__).resolve().parents[4]
WORKBENCH = ROOT / "workbench"
RUN = "run.json"

# Which stage settles each field, for the message when a stage needs one that isn't there yet.
SETTLED_BY = {
    "namespace": "start",
    "short_name": "start",
    "old_version": "start",
    "new_version": "start",
    "branch": "start",
    "pr": "pr",
    "tracking_issue": "start",
    "dataset_id_old": "staging",
    "dataset_id_new": "staging",
}


class RunError(Exception):
    """Something the run needs is missing or doesn't fit: the message says what to do."""


def workbench(short_name: str) -> Path:
    return WORKBENCH / short_name


def read_run(short_name: str) -> dict:
    """The run file, or a RunError naming the stage that writes it."""
    path = workbench(short_name) / RUN
    try:
        run = json.loads(path.read_text())
    except OSError:
        raise RunError(f"no {path}: run `update_step.py start <dataset>` first") from None
    except json.JSONDecodeError as e:
        raise RunError(f"{path} is not JSON ({e}): fix it, or run `update_step.py start` again") from None
    if not isinstance(run, dict):
        raise RunError(f"{path} doesn't hold an object: run `update_step.py start` again")
    return run


def write_run(short_name: str, run: dict) -> Path:
    path = workbench(short_name) / RUN
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(run, indent=2, ensure_ascii=False, sort_keys=True) + "\n")
    return path


def update_run(short_name: str, **fields) -> dict:
    """Merge settled fields into the run file (which must exist) and return the whole run."""
    run = read_run(short_name)
    run.update({key: value for key, value in fields.items() if value is not None})
    write_run(short_name, run)
    return run


def need(run: dict, *fields: str) -> list:
    """The values of fields a stage can't go on without, or a RunError naming the stage that settles the first one
    missing."""
    for field in fields:
        if run.get(field) in (None, ""):
            stage = SETTLED_BY.get(field, "start")
            raise RunError(f"the run has no `{field}` yet: `update_step.py {stage}` settles it")
    return [run[field] for field in fields]


def step_uri(run: dict, channel: str, version_key: str = "new_version", dag: dict | None = None) -> str:
    """The run's step in a channel, as the active DAG names it: `data://` or, for a private dataset, `data-private://`.
    A RunError when the DAG has neither, so a command never runs on a URI that selects nothing."""
    namespace, version, short_name = need(run, "namespace", version_key, "short_name")
    if dag is None:
        from etl.dag_helpers import load_dag

        dag = load_dag()
    path = f"{channel}/{namespace}/{version}/{short_name}"
    for uri in (f"data://{path}", f"data-private://{path}"):
        if uri in dag:
            return uri
    raise RunError(f"neither data://{path} nor data-private://{path} is in the active DAG")


def catalog_path(run: dict, version_key: str = "new_version") -> str:
    """`<namespace>/<version>/<short_name>`, the grapher dataset's catalog path."""
    namespace, version, short_name = need(run, "namespace", version_key, "short_name")
    return f"{namespace}/{version}/{short_name}"


def staging_env(branch: str):
    """etl.config's OWID_ENV, pointed at the branch's staging server, or a RunError when it isn't.

    The upgrader and the wizard DB read the database from etl.config, which reads STAGING when first imported; but it
    ignores STAGING when ENV_FILE names another env file, so setting STAGING alone could point a write at whatever
    database that file names. Check where it resolved before any query."""
    if os.environ.get("STAGING") not in (None, branch):
        raise RunError(
            f"STAGING={os.environ['STAGING']} doesn't match the run's branch {branch}: unset it or fix run.json"
        )
    os.environ["STAGING"] = branch
    from etl import config

    host = config.OWID_ENV.conf.DB_HOST
    if config.STAGING != branch or host != config.get_container_name(branch):
        raise RunError(
            f"etl.config resolved to the database on {host}, not the staging server of {branch} (is ENV_FILE set?): "
            "unset ENV_FILE and run this again"
        )
    return config.OWID_ENV
