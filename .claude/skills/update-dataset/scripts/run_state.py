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
import subprocess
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


# The commit status the branch's staging server reports once it has built the branch's data.
STAGING_BUILD = "buildkite/etl-automated-staging-environment/etl-build"


class RunError(Exception):
    """Something the run needs is missing or doesn't fit: the message says what to do."""


def previous_file(run: dict, path: Path) -> bytes | None:
    """Read an old input even after cleanup. The initial update commit still contains both versions."""
    if path.is_file():
        return path.read_bytes()
    commit = run.get("init_commit")
    if not commit:
        return None
    relative = path.relative_to(ROOT).as_posix()
    # Optional companions may never have existed. A missing commit or unreadable blob is a different error.
    env = {**os.environ, "GIT_NO_LAZY_FETCH": "1"}
    try:
        listed = subprocess.check_output(
            ["git", "--literal-pathspecs", "ls-tree", "--name-only", commit, "--", relative], cwd=ROOT, env=env
        )
        if not listed:
            return None
        return subprocess.check_output(["git", "show", f"{commit}:{relative}"], cwd=ROOT, env=env)
    except subprocess.CalledProcessError as error:
        raise RunError(f"Cannot read {relative} from the update's initial commit {commit}. Check local history.") from error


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


def env_value(name: str, env_file: Path | None = None) -> str | None:
    """A value from the etl repo's `.env` (or the file `ENV_FILE` names), quotes stripped, or None when it isn't set."""
    env_file = env_file or Path(os.environ.get("ENV_FILE") or ROOT / ".env")
    if not env_file.exists():
        return None
    for line in env_file.read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and key.strip() == name:
            return value.strip().strip("\"'") or None
    return None


def gh_env(environ: dict | None = None, env_file: Path | None = None) -> dict:
    """The environment for a `gh` call: without the `GITHUB_TOKEN` that `etl.config` loaded from `.env`.

    Importing anything from `etl` puts `.env` into the process. A `GITHUB_TOKEN` there is the ETL's own (often with
    fewer scopes) and, once in the environment, replaces gh's own login, so commands that need more fail. A token the
    shell exported itself is kept: there it is the login."""
    env = dict(os.environ if environ is None else environ)
    token = env_value("GITHUB_TOKEN", env_file)
    if token and env.get("GITHUB_TOKEN") == token:
        del env["GITHUB_TOKEN"]
    return env


# gh's exit code for "this command needs a login".
GH_NEEDS_LOGIN = 4


def gh(*args: str, cwd: Path | None = None, timeout: float | None = None) -> subprocess.CompletedProcess:
    """Run `gh` with its own login (see `gh_env`); when it has none, with the environment as it is. Every `gh` call
    of the skill goes through here. The caller reads `returncode` and `stderr`: nothing raises."""
    command = ["gh", *args]
    result = subprocess.run(command, capture_output=True, text=True, cwd=cwd or ROOT, env=gh_env(), timeout=timeout)
    if result.returncode == GH_NEEDS_LOGIN and os.environ.get("GITHUB_TOKEN"):
        result = subprocess.run(command, capture_output=True, text=True, cwd=cwd or ROOT, timeout=timeout)
    return result


# How many lines of a flat list a stage prints before pointing at its report file.
SHOWN = 15


def shorten(report: str, where: Path | str, limit: int = SHOWN) -> str:
    """A report for the terminal: a flat run of more than `limit` list lines keeps the first `limit` and says how many
    more are in the file. The file keeps every line, and nothing is cut without saying so."""
    out: list[str] = []
    run: list[str] = []

    def flush() -> None:
        if len(run) > limit:
            indent = run[0][: len(run[0]) - len(run[0].lstrip())]
            out.extend(run[:limit])
            out.append(f"{indent}- … and {len(run) - limit} more in {where}")
        else:
            out.extend(run)
        run.clear()

    for line in report.splitlines():
        is_item = line.lstrip().startswith("- ")
        same_list = run and len(line) - len(line.lstrip()) == len(run[0]) - len(run[0].lstrip())
        if is_item and (not run or same_list):
            run.append(line)
            continue
        flush()
        if is_item:
            run.append(line)
        else:
            out.append(line)
    flush()
    return "\n".join(out)


def staging_build(sha: str) -> tuple[str, str]:
    """(state, url) of the staging server's build of a commit: `success`, `failure`, `pending`, or `not reported`."""
    result = gh("api", f"repos/owid/etl/commits/{sha}/status?per_page=100")
    if result.returncode:
        return f"unknown (`gh api` failed: {result.stderr.strip()[:120]})", ""
    for status in json.loads(result.stdout or "{}").get("statuses", []):
        if status.get("context") == STAGING_BUILD:
            return status.get("state", "unknown"), status.get("target_url") or ""
    return "not reported", ""
