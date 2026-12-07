#!/usr/bin/env python
#
#  etl.py
#
import difflib
import itertools
import json
import re
import resource
import sys
import time
import traceback
from collections.abc import Callable, Generator, MutableMapping
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, ThreadPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from functools import partial
from graphlib import TopologicalSorter
from multiprocessing import Manager
from os import environ
from pathlib import Path
from typing import TYPE_CHECKING, Any

import rich_click as click

from etl import paths
from etl.dag_helpers import load_dag

# Type-only imports for type hints (avoids loading heavy modules at import time)
if TYPE_CHECKING:
    from etl.steps import DAG, Step

# Simple type alias for runtime use (matches etl.steps.DAG)
DAG = dict[str, set[str]]

# if the number of open files allowed is less than this, increase it
LIMIT_NOFILE = 4096

# Failures of the run in progress, as (step name, traceback), so it can end with a recap of them
# all. Both runners report into it from the main process; `print_failure_recap` empties it.
STEP_FAILURES: list[tuple[str, str]] = []


# The help groups the options by the question each answers. Keyed by command path: the `etlr`
# entry point and `etl run` are the same command.
click.rich_click.OPTION_GROUPS = {  # ty: ignore[invalid-assignment]
    command: [
        {"name": "Select steps", "options": ["--modified", "--only", "--exclude", "--public-only"]},
        {"name": "Write permissions", "options": ["--grapher", "--export"]},
        {
            "name": "Run",
            "options": [
                "--dry-run",
                "--force",
                "--workers",
                "--continue-on-failure",
                "--prefer-download",
                "--subset",
                "--watch",
            ],
        },
        {"name": "Debug", "options": ["--debug"]},
    ]
    for command in ("etlr", "etl run")
}


@click.command(name="run")
@click.option(
    "--dry-run",
    is_flag=True,
    help="Preview the steps without actually running them.",
)
@click.option(
    "--force",
    "-f",
    is_flag=True,
    help="Re-run the steps even if they appear done and up-to-date, and re-upload grapher data & metadata files even if their checksums match.",
)
@click.option(
    "--public-only",
    is_flag=True,
    help="Skip private steps (`data-private://`, `snapshot-private://`) and everything downstream of them. Private steps run by default.",
)
@click.option(
    "--private",
    "-p",
    is_flag=True,
    hidden=True,
    help="Deprecated no-op: private steps run by default.",
)
@click.option(
    "--grapher",
    "-g",
    is_flag=True,
    help="Allow writes to the grapher DB and R2 of the targeted environment (your local DB, or a staging server with `STAGING=1`): grapher:// upserts run, and viz:// steps publish what they build. Steps matched by a pattern need it to be selected at all; a step named by its full URI is always selected, and without the flag it only builds locally. _(OWID staff only)_",
)
@click.option(
    "--export",
    is_flag=True,
    help="Allow export:// steps to write to their shared destinations (GitHub, public R2), which have no staging equivalent. Same selection rule as --grapher: needed for pattern matches, optional for a step named by its URI, which then only builds locally. _(OWID staff only)_",
)
@click.option(
    "--only",
    "-o",
    is_flag=True,
    help="Only run the selected step (no upstream dependencies).",
)
@click.option(
    "--exclude",
    "-e",
    help="Comma-separated patterns to exclude",
)
@click.option(
    "--dag-path",
    type=click.Path(exists=True),
    hidden=True,
    help="Path to DAG yaml file",
    default=paths.DEFAULT_DAG_FILE,
)
@click.option(
    "--workers",
    "-w",
    type=int,
    help="Parallelize execution of steps.",
    default=1,
)
@click.option(
    "--watch",
    is_flag=True,
    help="Run ETL infinitely and update changed files.",
)
@click.option(
    "--continue-on-failure",
    is_flag=True,
    envvar="CONTINUE_ON_FAILURE",
    show_envvar=True,
    help="Continue running remaining steps if a step fails (steps depending on failed step will be skipped).",
)
@click.option(
    "--prefer-download",
    is_flag=True,
    envvar="PREFER_DOWNLOAD",
    show_envvar=True,
    help="Prefer downloading datasets from catalog instead of building them.",
)
@click.option(
    "--subset",
    envvar="SUBSET",
    show_envvar=True,
    help="Filter to speed up development - works as regex for both data processing and grapher upload.",
)
@click.option(
    "--modified",
    "-m",
    is_flag=True,
    help="Only run steps whose files changed vs origin/master (committed or not), plus their downstream steps. Combine with STEPS to further narrow by pattern. On the master branch there's nothing to diff against, so this runs all selected steps (i.e. a no-op filter).",
)
@click.option(
    "--debug",
    is_flag=True,
    help="Run steps in this process, single-threaded, and open ipdb on an uncaught exception.",
)
@click.argument(
    "steps",
    nargs=-1,
    type=str,
)
def main_cli(
    steps: list[str],
    dry_run: bool = False,
    force: bool = False,
    public_only: bool = False,
    private: bool = False,
    grapher: bool = False,
    export: bool = False,
    only: bool = False,
    exclude: str | None = None,
    dag_path: Path = paths.DEFAULT_DAG_FILE,
    workers: int = 1,
    watch: bool = False,
    continue_on_failure: bool = False,
    prefer_download: bool = False,
    subset: str | None = None,
    modified: bool = False,
    debug: bool = False,
) -> None:
    """Generate datasets by running their corresponding ETL steps.

    Run all ETL steps in the DAG matching the value of `STEPS`. A match is a dataset with an uri that contains the value of any of the words in `STEPS`; a full step URI (e.g. `data://garden/.../step_name`) selects exactly that step.

    **Example 1**: Run steps matching "mars" in the DAG file:

    ```
    $ etl run mars
    ```

    **Example 2**: Preview those steps that match "mars" or "prio" (i.e. don't run them):

    ```
    $ etl run mars prio
    ```

    **Example 3**: If you only want to preview what would be executed, use the `--dry-run` flag:

    ```
    $ etl run mars prio --dry-run
    ```
    """
    _update_open_file_limit()

    from etl import config, files

    config.enable_structlog_filtering()
    config.enable_sentry()

    # In watch and debug mode, run steps in-process (no fork or subprocess) so exceptions propagate.
    if watch or debug:
        config.DEBUG = True

    # Debugging: everything in one process and one thread, so that ipdb can take over on an exception.
    if debug:
        config.IPDB_ENABLED = True  # ty: ignore[invalid-assignment][invalid-assignment]
        config.GRAPHER_INSERT_WORKERS = 1
        config.DIRTY_STEPS_WORKERS = 1
        workers = 1

    # GRAPHER_INSERT_WORKERS should be split among workers
    if workers > 1:
        config.GRAPHER_INSERT_WORKERS = config.GRAPHER_INSERT_WORKERS // workers

    if continue_on_failure:
        config.CONTINUE_ON_FAILURE = continue_on_failure

    # A forced re-run also re-uploads the grapher data & metadata files whose checksums match.
    if force:
        config.FORCE_UPLOAD = True

    if prefer_download:
        config.PREFER_DOWNLOAD = prefer_download

    if subset:
        config.SUBSET = subset

    # Restrict to steps modified vs origin/master (and their downstream steps).
    if modified:
        current_branch = _current_branch_name()
        if current_branch is None:
            # Detached HEAD: get_changed_files() can't resolve a branch to diff against, so bail
            # with a clear message instead of a confusing TypeError deeper down.
            raise click.ClickException("--modified requires a named branch, but HEAD is detached.")
        elif current_branch == "master":
            # On master there's nothing to diff against, so don't filter: run all selected steps.
            # This lets staging-site-master do a full build with the same command as feature branches.
            click.echo("On master branch: --modified runs all selected steps (no diff filter).")
        else:
            from etl.git_helpers import get_changed_files

            # We only need file names/statuses to pick steps, not the (slow) per-file diff contents.
            files_changed = get_changed_files(include_diff=False)
            global_changes = _global_checksum_inputs_changed(files_changed)
            if global_changes:
                # These files aren't under etl/steps/ or snapshots/, so _modified_steps would see
                # nothing changed - but DataStep.checksum_input() bakes pd.__version__ and
                # config.ETL_EPOCH into every step's checksum, so a change here makes every step
                # dirty regardless of which step files were touched. Don't filter in that case.
                click.echo(
                    f"Detected changes to {', '.join(global_changes)}, which affect every step's "
                    "checksum (pandas version / ETL_EPOCH); --modified runs all selected steps "
                    "(no diff filter)."
                )
            else:
                # Modified viz:// and export:// steps come back as full URIs, so they are selected
                # even without their flag (and then only build locally), see `construct_subdag`.
                steps = _modified_steps(includes=steps, files_changed=files_changed)
                if not steps:
                    click.echo("No steps modified relative to origin/master.")
                    return
                click.echo(f"Restricting to {len(steps)} step(s) modified vs origin/master.")

    kwargs = dict(
        includes=steps,
        dry_run=dry_run,
        force=force,
        private=not public_only,
        grapher=grapher,
        export=export,
        only=only,
        excludes=exclude.split(",") if exclude else None,
        dag_path=dag_path,
        workers=workers,
    )

    if watch:
        runs = itertools.chain([None], files.watch_folder(paths.STEP_DIR, paths.SNAPSHOTS_DIR))
    else:
        runs = [None]

    for changed_file in runs:
        if watch and changed_file is not None:
            is_yaml = str(changed_file).endswith((".yml", ".yaml"))
            config.INSTANT = is_yaml
            mode_label = "instant (metadata only)" if is_yaml else "full"
            print(f"--- File changed: {changed_file.name} [{mode_label}]", flush=True)

        if debug:
            from ipdb import launch_ipdb_on_exception

            with launch_ipdb_on_exception():
                main(**kwargs)  # ty: ignore
        else:
            from etl.steps import StepFailedError

            try:
                main(**kwargs)  # ty: ignore
            except StepFailedError:
                if not watch:
                    # Exit rather than re-raise: the recap in the finally below reports every failed
                    # step with its traceback, and a re-raise would add nothing but executor
                    # plumbing (_RemoteTraceback and future.result frames) on top of it — which is
                    # what CI would then show you instead of the recap.
                    raise SystemExit(1) from None
                print("--- step_failed", flush=True)
                continue
            except Exception:
                if not watch:
                    raise
                import traceback

                traceback.print_exc()
                print("--- step_failed", flush=True)
                continue
            finally:
                # In a finally, so every way a run can end goes through it. No-op when nothing failed.
                print_failure_recap()
            if watch:
                print("--- Dataset rebuild complete", flush=True)


def _current_branch_name() -> str | None:
    """Return the current branch name, or None if HEAD is detached.

    Used to decide whether `--modified` should filter (feature branch) or run everything (master,
    where there's nothing to diff against).
    """
    import git

    try:
        return git.Repo(paths.BASE_DIR).active_branch.name
    except TypeError:
        # Detached HEAD (e.g. some CI checkouts) - no branch name available.
        return None


# Repo-wide files that, per `DataStep.checksum_input()` (etl/steps/__init__.py), get baked into
# *every* step's checksum on top of the step's own files: the pandas version (root pyproject.toml /
# uv.lock pin it) and config.ETL_EPOCH (etl/config.py). A change to any of these makes every step
# dirty regardless of which step files a branch touched, so a plain git-diff of step files misses it.
_GLOBAL_CHECKSUM_FILES = {"pyproject.toml", "uv.lock", "etl/config.py"}


def _global_checksum_inputs_changed(files_changed: dict[str, dict[str, str]]) -> list[str]:
    """Return which repo-wide, all-steps-checksum-affecting files changed vs origin/master."""
    return sorted(f for f in _GLOBAL_CHECKSUM_FILES if f in files_changed)


def _modified_steps(
    includes: list[str],
    files_changed: dict[str, dict[str, str]] | None = None,
) -> list[str]:
    """Return catalog paths of steps that changed vs origin/master, plus their downstream steps.

    Reuses the same machinery as chart-diff (`get_changed_files` + `get_all_changed_catalog_paths`),
    so the selection matches what chart-diff considers affected. If `includes` is non-empty, the
    result is narrowed to changed paths that also match one of those patterns.

    Viz and export steps (e.g. `viz://chart/...`) are included too, so `--modified` can pick the
    multidims a branch affects via their upstream data steps. Data steps are returned
    URI-less (e.g. "garden/foo/bar"); viz/export steps keep their full URI so `viz://...` patterns
    match them.

    :param files_changed: Pass in an already-fetched `get_changed_files()` result to avoid
        recomputing it (callers that also need to check `_global_checksum_inputs_changed` first).
    """
    from etl.git_helpers import get_changed_files
    from etl.io import get_all_changed_catalog_paths

    if files_changed is None:
        # We only need file names/statuses to pick steps, not the (slow) per-file diff contents.
        files_changed = get_changed_files(include_diff=False)
    changed_paths = get_all_changed_catalog_paths(files_changed, include_export=True)

    # Narrow to those also matching the explicit STEPS arguments.
    if includes:
        # Data and snapshot steps come back scheme-less (`garden/foo/bar`), so a full URI include
        # (`data://garden/foo/bar`) is matched on its path. Viz and export steps keep their full URI, and so
        # do their includes: `viz://explorer` must not become the bare `explorer`, which would also match
        # data paths such as `explorers/wb/latest/world_bank_pip`.
        # And as in `filter_to_subgraph`, an include that names a changed step in full selects that step
        # only, not `.../foo_extended` as well.
        changed = set(changed_paths)
        wanted = [_strip_data_scheme(p) for p in includes]
        patterns = [re.compile(p) for p in wanted if p not in changed]
        changed_paths = [p for p in changed_paths if p in wanted or any(pat.search(p) for pat in patterns)]

    return changed_paths


# The schemes `get_all_changed_catalog_paths` strips from changed steps; viz:// and export:// are kept.
_DATA_SCHEMES = ("data://", "data-private://", "snapshot://", "snapshot-private://")


def _strip_data_scheme(include: str) -> str:
    for scheme in _DATA_SCHEMES:
        if include.startswith(scheme):
            return include[len(scheme) :]
    return include


def _find_closest_matches(includes_str: str, dag: DAG) -> None:
    """Find and print closest matches for misspelled step names."""
    print(f"No steps matched `{includes_str}`; check the spelling.\nClosest matches:")
    # NOTE: We could use a better edit distance to find the closest matches.
    for match in difflib.get_close_matches(includes_str, list(dag), n=5, cutoff=0.0):
        print(match)


def main(
    # TODO: includes should be called `include` and be a regex, not a list of strings. Same for excludes.
    includes: list[str],
    dry_run: bool = False,
    force: bool = False,
    private: bool = True,
    grapher: bool = False,
    export: bool = False,
    only: bool = False,
    exact_match: bool = False,
    excludes: list[str] | None = None,
    dag_path: Path = paths.DEFAULT_DAG_FILE,
    workers: int = 1,
    strict: bool | None = None,
) -> None:
    """
    Execute all ETL steps listed in dag file.
    """
    from etl import config
    from etl.steps import VizStep, compile_steps

    # Write permissions for the steps (see `config.GRAPHER_ENABLED`). Set here rather than in `main_cli`
    # so that programmatic callers (`etl browser`, fasttrack) get the same gating as the command line.
    # Also exported to the environment, for a step that runs in a subprocess rather than a fork.
    config.GRAPHER_ENABLED = grapher
    config.EXPORT_ENABLED = export
    environ["GRAPHER_ENABLED"] = "1" if grapher else "0"
    environ["EXPORT_ENABLED"] = "1" if export else "0"

    if grapher:
        sanity_check_db_settings(grapher_user_id=config.GRAPHER_USER_ID)

    # Load DAG
    dag = load_dag(dag_path)

    # Create full DAG
    full_dag = construct_full_dag(dag)

    # Filter to the subdag based on includes & excludes
    subdag = construct_subdag(
        full_dag,
        includes=includes,
        excludes=excludes,
        grapher=grapher,
        export=export,
        private=private,
        only=only,
        exact_match=exact_match,
    )

    # Compile subdag into Step objects
    steps = compile_steps(full_dag, subdag)

    if not grapher:
        _drop_grapher_dependencies(steps)

    # Look up who to credit for the charts and MDIMs this run pushes once, here, so the step
    # processes inherit the answer instead of each asking GitHub (see `etl.viz.chart.attribution`).
    if grapher and config.ENV_IS_REMOTE and any(isinstance(s, VizStep) and s.channel == "chart" for s in steps):
        from etl.viz.chart.attribution import github_login_to_credit

        github_login_to_credit()

    # Run the steps we have selected and everything upstream of them
    run_steps(
        steps=steps,
        dry_run=dry_run,
        force=force,
        private=private,
        only=only,
        workers=workers,
        strict=strict,
    )


def _drop_grapher_dependencies(steps: "list[Step]") -> None:
    """Without --grapher the grapher:// upserts don't run (see `construct_subdag`), so a viz step must
    not depend on them: `compile_steps` resolves dependencies from the full DAG, and a GrapherStep's
    `is_dirty` asks the DB whether its upsert happened."""
    from etl.steps import GrapherStep

    for step in steps:
        step.dependencies = [dep for dep in step.dependencies if not isinstance(dep, GrapherStep)]


def sanity_check_db_settings(grapher_user_id) -> None:
    """
    Give a nice error if the DB has not been configured.
    """
    if grapher_user_id is None:
        click.echo("ERROR: No grapher user id has been set in the environment.")
        click.echo("       Did you configure the MySQL connection in .env?")
        sys.exit(1)


def construct_full_dag(dag: DAG) -> DAG:
    """Construct full DAG."""

    # Make sure we don't have both public and private steps in the same DAG
    _check_public_private_steps(dag)

    # For viz:// steps, add the grapher:// steps that are needed to upsert their inputs to DB.
    for step in list(dag.keys()):
        if step.startswith("viz://"):
            for dep in list(dag[step]):
                if re.match(r"^data://grapher/", dep) or re.match(r"^data-private://grapher/", dep):
                    dag[step].add(re.sub(r"^(data|data-private)://", "grapher://", dep))

    # Add all grapher steps
    dag.update(_grapher_steps(dag, private=True))

    # Validate the DAG
    _check_dag_completeness(dag)

    return dag


def construct_subdag(
    dag: "DAG",
    includes: list[str] | None = None,
    excludes: list[str] | None = None,
    grapher: bool = False,
    export: bool = False,
    private: bool = True,
    only: bool = False,
    exact_match: bool = False,
) -> "DAG":
    """Select the steps to run: the includes, their dependencies, minus the excludes.

    Naming selects, flags permit. An include that names a gated step type (`grapher://...`,
    `viz://...`, `export://...`) selects those steps whether or not their flag is passed; without
    the flag, viz and export steps only build locally (see `config.GRAPHER_ENABLED`), and grapher://
    upserts are left out with a note. A plain pattern (`energy`, `.*`) skips the gated types unless
    their flag is passed, so a broad run never writes to a DB or a shared bucket by accident.
    """
    from etl.steps import filter_to_subgraph

    orig_includes = includes

    # Include everything when no arguments provided
    if not includes:
        includes = [".*"]
    excludes = list(excludes or [])

    if not private:
        excludes.append("private://.*")

    # A gated type matched by a pattern is skipped without its flag.
    gate_excludes = []
    if not grapher:
        gate_excludes.append(_prefix_pattern(GRAPHER_FLAG_PREFIXES))
    if not export:
        gate_excludes.append(_prefix_pattern(EXPORT_FLAG_PREFIXES))

    named = [i for i in includes if i.startswith(GATED_PREFIXES)]
    patterns = [i for i in includes if not i.startswith(GATED_PREFIXES)]

    subdag: DAG = {}
    if patterns:
        subdag = filter_to_subgraph(
            dag, includes=patterns, excludes=excludes + gate_excludes, only=only, exact_match=exact_match
        )
    if named:
        for step, deps in filter_to_subgraph(
            dag, includes=named, excludes=excludes, only=only, exact_match=exact_match
        ).items():
            subdag[step] = subdag.get(step, set()) | deps

    if not private:
        # The exclusion also drops the public steps downstream of a private one. Fine for a pattern (the
        # rest still runs), but a step named in full should not vanish silently.
        dropped = sorted(i for i in includes if i in dag and i not in subdag)
        if dropped:
            click.secho(
                f"Skipping {len(dropped)} named step(s) with --public-only, private or depending on a private step: "
                + ", ".join(dropped),
                fg="yellow",
            )

    if not grapher:
        # A named viz step brings its grapher:// dependencies (the upserts of its inputs) along, and a
        # named grapher:// step selects itself; neither may run without the permission.
        skipped = sorted(step for step in subdag if step.startswith("grapher://"))
        if skipped:
            subdag = {step: deps - set(skipped) for step, deps in subdag.items() if step not in skipped}
            shown = ", ".join(skipped[:3]) + (f" and {len(skipped) - 3} more" if len(skipped) > 3 else "")
            click.secho(f"Skipping {len(skipped)} grapher:// upsert(s) without --grapher: {shown}", fg="yellow")

    if not subdag:
        # Most likely the argument was misspelled; a gated step named by its URI is always selected.
        _find_closest_matches(" ".join(orig_includes or []), dag)
        sys.exit(1)

    return subdag


# Step types gated by each flag. grapher:// upserts and viz:// steps write to the grapher DB (and R2)
# of the targeted environment; export:// steps write to shared destinations (GitHub, public R2).
GRAPHER_FLAG_PREFIXES = ("grapher://", "viz://")
EXPORT_FLAG_PREFIXES = ("export://",)
GATED_PREFIXES = GRAPHER_FLAG_PREFIXES + EXPORT_FLAG_PREFIXES


def _prefix_pattern(prefixes: tuple[str, ...]) -> str:
    return "^(?:" + "|".join(re.escape(p) for p in prefixes) + ")"


def run_steps(
    steps: "list[Step]",
    dry_run: bool = False,
    force: bool = False,
    private: bool = True,
    only: bool = False,
    workers: int = 1,
    strict: bool | None = None,
) -> None:
    """
    Run the selected steps, and anything that needs updating based on them. An empty
    selection means "run all steps".

    By default, data steps do not re-run if they appear to be up-to-date already by
    looking at their checksum.
    """
    from etl import config
    from etl.steps import select_dirty_steps

    # Validate private steps
    if not private:
        _validate_private_steps(steps)

    # do not run dependencies if `only` is set by setting them to non-dirty
    if only:
        for step in steps:
            _set_dependencies_to_nondirty(step)

    if not force:
        print("--- Detecting which steps need rebuilding...")
        start_time = time.time()
        steps = select_dirty_steps(steps, workers=config.DIRTY_STEPS_WORKERS)
        click.echo(f"{click.style('OK', fg='blue')} ({time.time() - start_time:.1f}s)")

    if not steps:
        print("--- All datasets up to date!")
        return

    # Calculate total expected time for all steps (if run sequentially)
    total_expected_time_seconds = sum(_get_execution_time(str(step)) or 0 for step in steps)

    if dry_run:
        print(
            f"--- Would run {len(steps)} steps{_create_expected_time_message(total_expected_time_seconds, prepend_message=' (at least ')}:"
        )
        return enumerate_steps(steps)
    elif workers == 1:
        print(
            f"--- Running {len(steps)} steps{_create_expected_time_message(total_expected_time_seconds, prepend_message=' (at least ')}:"
        )
        return exec_steps(
            steps=steps,
            strict_after=config.STRICT_AFTER,
            continue_on_failure=config.CONTINUE_ON_FAILURE,
            strict=strict,
        )
    else:
        print(
            f"--- Running {len(steps)} steps with {workers} processes ({config.GRAPHER_INSERT_WORKERS} threads each):"
        )
        return exec_steps_parallel(
            steps=steps,
            workers=workers,
            continue_on_failure=config.CONTINUE_ON_FAILURE,
            strict_after=config.STRICT_AFTER,
            strict=strict,
        )


def exec_steps(steps: "list[Step]", strict_after: Any, continue_on_failure: bool, strict: bool | None = None) -> None:
    import structlog

    log = structlog.get_logger()
    execution_times = {}
    failing_steps: list[Step] = []
    skipped_steps: list[Step] = []
    exceptions: list[Exception] = []

    for i, step in enumerate(steps, 1):
        if continue_on_failure and {s.path for s in step.dependencies} & {s.path for s in skipped_steps}:
            print(f"--- {i}. {step} (skipped)")
            skipped_steps.append(step)
            continue

        print(f"--- {i}. {step}{_create_expected_time_message(_get_execution_time(step_name=str(step)))}")

        # Determine strictness level for the current step
        strict = _detect_strictness_level(step, strict_after, strict)

        with strictness_level(strict):
            # Execute the step and measure the time taken
            try:
                time_taken = timed_run(lambda: step.run())
            except Exception as e:
                # log which step failed and re-raise the exception, otherwise it gets lost
                # in logs and we don't know which step failed
                log.error("step_failed", step=str(step))
                # Report before deciding what to do with it: only the first exception is ever
                # re-raised, and it carries no traceback of its own worth printing.
                _report_step_failure(str(step), e)
                if continue_on_failure:
                    failing_steps.append(step)
                    exceptions.append(e)
                    skipped_steps.append(step)
                    continue
                else:
                    raise e
            execution_times[str(step)] = time_taken

            click.echo(f"--- Finished {step} ({time_taken:.1f}s)")
            print()

        # Write the recorded execution times to the file after all steps have been executed
        _write_execution_times(execution_times)

    if continue_on_failure and exceptions:
        # Raise the first exception
        raise exceptions[0]


def _steps_sort_key(step: "Step") -> int:
    """Sort steps by channel, so that grapher steps are executed first, then garden, then meadow, then snapshots."""
    str_step = str(step)
    if "grapher://" in str_step:
        return 0
    elif "garden://" in str_step:
        return 1
    elif "meadow://" in str_step:
        return 2
    elif "snapshot://" in str_step:
        return 3
    else:
        return 4


def exec_steps_parallel(
    steps: "list[Step]", workers: int, continue_on_failure: bool, strict_after: bool, strict: bool | None = None
) -> None:
    # put grapher steps in front of the queue to process them as soon as possible and lessen
    # the load on MySQL
    steps = sorted(steps, key=_steps_sort_key)

    # Use a Manager dict to collect execution times in parallel execution
    with Manager() as manager:
        execution_times = manager.dict()

        # Create execution graph from steps
        exec_graph = {}
        steps_str = {str(step) for step in steps}
        # Create step lookup dictionary
        step_lookup = {str(step): step for step in steps}

        for step in steps:
            # only add dependencies that are in the list of steps (i.e. are dirty)
            # NOTE: we have to compare their string versions, the actual objects might have
            # different attributes
            exec_graph[str(step)] = {str(dep) for dep in step.dependencies if str(dep) in steps_str}

        # Prepare a function for execution that includes the necessary arguments
        exec_func = partial(
            _exec_step_job,
            execution_times=execution_times,
            step_lookup=step_lookup,
            strict_after=strict_after,
            strict=strict,
        )

        # Execute the graph of tasks in parallel
        exec_graph_parallel(
            exec_graph=exec_graph,
            func=exec_func,
            continue_on_failure=continue_on_failure,
            workers=workers,
        )

        # After all tasks have completed, write the execution times to the file
        _write_execution_times(dict(execution_times))


def exec_graph_parallel(
    exec_graph: dict[str, Any],
    func: Callable[[str], None],
    continue_on_failure: bool,
    workers: int,
    use_threads=False,
    **kwargs,
) -> None:
    """
    Execute a graph of tasks in parallel using multiple workers. TopologicalSorter orders nodes in the
    graph in a way that no node depends on a node that comes after it, i.e. all dependencies are
    guaranteed to be completed.
    :param exec_graph: A dictionary representing the execution graph of tasks.
    :param func: The function to be executed for each task.
    :param workers: The number of workers to use for parallel execution.
    :param use_threads: Flag indicating whether to use threads instead of processes for parallel execution.
    :param kwargs: Additional keyword arguments to be passed to the function.
    """
    topological_sorter = TopologicalSorter(exec_graph)
    topological_sorter.prepare()

    pool_factory = ThreadPoolExecutor if use_threads else ProcessPoolExecutor
    with pool_factory(max_workers=workers) as executor:
        # Dictionary to keep track of future tasks
        future_to_task: dict[Future, str] = {}
        failed_tasks = set()
        skipped_tasks = set()
        exceptions = []

        ready_tasks = []

        while topological_sorter.is_active():
            # add new tasks
            ready_tasks += topological_sorter.get_ready()

            # Submit tasks that are ready to the executor, but skip those dependent on failed or skipped tasks
            tasks_to_submit = []
            for task in ready_tasks[:workers]:
                if continue_on_failure:
                    # Check if any dependency of this task has failed or been skipped
                    task_deps = exec_graph.get(task, set())
                    if task_deps & (failed_tasks | skipped_tasks):
                        print(f"--- Skipping {task} (depends on failed task)")
                        skipped_tasks.add(task)
                        topological_sorter.done(task)  # Mark as done so execution can continue
                        continue

                tasks_to_submit.append(task)

            for task in tasks_to_submit:
                future = executor.submit(func, task, **kwargs)
                future_to_task[future] = task

            # remove ready tasks
            ready_tasks = ready_tasks[workers:]

            # Wait for at least one future to complete
            if future_to_task:
                done, _ = wait(future_to_task.keys(), return_when=FIRST_COMPLETED)

                # Mark completed tasks as done
                for future in done:
                    task = future_to_task.pop(future)
                    try:
                        future.result()
                        topological_sorter.done(task)
                    except KeyboardInterrupt:
                        raise
                    # Catch BaseException, not Exception: a step that somehow raises SystemExit would
                    # otherwise end the run without ever naming the step or printing its traceback.
                    except BaseException as e:
                        # Report the failure right away, on top of the recap at the end of the run:
                        # on a long build you want to see it while the run is still going.
                        _report_step_failure(task, e)

                        # A dead pool cannot run the steps that are left, so --continue-on-failure
                        # has nothing to continue with: every remaining future resolves to this
                        # same BrokenProcessPool. Worse, they resolve to the very same exception
                        # *object*, and each `future.result()` above appends its frames to that
                        # object's traceback — so failure N prints N copies of them. A nightly
                        # rebuild once reported 1210 of these and wrote 5.9M lines (546MB), past
                        # the size Buildkite will serve a log at. Stop at the first one.
                        if isinstance(e, BrokenProcessPool):
                            raise

                        if continue_on_failure:
                            failed_tasks.add(task)
                            skipped_tasks.add(
                                task
                            )  # Failed tasks should also be considered skipped for dependency checking
                            exceptions.append(e)
                            topological_sorter.done(task)  # Mark as done so execution can continue
                        else:
                            raise e

        # If we collected exceptions during CONTINUE_ON_FAILURE mode, raise the first one
        if continue_on_failure and exceptions:
            raise exceptions[0]


def _create_expected_time_message(
    expected_time: float | None, prepend_message: str = " (", append_message: str = ")"
) -> str:
    minutes, seconds = divmod(expected_time or 0, 60)
    if minutes < 1:
        partial_message = f"{seconds:.1f}s"
    else:
        partial_message = f"{int(minutes)}m{seconds: .1f}s"

    if (expected_time is None) or (expected_time == 0):
        return ""
    else:
        return prepend_message + partial_message + append_message


def _report_step_failure(step_name: str, e: BaseException) -> None:
    """Print a failed step's traceback, and keep it for the recap at the end of the run.

    Header and traceback go out as one write to one stream: Buildkite reads stdout and stderr
    through separate pipes and merges them in whatever order its readers get there, so output split
    across the two comes out interleaved however carefully each is flushed. "+++" opens a log group
    that is expanded by default, unlike the "---" the other headers use.
    """
    from etl.steps import StepFailedError

    # A StepFailedError's message carries the traceback from the child process that ran the step.
    # Rendering the exception itself would only add executor plumbing (_RemoteTraceback frames).
    if isinstance(e, StepFailedError):
        failure = str(e)
    else:
        failure = "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()

    STEP_FAILURES.append((step_name, failure))
    print(f"+++ Failed {step_name}\n{failure}", flush=True)


def print_failure_recap() -> None:
    """Reprint every failure of this run, and forget them.

    Each was printed as it happened, but by the end of a build they are thousands of lines up the
    log — and the tail is what gets read, being what Buildkite puts in its error box.

    Steps that failed the same way share one traceback here. When something upstream of the steps
    themselves breaks — a dead worker pool, an unreachable database — every step fails with the
    identical text, and reprinting it once per step is what turns a recap into a log nobody can
    open. Every failed step is still named, in the `steps_failed` list at the end.
    """
    if not STEP_FAILURES:
        return

    import structlog

    # Group by traceback, first-seen order. A dict keyed on the text does both in one pass.
    by_failure: dict[str, list[str]] = {}
    for step_name, failure in STEP_FAILURES:
        by_failure.setdefault(failure, []).append(step_name)

    # ">>>" for the individual steps: "---"/"+++" would each open a log group of their own and
    # split the recap up, whereas these stay inside the recap's own group.
    blocks = [f"+++ {len(STEP_FAILURES)} step(s) failed"]
    for failure, step_names in by_failure.items():
        header = f">>> Failed {step_names[0]}"
        if len(step_names) > 1:
            header += f" — and {len(step_names) - 1} more step(s) with an identical traceback"
        blocks.append(f"{header}\n{failure}")
    print("\n".join(blocks), flush=True)

    # The step list at the very end is what you feed back into `etl run`.
    structlog.get_logger().error("steps_failed", steps=sorted(step_name for step_name, _ in STEP_FAILURES))
    STEP_FAILURES.clear()


def _exec_step_job(
    step_name: str,
    execution_times: MutableMapping,
    step_lookup: "dict[str, Step]",
    strict_after: Any,
    strict: bool | None = None,
) -> None:
    """
    Executes a step.

    :param step_name: The name of the step to execute.
    :param step_lookup: Dictionary mapping step names to Step objects.
    :param strict: The strictness level for the step execution.
    """
    import structlog

    log = structlog.get_logger()
    print(f"--- Starting {step_name}{_create_expected_time_message(_get_execution_time(step_name))}")
    step = step_lookup[step_name]
    strict = _detect_strictness_level(step, strict_after, strict)
    with strictness_level(strict):
        try:
            execution_times[step_name] = timed_run(lambda: step.run())
        except Exception:
            log.error("step_failed", step=step_name)
            raise
    print(f"--- Finished {step_name} ({execution_times[step_name]:.1f}s)")


def _write_execution_times(execution_times: dict) -> None:
    # Write the recorded execution times to a hidden json file that contains the time it took to execute each step
    execution_time_file = paths.EXECUTION_TIME_FILE
    if execution_time_file.exists():
        with open(execution_time_file) as file:
            stored_times = json.load(file)
    else:
        stored_times = {}

    stored_times.update(execution_times)
    with open(execution_time_file, "w") as file:
        json.dump(stored_times, file, indent=4, sort_keys=True)


def _get_step_identifier(step_name: str) -> str:
    return step_name.replace(step_name.split("/")[-2] + "/", "")


def _get_execution_time(step_name: str) -> float | None:
    # Read execution time of a given step from the hidden json file
    # If it doesn't exist, try to read another version of the same step, and if no other version exists, return None
    if not paths.EXECUTION_TIME_FILE.exists():
        return None
    else:
        with open(paths.EXECUTION_TIME_FILE) as file:
            execution_times = json.load(file)
        execution_time = execution_times.get(step_name)
        if not execution_time:
            # If the step has not been timed yet, try to find a previous version
            step_identifiers = {_get_step_identifier(step): value for step, value in execution_times.items()}
            execution_time = step_identifiers.get(_get_step_identifier(step_name))
        return execution_time


def enumerate_steps(steps: "list[Step]") -> None:
    for i, step in enumerate(steps, 1):
        print(f"{i}. {step}{_create_expected_time_message(_get_execution_time(str(step)))}")


def _detect_strictness_level(step: "Step", strict_after: Any, strict: bool | None = None) -> bool:
    from etl.steps import DataStep

    # honour the command-line argument over anything else
    if strict is not None:
        return strict

    # only data steps can be strict, and only after meadow
    if not isinstance(step, DataStep) or step.channel in ("meadow", "open_numbers"):
        return False

    # now it depends on the version
    # TODO fix the "latest" cases as well
    return step.version != "latest" and step.version >= strict_after


@contextmanager
def strictness_level(strict: bool) -> Generator[None, None, None]:
    # start from a clean slate
    if "OWID_STRICT" in environ:
        del environ["OWID_STRICT"]

    if strict:
        # enable strict mode
        environ["OWID_STRICT"] = "true"

    yield

    # no need to clean up


def timed_run(f: Callable[[], Any]) -> float:
    start_time = time.time()
    f()
    return time.time() - start_time


def _validate_private_steps(steps: "list[Step]") -> None:
    """Make sure there are no public steps that have private steps as dependency."""
    for step in steps:
        for dep in step.dependencies:
            if not dep.is_public:
                raise ValueError(f"Public step {step} depends on private step {dep}. Drop --public-only to run it.")


def _is_private_step(step_name: str) -> bool:
    return bool(re.findall(r".*?-private://", step_name))


def _grapher_steps(dag: DAG, private: bool) -> DAG:
    # dynamically generate a grapher:// step for every grapher data step
    new_dag = {}
    for step in list(dag.keys()):
        # match regex with prefix data or data-private (only if we run it with --private)
        if re.match(r"^data://grapher/", step) or (private and re.match(r"^data-private://grapher/", step)):
            new_dag[re.sub(r"^(data|data-private)://", "grapher://", step)] = {step}

    return new_dag


def _update_open_file_limit() -> None:
    # avoid errors due to not enough allowed open files
    soft_limit, hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft_limit < LIMIT_NOFILE:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(LIMIT_NOFILE, hard_limit), hard_limit))


def _always_clean() -> bool:
    """Always return False to indicate step is not dirty."""
    return False


def _set_dependencies_to_nondirty(step: "Step") -> None:
    """Set all dependencies of a step to non-dirty."""
    from etl.steps import DataStep, GrapherStep

    if isinstance(step, DataStep):
        for step_dep in step.dependencies:
            step_dep.is_dirty = _always_clean  # ty: ignore[invalid-assignment]
    if isinstance(step, GrapherStep):
        for step_dep in step.data_step.dependencies:
            step.data_step.is_dirty = _always_clean  # ty: ignore[invalid-assignment]


def _check_public_private_steps(dag: DAG) -> None:
    """Make sure we don't mix public and private steps for the same dataset."""
    all_steps = set(dag.keys()) | set(itertools.chain.from_iterable(dag.values()))
    private_steps = {s for s in all_steps if _is_private_step(s)}
    public_steps = all_steps - private_steps

    # strip prefix
    private_steps = {s.split("://")[1] for s in private_steps if not s.startswith("grapher://")}
    public_steps = {s.split("://")[1] for s in public_steps if not s.startswith("grapher://")}

    common = private_steps & public_steps
    if common:
        raise ValueError(
            f"The same step was found in the dag as both public (data://) and private (data-private://): {common}"
        )


def _check_dag_completeness(dag: DAG) -> None:
    """Make sure the DAG is complete, i.e. all dependencies are there."""
    for step, deps in dag.items():
        for dep in deps:
            if re.match(r"^(snapshot|snapshot-private|github|etag)://", dep):
                pass
            elif dep not in dag:
                raise ValueError(f"Step {step} depends on {dep} which is not in the DAG.")


if __name__ == "__main__":
    main_cli()
