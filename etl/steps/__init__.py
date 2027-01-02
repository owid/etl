#
#  __init__.py
#  steps
#
import graphlib
import hashlib
import importlib.util
import inspect
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import uuid
import warnings
from collections import defaultdict
from collections.abc import Generator, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import cache, partial
from glob import glob
from importlib import import_module
from pathlib import Path
from types import ModuleType
from typing import Any, Protocol, cast
from urllib.parse import urlparse

import pandas as pd
import requests
import structlog
import yaml
from owid import catalog
from owid.catalog import s3_utils
from owid.catalog.api.utils import DEFAULT_CATALOG_URL
from owid.catalog.api.utils import session as catalog_session
from owid.catalog.core.datasets import DEFAULT_FORMATS
from sqlalchemy.orm import Session
from tqdm import tqdm

from apps.chart_sync.admin_api import AdminAPI
from etl import config, files, git_helpers, paths
from etl.config import OWID_ENV, TLS_VERIFY
from etl.db import get_engine
from etl.grapher import helpers as gh
from etl.grapher.entity_selection import UpsertPinsCheck
from etl.helpers import get_metadata_path
from etl.snapshot import Snapshot

log = structlog.get_logger()

# A forked step gets fresh copies of lib/catalog's pooled clients rather than its parent's open
# connections, as `etl.http.make_session` does for ours (see `DataStep._run_py_fork`).
# TODO: move these into lib/catalog with its next release.
os.register_at_fork(after_in_child=catalog_session.close)
os.register_at_fork(after_in_child=s3_utils._connect_r2_cached.cache_clear)

DAG = dict[str, set[str]]

# Dictionary to store metadata changes for each dataset if INSTANT flag is set
INSTANT_METADATA_DIFF = {}


class StepFailedError(Exception):
    """A step's code raised in the child process (fork or subprocess) that ran it.

    The message carries the child's traceback, since the exception itself has none worth printing:
    its own frames are the runner's, and across a process pool they arrive wrapped in
    `_RemoteTraceback` plumbing.

    This must be a regular Exception rather than a `sys.exit(exit_code)`: the runners catch
    `Exception` to log which step failed and to honour `--continue-on-failure`, and a `SystemExit`
    would sail past those handlers and end the run without naming the step or printing anything.
    """


def compile_steps(
    dag: DAG,
    subdag: DAG,
) -> list["Step"]:
    """
    Return the list of steps which, if executed in order, mean that every
    step has its dependencies ready for it.

    Parameters
    ----------
    dag : DAG
        The full DAG containing all steps and their complete dependency information.
        Required to get the full dependencies of each step during parsing.
    subdag : DAG
        The filtered subset of steps to execute. Used to determine execution order
        while maintaining access to complete dependency information from the full DAG.

    Returns
    -------
    List[Step]
        Steps in dependency order, ready for execution.
    """
    # make sure each step runs after its dependencies
    steps = to_dependency_order(subdag)

    # parse the steps into Python objects
    # NOTE: We need the full DAG here to get complete dependencies of each step
    return [parse_step(name, dag) for name in steps]


def to_dependency_order(dag: DAG) -> list[str]:
    """
    Organize the steps in dependency order with a topological sort. In other words,
    the resulting list of steps is a valid ordering of steps such that no step is run
    before the steps it depends on. Note: this ordering is not necessarily unique.
    """
    in_order = list(graphlib.TopologicalSorter(dag).static_order())

    return in_order


def filter_to_subgraph(
    graph: DAG,
    includes: Iterable[str],
    downstream: bool = False,
    only: bool = False,
    exact_match: bool = False,
    excludes: list[str] | None = None,
) -> DAG:
    """
    Filter the full graph to only the included nodes, and all their dependencies.

    If the downstream flag is true, also include downstream dependencies (ie steps
    that depend on the included steps), as well as their OWN dependencies.

    Assumes that the graph is organized dependent -> dependency (A -> B means A is
    dependent on B).
    """
    all_steps = graph_nodes(graph)
    includes_list = list(includes)

    # Handle exclusions first - find all steps that should be excluded
    excluded_steps = set()
    if excludes:
        compiled_excludes = [re.compile(p) for p in excludes]
        for step in all_steps:
            if any(p.search(step) for p in compiled_excludes):
                excluded_steps.add(step)

    # Find downstream dependencies of excluded steps that should also be excluded
    if excluded_steps:
        downstream_of_excluded = set(traverse(reverse_graph(graph), excluded_steps))
        excluded_steps.update(downstream_of_excluded)

    # Remove excluded steps from consideration
    available_steps = all_steps - excluded_steps

    # If includes is empty, include all available steps
    if not includes_list:
        included = available_steps
    elif exact_match:
        included = set(includes_list) & available_steps
    else:
        included = set()
        for pattern in includes_list:
            if pattern in all_steps:
                # A full step name selects that step only: read as a regex, `data://garden/x/2024-01-01/foo`
                # would also pull in `.../foo_extended`.
                included.add(pattern)
            else:
                compiled = re.compile(pattern)
                included.update(s for s in available_steps if compiled.search(s))
        included &= available_steps

    if only:
        # Only include explicitly selected nodes, but filter out excluded steps
        return {step: graph.get(step, set()) & included for step in included if step not in excluded_steps}

    if downstream:
        # Reverse the graph to find all nodes dependent on included nodes (forward deps)
        forward_deps = set(traverse(reverse_graph(graph), included))
        included = included.union(forward_deps)
        # Remove any excluded steps from the included set
        included = included - excluded_steps

    # Now traverse the other way to find all dependencies of included nodes (backward deps)
    subgraph = traverse(graph, included)

    # Ensure no excluded steps are in the final subgraph
    return {step: deps - excluded_steps for step, deps in subgraph.items() if step not in excluded_steps}


def traverse(graph: DAG, nodes: set[str]) -> DAG:
    """
    Use BFS to find all nodes in a graph that are reachable from a given
    subset of nodes.
    """
    reachable: DAG = defaultdict(set)
    to_visit = nodes.copy()

    while to_visit:
        node = to_visit.pop()
        if node in reachable:
            continue  # already visited
        reachable[node] = set(graph.get(node, set()))
        to_visit = to_visit.union(reachable[node])

    return dict(reachable)


def _parse_dag_yaml(dag: dict[str, Any]) -> dict[str, Any]:
    steps = dag["steps"] or {}

    return {node: set(deps) if deps else set() for node, deps in steps.items()}


def reverse_graph(graph: DAG) -> DAG:
    """
    Invert the edge direction of a graph.
    """
    g = defaultdict(set)
    for dest, sources in graph.items():
        for source in sources:
            g[source].add(dest)

        # trigger creation of dest if it's not there
        g[dest]

    return dict(g)


def graph_nodes(graph: DAG) -> set[str]:
    all_steps = set(graph)
    for children in graph.values():
        all_steps.update(children)
    return all_steps


def parse_step(step_name: str, dag: dict[str, Any]) -> "Step":
    "Convert each step's name into a step object that we can run."
    parts = urlparse(step_name)
    step_type = parts.scheme
    path = parts.netloc + parts.path
    # dependencies are new objects
    dependencies = [parse_step(s, dag) for s in dag.get(step_name, [])]

    step: Step
    if step_type == "data":
        step = DataStep(path, dependencies)

    elif step_type == "snapshot":
        step = SnapshotStep(path)

    elif step_type == "github":
        step = GithubStep(path)

    elif step_type == "etag":
        step = ETagStep(path)

    elif step_type == "grapher":
        step = GrapherStep(path, dependencies)

    elif step_type == "export":
        step = ExportStep(path, dependencies)

    elif step_type == "viz":
        step = VizStep(path, dependencies)

    elif step_type == "data-private":
        step = DataStepPrivate(path, dependencies)

    elif step_type == "snapshot-private":
        step = SnapshotStepPrivate(path)

    else:
        raise Exception(f"no recipe for executing step: {step_name}")

    return step


def extract_step_attributes(step: str) -> dict[str, str]:
    """Extract attributes of a step from its name in the dag.

    Parameters
    ----------
    step : str
        Step (as it appears in the dag).

    Returns
    -------
    step : str
        Step (as it appears in the dag).
    step_type : str
        Type of step (e.g. data or export).
    kind : str
        Kind of step (namely, 'public' or 'private').
    channel: str
        Channel (e.g. 'meadow').
    namespace: str
        Namespace (e.g. 'energy').
    version: str
        Version (e.g. '2023-01-26').
    name: str
        Short name of the dataset (e.g. 'primary_energy').
    identifier : str
        Identifier of the step that is independent of the kind and of the version of the step.

    """
    # Extract the prefix (whatever is on the left of the '://') and the root of the step name.
    prefix, root = step.split("://")

    # Field 'kind' informs whether the dataset is public or private.
    if "private" in prefix:
        kind = "private"
    else:
        kind = "public"

    # From now on we remove the 'public' or 'private' from the prefix.
    prefix = prefix.split("-")[0]

    if prefix in ["etag", "github"]:
        # Special kinds of steps.
        channel = "etag"
        namespace = "etag"
        version = "latest"
        name = root
        identifier = root
    elif prefix in ["snapshot"]:
        # Ingestion steps.
        channel = prefix

        # Extract attributes from root of the step.
        namespace, version, name = root.split("/")

        # Define an identifier for this step, that is identical for all versions.
        identifier = f"{channel}/{namespace}/{name}"
    else:
        # Regular data steps.

        # Extract attributes from root of the step.
        channel, namespace, version, name = root.split("/")

        # Define an identifier for this step, that is identical for all versions.
        identifier = f"{channel}/{namespace}/{name}"

    attributes = {
        "step": step,
        "step_type": prefix,
        "kind": kind,
        "channel": channel,
        "namespace": namespace,
        "version": version,
        "name": name,
        "identifier": identifier,
    }

    return attributes


def load_from_uri(uri: str) -> catalog.Dataset | Snapshot:
    """Load an ETL dataset from a URI."""
    attributes = extract_step_attributes(cast(str, uri))
    # Snapshot
    if attributes["channel"] == "snapshot":
        path = f"{attributes['namespace']} / {attributes['version']} / {attributes['name']}"
        try:
            dataset = Snapshot(path)
        except FileNotFoundError:
            raise FileNotFoundError(f"Snapshot not found for URI '{uri}'. Please run `python snapshot {path}` first")
    # Data
    else:
        path = f"{attributes['channel']}/{attributes['namespace']}/{attributes['version']}/{attributes['name']}"
        try:
            dataset = catalog.Dataset(paths.DATA_DIR / path)
        except FileNotFoundError:
            raise FileNotFoundError(f"Dataset not found for URI '{uri}'. Please run `etlr {uri}` first")
    return dataset


class Step(Protocol):
    path: str
    is_public: bool = True
    version: str
    dependencies: list["Step"]

    def run(self) -> None: ...

    def is_dirty(self) -> bool: ...

    def checksum_output(self) -> str: ...

    def __str__(self) -> str:
        raise NotImplementedError()


def _unshare_hardlinked_files(directory: Path, pattern: str) -> None:
    """Replace each file in `directory` matching `pattern` that has other hardlinks with a copy of its own.

    Run it before editing files in place, so that the edit doesn't reach a checkout whose data/ shares the
    same inodes (`DATA_CLONE=hardlink make setup.worktree`).
    """
    for path in directory.glob(pattern):
        if path.is_file() and path.stat().st_nlink > 1:
            tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
            shutil.copy2(path, tmp)
            os.replace(tmp, path)


def run_module_run(module, dest_dir: str) -> None:
    """Ensure module has run() and execute it with dest_dir if applicable."""
    if not hasattr(module, "run"):
        raise Exception(f'no run() method defined for module "{module}"')
    sig = inspect.signature(module.run)
    if "dest_dir" in sig.parameters:
        module.run(dest_dir)
    else:
        module.run()


@cache
def rebuilds_by_step() -> dict[str, list[str]]:
    """Map each step URI to the names of the entries in etl/steps/rebuilds.yml that list it."""
    by_step = defaultdict(list)
    for name, steps in (yaml.safe_load(paths.REBUILDS_FILE.read_text()) or {}).items():
        for step in steps:
            by_step[step].append(name)
    return dict(by_step)


@dataclass
class DataStep(Step):
    """
    A step which creates a local Dataset on disk in the data/ folder. You specify it
    by making a Python module or a Jupyter notebook with a matching path in the
    etl/steps/data folder.
    """

    path: str
    dependencies: list[Step]

    def __init__(self, path: str, dependencies: list[Step]) -> None:
        self.path = path
        self.dependencies = dependencies

    def __str__(self) -> str:
        return f"data://{self.path}"

    @property
    def channel(self) -> str:
        return self.path.split("/")[0]

    @property
    def namespace(self) -> str:
        return self.path.split("/")[1]

    @property
    def version(self) -> str:  # ty: ignore[incompatible-property-override]
        # channel / namspace / version / dataset
        return self.path.split("/")[2]

    @property
    def dataset(self) -> str:
        return self.path.split("/")[3]

    def _dataset_index_mtime(self) -> float | None:
        try:
            return os.stat(self._output_dataset._index_file).st_mtime
        except KeyError as e:
            if _uses_old_schema(e):
                return None
            else:
                raise e
        except Exception as e:
            if str(e) == "dataset has not been created yet":
                return None
            else:
                raise e

    def _clean_partial_output(self) -> None:
        """Remove dest_dir if it exists without index.json.

        A directory without index.json indicates a previous run was interrupted
        mid-write (e.g. shutil.rmtree partially failed, or the process was killed
        between mkdir and metadata.save). Reading it as a Dataset would crash, so
        clean it up and let the step re-run from scratch.

        Renames the dir aside before rmtree so the original path disappears
        atomically — avoids leaving the path half-deleted if rmtree itself races
        with another writer (which is what creates this state in the first place).
        """
        if not self._dest_dir.is_dir() or (self._dest_dir / "index.json").exists():
            return

        log.warning(
            "step.cleanup_partial_output",
            step=self.path,
            path=str(self._dest_dir),
        )
        # Unique suffix per attempt so a leftover temp dir from an earlier
        # partial cleanup never collides with the next attempt.
        tmp = self._dest_dir.with_name(f".{self._dest_dir.name}.tmp.{uuid.uuid4().hex}")
        self._dest_dir.rename(tmp)
        shutil.rmtree(tmp, ignore_errors=True)

    def run(self) -> None:
        # make sure the enclosing folder is there
        self._dest_dir.parent.mkdir(parents=True, exist_ok=True)

        # Self-heal partial output from a prior interrupted run before any read,
        # otherwise _dataset_index_mtime below would crash on missing index.json.
        self._clean_partial_output()

        if config.PREFER_DOWNLOAD:
            # if checksums match, download the dataset from the catalog
            success = self._download_dataset_from_catalog()
            if success:
                return

        ds_idex_mtime = self._dataset_index_mtime()

        # Taken before the step runs: a file saved while it runs must leave the step dirty, so the
        # next run picks the edit up (`--watch` would otherwise report it as up to date).
        checksum = self.checksum_input()

        # if INSTANT flag is set, just update the metadata
        if config.INSTANT and self.channel == "garden":
            self._run_instant_metadata(checksum)
            return

        sp = self._search_path
        try:
            if sp.with_suffix(".py").exists() or (sp / "__init__.py").exists():
                if config.DEBUG:
                    self._run_py_isolated()
                else:
                    self._run_py()
            else:
                raise Exception(f"have no idea how to run step: {self.path}")
        except Exception:
            self._clean_partial_output()
            raise

        # was the index file modified? if not then `save` was not called
        # NOTE: we se warnings.warn instead of log.warning because we want this in stderr
        new_ds_index_mtime = self._dataset_index_mtime()
        if new_ds_index_mtime is None or ds_idex_mtime == new_ds_index_mtime:
            warnings.warn(f"Step {self.path} did not call .save() on its output dataset")

        # modify the dataset to remember what inputs were used to build it
        dataset = self._output_dataset
        dataset.metadata.source_checksum = checksum
        dataset.save()

        self.after_run()

    def after_run(self) -> None:
        """Optional post-hook, needs to resave the dataset again."""
        ...

    def is_dirty(self) -> bool:
        if not self.has_existing_data() or any(d.is_dirty() for d in self.dependencies):
            return True

        try:
            found_source_checksum = catalog.Dataset(self._dest_dir.as_posix()).metadata.source_checksum
        except KeyError as e:
            if _uses_old_schema(e):
                return True
            else:
                raise e
        exp_source_checksum = self.checksum_input()

        # if INSTANT is on, we use _instant suffix in a checksum
        if config.INSTANT and found_source_checksum:
            found_source_checksum = found_source_checksum.replace("_instant", "")

        if found_source_checksum != exp_source_checksum:
            return True

        return False

    def has_existing_data(self) -> bool:
        if not (self._dest_dir.is_dir() and (self._dest_dir / "index.json").exists()):
            return False
        # Check that every data file has its .meta.json sidecar — a missing
        # sidecar indicates a previous run crashed mid-save, so treat the
        # output as incomplete and re-run the step.
        for f in self._dest_dir.iterdir():
            if f.suffix in (".feather", ".parquet", ".csv"):
                if not f.with_suffix(".meta.json").exists():
                    log.warning(
                        "corrupt_step_output",
                        step=self.path,
                        data_file=f.name,
                        missing=f.with_suffix(".meta.json").name,
                        msg="Missing .meta.json sidecar — marking step as dirty for re-run",
                    )
                    return False
        return True

    def can_execute(self, archive_ok: bool = True) -> bool:
        sp = self._search_path
        if not archive_ok and "/archive/" in sp.as_posix():
            return False

        return (
            # python script
            sp.with_suffix(".py").exists()
            # folder of scripts with __init__.py
            or (sp / "__init__.py").exists()
        )

    def checksum_input(self) -> str:
        "Return the MD5 of all ingredients for making this step."
        checksums = {
            # the pandas library is so important to the output that we include it in the checksum
            "__pandas__": pd.__version__,
            # if the epoch changes, rebuild everything
            "__etl_epoch__": str(config.ETL_EPOCH),
        }
        # Each entry in etl/steps/rebuilds.yml that lists this step makes it rebuild once
        for name in rebuilds_by_step().get(str(self), []):
            checksums[f"__rebuild__{name}"] = name
        for d in self.dependencies:
            checksums[d.path] = d.checksum_output()

        for f in self._step_files():
            checksums[f] = files.checksum_file(f)

            # if using SUBSET to process just a subset of the data, then add it to its checksum if
            # the file contains it
            if config.SUBSET:
                with open(f) as istream:
                    if "SUBSET" in istream.read():
                        checksums[f] += config.SUBSET

        in_order = [v for _, v in sorted(checksums.items())]
        return hashlib.md5(",".join(in_order).encode("utf8")).hexdigest()

    @property
    def _output_dataset(self) -> catalog.Dataset:
        "If this step is completed, return the MD5 of the output."
        if not self._dest_dir.is_dir():
            raise Exception("dataset has not been created yet")

        return catalog.Dataset(self._dest_dir.as_posix())

    def checksum_output(self) -> str:
        # output checksum is checksum of all ingredients
        return self.checksum_input()

    def _step_files(self) -> list[str]:
        "Return a list of code files defining this step."
        # if dataset is a folder, use all its files
        if self._search_path.is_dir():
            return [p.as_posix() for p in files.walk(self._search_path)]

        # if a dataset is a single file, use [dataset].py and shared* files
        return glob(self._search_path.as_posix() + "*") + glob((self._search_path.parent / "shared*").as_posix())

    @property
    def _search_path(self) -> Path:
        # step might have been moved to an archive folder, try that folder first
        archive_path = paths.STEP_DIR / "archive" / self.path
        if list(archive_path.parent.glob(archive_path.name + "*")):
            return archive_path
        else:
            return paths.STEP_DIR / "data" / self.path

    @property
    def _dest_dir(self) -> Path:
        return paths.DATA_DIR / self.path.lstrip("/")

    def _run_instant_metadata(self, checksum: str) -> None:
        """If INSTANT flag is set, instead of running the whole garden step, just load
        the existing dataset and update its metadata. This is useful for fast-tracking
        metadata changes without having to rerun the whole step.
        """

        meta_path = get_metadata_path(self._dest_dir.as_posix())
        if not meta_path.exists():
            return

        # This edits the dataset's JSON files in place, so give any that are hardlinked to another checkout
        # (`DATA_CLONE=hardlink make setup.worktree`) a copy of their own first.
        _unshare_hardlinked_files(self._dest_dir, "*.json")

        ds = catalog.Dataset(self._dest_dir.as_posix())

        # Read metadata before
        table_meta_before = _load_tables_metadata(ds)

        # Save dataset, but use _instant suffix in the checksum to make sure we
        # trigger fresh run when not using INSTANT
        ds.update_metadata(meta_path)

        # Also load the override metadata file if it exists (similar to create_dataset in helpers.py)
        meta_override_path = meta_path.with_suffix(".override.yml")
        if meta_override_path.exists():
            ds.update_metadata(meta_override_path)

        ds.metadata.source_checksum = checksum + "_instant"
        ds.save()

        # Read metadata after
        table_meta_after = _load_tables_metadata(ds)

        INSTANT_METADATA_DIFF[ds.m.short_name] = defaultdict(list)

        for table_name in ds.table_names:
            # Find variables with metadata changes
            for var_name in table_meta_before[table_name]["fields"]:
                if (
                    table_meta_before[table_name]["fields"][var_name]
                    != table_meta_after[table_name]["fields"][var_name]
                ):
                    log.info("instant.update", table_name=table_name, var_name=var_name)
                    # Add the variable to a global variable so that we can only rerun changed
                    # variables in the grapher step
                    INSTANT_METADATA_DIFF[ds.m.short_name][table_name].append(var_name)

    def _run_py_isolated(self) -> None:
        """
        Import the Python module for this step and call run() on it. This method
        does not have overhead from forking an extra process like _run_py and
        should be used with caution.
        """
        # path can be either in a module with __init__.py or a single .py file
        module_dir = self._search_path if self._search_path.is_dir() else self._search_path.parent

        with isolated_env(module_dir):
            step_module = import_module(self._search_path.relative_to(paths.BASE_DIR).as_posix().replace("/", "."))
            run_module_run(step_module, self._dest_dir.as_posix())

    def _run_py(self) -> None:
        """
        Import the Python module for this step and call run() on it.

        Uses os.fork() to avoid the ~3-5s overhead of spawning a new Python
        process via subprocess for every step. The forked child inherits all
        already-imported modules, runs the step, and exits — so any memory
        leaked by feather serialisation dies with the child process.

        Works on both Linux and macOS (both provide os.fork()). Falls back to
        subprocess only on platforms where fork() is unavailable (Windows) or
        when IPDB debugging is enabled (debugger needs a proper subprocess).
        """
        if hasattr(os, "fork") and not config.IPDB_ENABLED:
            self._run_py_fork()
        else:
            self._run_py_subprocess()

    def _child_failure_message(self, traceback_path: Path, exit_code: int) -> str:
        """Describe a failed child: the traceback it left behind, if it got that far, and the step."""
        try:
            child_traceback = traceback_path.read_text().rstrip() + "\n"
        except OSError:
            child_traceback = ""
        return f"{child_traceback}Step {self} failed with exit code {exit_code}"

    def _run_py_fork(self) -> None:
        """Run the step in a forked child process (Linux only)."""
        import resource
        import tempfile
        import traceback

        # Apply the same virtual-memory limit that prlimit would enforce
        if sys.platform == "linux":
            try:
                resource.setrlimit(
                    resource.RLIMIT_AS, (config.MAX_VIRTUAL_MEMORY_LINUX, config.MAX_VIRTUAL_MEMORY_LINUX)
                )
            except ValueError:
                pass  # not all systems support RLIMIT_AS

        # Somewhere for the child to leave its traceback; see the child branch below. Created here
        # so the name is unique per run and both processes know it.
        traceback_fd, traceback_file = tempfile.mkstemp(prefix="etl-step-traceback-", suffix=".txt")
        os.close(traceback_fd)
        traceback_path = Path(traceback_file)

        # Flush before forking to prevent the child from inheriting (and
        # potentially re-flushing) buffered output from the parent, which
        # causes duplicate "--- Starting / Finished" lines in CI logs.
        sys.stdout.flush()
        sys.stderr.flush()

        pid = os.fork()
        if pid == 0:
            # ---------- child process ----------
            try:
                # Don't close inherited descriptors: that never affects the parent's copies, and the
                # pooled clients still holding them would fail. Those clients reset in the child
                # instead (`etl.http.make_session`, and the catalog clients at the top of this module).
                config.enable_structlog_filtering()
                step_type, path = str(self).split("://", 1)
                step_type = step_type.replace("-private", "")
                step_path = paths.STEP_DIR / step_type / path
                module_dir = step_path if step_path.is_dir() else step_path.parent
                if module_dir.as_posix() not in sys.path:
                    sys.path.append(module_dir.as_posix())

                module_path = path.replace("/", ".")
                import_path = f"{paths.BASE_PACKAGE}.steps.{step_type}.{module_path}"
                step_module = import_module(import_path)
                run_module_run(step_module, self._dest_dir.as_posix())
                os._exit(0)
            except BaseException:
                # Hand the traceback to the parent through a file rather than writing it to the
                # stdout this child shares with its siblings. A traceback easily exceeds PIPE_BUF,
                # above which a write is neither atomic nor guaranteed to complete in one call, so
                # concurrent children would interleave into an unreadable mix. The parent puts it in
                # StepFailedError's message, and the runners print one failure at a time, labelled
                # with the step it belongs to.
                try:
                    traceback_path.write_text(traceback.format_exc())
                except OSError:
                    # Last resort, interleaved or not: never lose the traceback.
                    traceback.print_exc()
                os._exit(1)
        else:
            # ---------- parent process ----------
            try:
                _, status = os.waitpid(pid, 0)
                if os.WIFEXITED(status):
                    exit_code = os.WEXITSTATUS(status)
                    if exit_code != 0:
                        raise StepFailedError(self._child_failure_message(traceback_path, exit_code))
                elif os.WIFSIGNALED(status):
                    sig = os.WTERMSIG(status)
                    raise Exception(f"Step {self} was killed by signal {sig}")
            finally:
                traceback_path.unlink(missing_ok=True)

    def _run_py_subprocess(self) -> None:
        """Run the step in a new subprocess (fallback for non-Linux or debug mode)."""
        args = []

        if sys.platform == "linux":
            args.extend(["prlimit", f"--as={config.MAX_VIRTUAL_MEMORY_LINUX}"])

        args.extend(["uv", "run", "etl", "d", "run-python-step"])

        if config.IPDB_ENABLED:
            args.append("--ipdb")

        args.extend(
            [
                str(self),
                self._dest_dir.as_posix(),
            ]
        )

        # Add uv to the path, it causes problems in Buildkite
        env = os.environ.copy()
        env["PATH"] = os.path.expanduser("~/.cargo/bin") + ":" + env["PATH"]

        try:
            subprocess.check_call(args, env=env)
        except subprocess.CalledProcessError as e:
            raise StepFailedError(f"Step {self} failed with exit code {e.returncode} (traceback above)") from e

    def _download_dataset_from_catalog(self) -> bool:
        """Download the dataset from the catalog if the checksums match. Return True if successful."""
        url = f"{DEFAULT_CATALOG_URL}{self.path}/index.json"
        resp = requests.get(url, verify=TLS_VERIFY)
        if not resp.ok:
            return False

        ds_meta = resp.json()

        # checksums don't match, return False
        if self.checksum_output() != ds_meta["source_checksum"]:
            return False

        # the step was made private after the catalog was published, so it has to be built to be marked as private
        if not self.is_public and ds_meta.get("is_public", True):
            return False

        r2 = s3_utils.connect_r2_cached()

        # Private datasets have their data files in a separate private bucket
        bucket = config.R2_BUCKET if self.is_public else config.R2_BUCKET_PRIVATE

        # Get available formats of a dataset
        s3_files = s3_utils.list_s3_objects(f"s3://{bucket}/{self.path}/", client=s3_utils.connect_r2_cached())
        available_formats = {f.split(".")[-1] for f in s3_files} - {"json"}

        # if one of the format is in DEFAULT_FORMATS, download it
        if set(available_formats) & set(DEFAULT_FORMATS):
            download_formats = DEFAULT_FORMATS
        # otherwise download all available formats
        # NOTE: explorers only publish .csv format which might not be in DEFAULT_FORMATS
        else:
            download_formats = available_formats

        include = [".meta.json"] + [f".{format}" for format in download_formats]

        s3_utils.download_s3_folder(
            f"s3://{bucket}/{self.path}/",
            self._dest_dir,
            client=r2,
            include=include,
            exclude=["index.json"],
            delete=True,
        )

        # Fallback: for private datasets, .meta.json may only exist in the public
        # bucket (before the catalog is re-published with duplicated metadata).
        # TODO: Remove this fallback once the catalog has been fully re-synced.
        if not self.is_public:
            for f in self._dest_dir.iterdir():
                if f.suffix in (".feather", ".parquet", ".csv") and not f.with_suffix(".meta.json").exists():
                    s3_utils.download_s3_folder(
                        f"s3://{config.R2_BUCKET}/{self.path}/",
                        self._dest_dir,
                        client=r2,
                        include=[".meta.json"],
                        delete=False,
                    )
                    break

        """download files over HTTPS, the problem is that we don't have a list of tables to download
        in index.json

        from owid.datautils.web import download_file_from_url

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            futures = []

            for fname in ("cherry_blossom.feather", "cherry_blossom.meta.json"):
                futures.append(
                    executor.submit(
                        download_file_from_url,
                        f"{DEFAULT_CATALOG_URL}/{self.path}/{fname}",
                        f"{self._dest_dir}/{fname}",
                    )
                )
        """

        # save index.json file after successful download (as a new file, so that an index.json hardlinked to
        # another checkout by `DATA_CLONE=hardlink make setup.worktree` is left untouched)
        (self._dest_dir / "index.json").unlink(missing_ok=True)
        with open(self._dest_dir / "index.json", "w") as ostream:
            json.dump(ds_meta, ostream)

        log.info(f"Downloaded {self.path} from catalog")

        return True


@dataclass
class SnapshotStep(Step):
    path: str
    dependencies = []

    def __init__(self, path: str) -> None:
        self.path = path

    def __str__(self) -> str:
        return f"snapshot://{self.path}"

    def can_execute(self, archive_ok: bool = True) -> bool:
        try:
            Snapshot(self.path)
            return True

        except Exception:
            return False

    def run(self) -> None:
        snap = Snapshot(self.path)
        snap.pull(force=True, retries=3)

    def is_dirty(self) -> bool:
        snap = Snapshot(self.path)
        return snap.is_dirty()

    def has_existing_data(self) -> bool:
        return True

    def checksum_output(self) -> str:
        return files.checksum_file(self._dvc_path)

    @property
    def _dvc_path(self) -> str:
        return f"{paths.SNAPSHOTS_DIR}/{self.path}.dvc"

    @property
    def _path(self) -> str:
        return f"{paths.DATA_DIR}/snapshots/{self.path}"

    @property
    def version(self) -> str:  # ty: ignore[incompatible-property-override]
        # namspace / version / filename
        return self.path.split("/")[1]


class SnapshotStepPrivate(SnapshotStep):
    def __str__(self) -> str:
        return f"snapshot-private://{self.path}"

    def run(self) -> None:
        snap = Snapshot(self.path)
        assert snap.metadata.is_public is False
        snap.pull(force=True)


class GrapherStep(Step):
    """
    A step which ingests data from grapher channel into a local mysql database.

    If the dataset with the same short name already exists, it will be updated.
    All variables and sources related to the dataset
    """

    path: str
    data_step: DataStep
    dependencies: list[Step]

    def __init__(self, path: str, dependencies: list[Step]) -> None:
        # GrapherStep should have exactly one DataStep dependency
        assert len(dependencies) == 1
        assert path == dependencies[0].path
        assert isinstance(dependencies[0], DataStep)
        self.dependencies = dependencies
        self.path = path
        self.data_step = dependencies[0]

    def __str__(self) -> str:
        return f"grapher://{self.path}"

    @property
    def version(self) -> str:  # ty: ignore[incompatible-property-override]
        # channel / namspace / version / dataset
        return self.path.split("/")[2]

    @property
    def dataset(self) -> catalog.Dataset:
        """Grapher dataset we are upserting."""
        return self.data_step._output_dataset

    def is_dirty(self) -> bool:
        import etl.grapher.to_db as db

        if self.data_step.is_dirty():
            return True

        # dataset exists, but it is possible that we haven't inserted everything into DB
        dataset = self.dataset
        return db.fetch_db_checksum(dataset) != self.checksum_input()

    def run(self) -> None:
        import etl.grapher.to_db as db

        if "DATA_API_ENV" not in os.environ:
            warnings.warn(f"DATA_API_ENV not set, using '{config.DATA_API_ENV}'")

        # save dataset to grapher DB
        dataset = self.dataset

        dataset.metadata = gh._adapt_dataset_metadata_for_grapher(dataset.metadata)

        engine = get_engine()
        admin_api = AdminAPI(OWID_ENV)

        assert dataset.metadata.namespace
        dataset_upsert_results = db.upsert_dataset(
            engine,
            dataset,
            dataset.metadata.namespace,
        )

        # We sometimes get a warning, but it's unclear where it is coming from
        # Passing a BlockManager to Table is deprecated and will raise in a future version. Use public APIs instead.
        warnings.filterwarnings("ignore", category=DeprecationWarning)

        catalog_paths = []

        # Before upserting, record what production has for indicators that charts pin entities of
        pins_check = UpsertPinsCheck(engine, dataset_upsert_results.dataset_id)
        pins_check.prepare()

        with ThreadPoolExecutor(max_workers=config.GRAPHER_INSERT_WORKERS) as thread_pool:
            futures = []
            verbose = True
            i = 0

            # Get checksums for all variables in a dataset
            preloaded_checksums = db.load_dataset_variables(dataset_upsert_results.dataset_id, engine)

            # NOTE: multiple tables will be saved under a single dataset, this could cause problems if someone
            # is fetching the whole dataset from data-api as they would receive all tables merged in a single
            # table. This won't be a problem after we introduce the concept of "tables"
            for table in tqdm(dataset):
                assert not table.empty, f"table {table.metadata.short_name} is empty"

                # if SUBSET is set, only upsert matching variables
                if config.SUBSET:
                    cols_regex = config.SUBSET
                # if INSTANT is set, only upsert variables with changed metadata
                elif config.INSTANT:
                    dataset_name = dataset.m.short_name
                    table_name = table.metadata.short_name

                    # dataset wasn't run with instant, rerun it
                    if dataset_name not in INSTANT_METADATA_DIFF:
                        cols_regex = None
                    else:
                        instant_variables = INSTANT_METADATA_DIFF[dataset_name].get(table_name)
                        if not instant_variables:
                            # no changes in table, skip it
                            continue
                        else:
                            cols_regex = "|".join(instant_variables)
                else:
                    cols_regex = None

                if cols_regex:
                    cols = table.filter(regex=cols_regex).columns.tolist()
                    if not cols:
                        continue
                    cols += [c for c in table.columns if c in {"year", "date", "country"} and c not in cols]
                    table = table.loc[:, cols]

                table = gh._adapt_table_for_grapher(table, engine)

                # Validation
                db.check_table(table)

                # Upsert origins
                with Session(engine, expire_on_commit=False) as session:
                    db_origins = db.upsert_origins(session, table)

                for t in gh._yield_wide_table(table, na_action="drop"):
                    i += 1
                    assert len(t.columns) == 1
                    catalog_path = f"{self.path}/{table.metadata.short_name}#{t.columns[0]}"
                    catalog_paths.append(catalog_path)
                    pins_check.add(catalog_path, t)

                    # stop logging to stop cluttering logs
                    if i > 20 and verbose:
                        verbose = False
                        log.info("showing only the first 20 logs")

                    # generate table with entity_id, year and value for every column
                    futures.append(
                        thread_pool.submit(
                            db.upsert_table,
                            engine,
                            admin_api,
                            t,
                            dataset_upsert_results,
                            catalog_path=catalog_path,
                            dimensions=(t.iloc[:, 0].metadata.additional_info or {}).get("dimensions"),
                            checksums=preloaded_checksums.get(catalog_path, {}),
                            db_origins=[db_origins[origin] for origin in t.iloc[:, 0].origins],
                            verbose=verbose,
                        )
                    )

            # wait for all tables to be inserted
            [future.result() for future in as_completed(futures)]

        # Fail if the upsert removed entities that charts pin (the dataset checksum stays unset, so the step reruns)
        pins_check.run()

        # If INSTANT flag is set, don't clean ghost variables, but update the checksum (with _instant suffix)
        if INSTANT_METADATA_DIFF:
            db.set_dataset_checksum_and_editedAt(dataset_upsert_results.dataset_id, self.checksum_input())

        # If filtering is on, don't set checksum. Allow the next ETL run to set it
        elif config.SUBSET:
            pass

        # Otherwise, clean up ghost resources and set checksum
        else:
            # cleaning up ghost resources could be unsuccessful if someone renamed short_name of a variable
            # and remapped it in chart-sync. In that case, we cannot delete old variables because they are still
            # needed for remapping. However, we can delete it on next ETL run
            success = self._delete_ghost_variables(admin_api, preloaded_checksums, catalog_paths)

            # set checksum and updatedAt timestamps after all data got inserted
            if success:
                checksum = self.checksum_input()
            # if cleanup was not successful, don't set checksum and let ETL rerun it on its next try
            else:
                checksum = "to_be_rerun"

            db.set_dataset_checksum_and_editedAt(dataset_upsert_results.dataset_id, checksum)

    def checksum_input(self) -> str:
        return self.data_step.checksum_input()

    def checksum_output(self) -> str:
        """Checksum of a grapher step is the same as checksum of the underyling data://grapher step."""
        return self.data_step.checksum_input()

    @staticmethod
    def _delete_ghost_variables(
        admin_api: AdminAPI,
        preloaded_checksums: dict,
        catalog_paths: list[str],
    ) -> bool:
        """
        Remove the dataset's variables that this run didn't upsert.

        NOTE: we can't just remove all dataset variables before starting this step because
        there could be charts that use them and we can't remove and recreate with a new ID

        `preloaded_checksums` was read before the upserts, so it holds exactly the variables
        that already existed; anything created during this run isn't in it and can't be
        mistaken for a ghost.

        Return True if cleanup was successful, False otherwise.
        """
        import etl.grapher.to_db as db

        upserted = set(catalog_paths)
        ghost_variable_ids = [row["id"] for path, row in preloaded_checksums.items() if path not in upserted]

        # Try to delete them, but make sure to raise an error if they are used in any chart
        success = db.delete_ghost_variables(admin_api, ghost_variable_ids)

        # TODO: cleanup origins that are not used by any variable. We can do it in batch
        return success


# Key under an export/viz output's `additional_info` that records where it was last published.
PUBLISHED_TO = "published_to"


def _this_machine_or(name: str) -> str:
    """`name` as a publish target, with every name of this machine's own environment written the same way.

    A staging server is cloned from staging-site-master, build outputs and database included, and then
    targets itself by its own hostname. Recording that hostname would make every output inherited from
    master look unpublished on the clone, although the cloned database holds what master published.
    """
    if name in ("localhost", "127.0.0.1", socket.gethostname()):
        return "this-machine"
    return name


class ExportStep(DataStep):
    """
    A step which ships files to a shared, environment-less destination, e.g. committing to a
    GitHub repository or uploading to R2. Its recipe lives in `etl/steps/export/<channel>/...`.

    Runs with `--export`, which grants the write (`config.EXPORT_ENABLED`); named without it, the
    step builds its files locally and skips the upload, see `publishes`.
    """

    path: str
    dependencies: list[Step]
    # Step type: the URI scheme and the folder under `etl/steps/`.
    step_type = "export"

    def __init__(self, path: str, dependencies: list[Step]) -> None:
        self.dependencies = dependencies
        self.path = path

    def __str__(self) -> str:
        return f"{self.step_type}://{self.path}"

    def can_execute(self, archive_ok: bool = True) -> bool:
        sp = self._search_path
        if not archive_ok and "/archive/" in sp.as_posix():
            return False

        return super().can_execute(archive_ok=archive_ok)

    def run(self) -> None:
        # make sure the enclosing folder is there
        self._dest_dir.parent.mkdir(parents=True, exist_ok=True)

        # An output folder without index.json (an interrupted run, or a file dropped there by
        # something else) would make create_dataset refuse to run; start from scratch instead.
        self._clean_partial_output()

        from etl.helpers import create_dataset

        # Create folder for the dataset, the step can save files there
        ds = create_dataset(self._dest_dir, tables=[])

        # Taken before the recipe runs, for the same reason as in DataStep.run.
        checksum = self.checksum_input()

        self._run_recipe()

        if self._writes_own_inputs:
            # The recipe rewrote files that count as its own inputs; a checksum taken before it ran
            # would leave the step dirty after every change to them.
            checksum = self.checksum_input()

        if not self.publishes:
            # Leave the checksum unrecorded, so that the next run with the flag rebuilds and publishes.
            log.warning(
                "step.built_locally_only",
                step=str(self),
                hint=f"pass {self.permission_flag} to publish; the step stays dirty until then",
            )
            return

        self._publish()

        # save checksum (only update index.json, don't call ds.save() which iterates
        # table_names and would pick up custom JSON files written by the step)
        ds.metadata.source_checksum = checksum
        if self._publish_target is not None:
            ds.metadata.additional_info = {**(ds.metadata.additional_info or {}), PUBLISHED_TO: self._publish_target}
        ds.metadata.save(ds._index_file)

    def is_dirty(self) -> bool:
        if super().is_dirty():
            return True
        if not self.publishes or self._publish_target is None:
            return False
        # The checksum says the step is built, but a run aimed at another environment (STAGING=1 after a
        # local publish, another branch's staging server) still has to write there.
        recorded = (self._output_dataset.metadata.additional_info or {}).get(PUBLISHED_TO)
        # An output recorded before targets were tracked counts as current: treating it as stale would
        # republish every step on the first production build, overwriting admin edits made since.
        return recorded is not None and recorded != self._publish_target

    # The etlr flag that grants this step's write.
    permission_flag = "--export"

    @property
    def _publish_target(self) -> str | None:
        """The environment this run writes to, for steps whose destination depends on it; None when it
        doesn't. `export://` destinations (GitHub, public R2) are the same from every environment."""
        return None

    @property
    def _writes_own_inputs(self) -> bool:
        """Whether the recipe writes files next to itself, where `_step_files` counts them as inputs."""
        return False

    @property
    def publishes(self) -> bool:
        """Whether this run may write to the step's destination. Off, the recipe still runs (the steps
        check the same `config` switch before uploading), but nothing leaves the machine."""
        return config.EXPORT_ENABLED

    def _publish(self) -> None:
        """Ship what the recipe wrote, for step types whose destination the framework owns.

        A no-op for `export://` steps: they write to destinations of their own choosing (a GitHub
        repo, a public R2 path) from inside the recipe, which is why they exist as a separate step
        type at all.
        """

    def _run_recipe(self) -> None:
        if config.DEBUG:
            DataStep._run_py_isolated(self)  # ty: ignore
        else:
            DataStep._run_py(self)  # ty: ignore

    def checksum_output(self) -> str:
        # output checksum is checksum of all ingredients
        return self.checksum_input()

    @property
    def _search_path(self) -> Path:
        return paths.STEP_DIR / self.step_type / self.path

    @property
    def _dest_dir(self) -> Path:
        return paths.EXPORT_DIR / self.path.lstrip("/")


class VizStep(ExportStep):
    """
    A step which produces a visualization. Its channel says which kind:

    - `viz://chart/...`: a chart or an MDIM (a chart is an MDIM with `dimensions: []`), upserted to the grapher DB.
    - `viz://static/...`: a static image (PNG/SVG), written next to the recipe.
    - `viz://bespoke/...`: a bespoke interactive visualization, whose data feed is uploaded to R2.

    Recipes live in `etl/steps/viz/<channel>/...`; local outputs go to `viz/<channel>/...`. Every viz
    step runs under `--grapher`, which grants the write (`config.GRAPHER_ENABLED`); named without it,
    the step builds its output locally (the chart config under `viz/`, the bespoke feed) and skips
    the upsert or upload, see `etl.command.construct_subdag`. Static steps only write local files,
    so they publish regardless. A bespoke step's own upload is the framework's job (`_publish`), so
    its feed lands in the R2 path of the environment being built, like every other output.
    """

    step_type = "viz"
    permission_flag = "--grapher"

    @property
    def publishes(self) -> bool:
        return config.GRAPHER_ENABLED or self.channel == "static"

    @property
    def _publish_target(self) -> str | None:
        if self.channel == "chart":
            return f"{_this_machine_or(config.DB_HOST)}:{config.DB_PORT}/{config.DB_NAME}"
        if self.channel == "bespoke":
            # The feed's R2 folder, see `etl.viz.bespoke.feed_location`.
            return _this_machine_or(config.DATA_API_ENV)
        return None

    @property
    def _writes_own_inputs(self) -> bool:
        # Static steps save their images next to the recipe (`PathFinder.export_fig`).
        return self.channel == "static"

    def _publish(self) -> None:
        """Sync a bespoke feed to the environment's R2 path.

        Chart steps publish from inside their recipe (`chart.save()` upserts to the
        grapher DB) and static steps only ever write local files. A bespoke step just writes JSON
        into its output folder, and the framework ships it -- see `etl.viz.bespoke`.
        """
        if self.channel != "bespoke":
            return

        from etl.viz.bespoke import sync_feed

        sync_feed(self.path, self._dest_dir)

    def can_execute(self, archive_ok: bool = True) -> bool:
        return super().can_execute(archive_ok=archive_ok) or self._is_chart_yaml_only()

    def _run_recipe(self) -> None:
        sp = self._search_path
        if sp.with_suffix(".py").exists() or (sp / "__init__.py").exists():
            super()._run_recipe()
        elif self._is_chart_yaml_only():
            # YAML-only chart/MDIM: no .py, just a .config.yml. Run the default
            # boilerplate (load_config → create_chart → save).
            self._run_chart_yaml_only(sp)

    def _is_chart_yaml_only(self) -> bool:
        """True if this is a `viz://chart/...` step backed only by a `.config.yml`."""
        if self.channel != "chart":
            return False
        return self._search_path.with_suffix(".config.yml").exists()

    def _run_chart_yaml_only(self, search_path: Path) -> None:
        from etl.helpers import PathFinder

        # Synthesise the `.py` path PathFinder expects; the file doesn't need to exist,
        # PathFinder only parses namespace/version/short_name out of the path components.
        paths_ = PathFinder(str(search_path.with_suffix(".py")))
        chart = paths_.create_chart(config=paths_.load_config())
        chart.save()

    @property
    def _dest_dir(self) -> Path:
        return paths.VIZ_DIR / self.path.lstrip("/")


@dataclass
class GithubStep(Step):
    """
    Shallow-clone a git repo and ensure that the most recent version of the repo is available.
    This has the effect of triggering a rebuild each time the repo gets new commits.
    """

    path: str
    gh_repo: git_helpers.GithubRepo = field(repr=False)
    version: str = "latest"
    dependencies = []

    def __init__(self, path: str) -> None:
        self.path = path
        try:
            org, repo = path.split("/")
        except ValueError:
            raise Exception("github step is not in the form github://<org>/<repo>")

        self.gh_repo = git_helpers.GithubRepo(org, repo)

    def __str__(self) -> str:
        return f"github://{self.path}"

    def is_dirty(self) -> bool:
        # always poll the git repo
        return not self.gh_repo.is_up_to_date()

    def run(self) -> None:
        # either clone the repo, or update it
        self.gh_repo.ensure_cloned()

    def checksum_output(self) -> str:
        return self.gh_repo.latest_sha


def get_etag(url: str) -> str:
    resp = requests.head(url, verify=TLS_VERIFY)
    resp.raise_for_status()
    return cast(str, resp.headers["ETag"])


class ETagStep(Step):
    """
    An empty step that represents a dependency on the ETag of a URL.
    """

    path: str
    version: str = "latest"
    dependencies = []

    def __init__(self, path: str) -> None:
        self.path = path

    def __str__(self) -> str:
        return f"etag://{self.path}"

    def is_dirty(self) -> bool:
        return False

    def run(self) -> None:
        # nothing is done for this step
        pass

    def checksum_output(self) -> str:
        return get_etag(f"https://{self.path}")


class PrivateMixin:
    def after_run(self) -> None:
        """Make dataset private"""
        ds = catalog.Dataset(self._dest_dir.as_posix())  # ty: ignore
        ds.metadata.is_public = False
        ds.save()


class DataStepPrivate(PrivateMixin, DataStep):
    is_public = False

    def is_dirty(self) -> bool:
        # Switching a step from data:// to data-private:// doesn't change its checksum, so without this check it would
        # never be rebuilt, and would stay published as public.
        return super().is_dirty() or self._output_dataset.metadata.is_public

    def __str__(self) -> str:
        return f"data-private://{self.path}"


def select_dirty_steps(steps: list[Step], workers: int = 1) -> list[Step]:
    """Select dirty steps using threadpool."""
    # Dynamically add cached versions of `is_dirty` and `checksum_output` to all steps, so that they're computed
    # only here, once per step. This is a bit hacky, but it's the easiest way to cache them without affecting the
    # rest. Without the checksum cache, every step recomputes the checksums of its whole upstream tree, so a shared
    # upstream (population, regions) is hashed again for each step that depends on it.
    cache = files.RuntimeCache()
    for s in steps:
        _add_is_dirty_cached(s, cache)

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            steps_dirty = executor.map(_step_is_dirty, steps)  # ty: ignore
            steps_selected = [s for s, is_dirty in zip(steps, steps_dirty) if is_dirty]
    finally:
        cache.clear()
        # Running a step can change its own inputs (see `ExportStep._writes_own_inputs`), so checksums taken while
        # the steps run must not come from this cache.
        for s in steps:
            _remove_checksum_output_cache(s)

    return steps_selected


def _step_is_dirty(s: Step) -> bool:
    return s.is_dirty()


def _cached_is_dirty(step: Step, cache: files.RuntimeCache) -> bool:
    key = str(step)
    if key not in cache:
        # _is_dirty is a dynamically added copy of the original is_dirty method (see _add_is_dirty_cached)
        cache.add(key, step._is_dirty())  # ty: ignore[missing-attribute]
    return cache[key]  # ty: ignore[invalid-explicit-return]


def _cached_checksum_output(step: Step, cache: files.RuntimeCache) -> str:
    key = f"checksum_output:{step}"
    if key not in cache:
        # _checksum_output is a dynamically added copy of the original method (see _add_is_dirty_cached)
        cache.add(key, step._checksum_output())  # ty: ignore[missing-attribute]
    return cache[key]


def _add_is_dirty_cached(s: Step, cache: files.RuntimeCache) -> None:
    """Save copies of `is_dirty` and `checksum_output` and replace them with cached versions."""
    # Intentional monkey-patching: save original method and replace with cached version
    s._is_dirty = s.is_dirty  # ty: ignore[missing-attribute]
    s._cache = cache  # ty: ignore[missing-attribute]
    s.is_dirty = partial(_cached_is_dirty, s, cache)  # ty: ignore[invalid-assignment]
    s._checksum_output = s.checksum_output  # ty: ignore[missing-attribute]
    s.checksum_output = partial(_cached_checksum_output, s, cache)  # ty: ignore[invalid-assignment]
    for dep in getattr(s, "dependencies", []):
        _add_is_dirty_cached(dep, cache)


def _remove_checksum_output_cache(s: Step) -> None:
    """Restore the original `checksum_output` that `_add_is_dirty_cached` replaced."""
    if "_checksum_output" in vars(s):
        s.checksum_output = s._checksum_output  # ty: ignore[invalid-assignment, missing-attribute]
        del s._checksum_output  # ty: ignore[missing-attribute]
    for dep in getattr(s, "dependencies", []):
        _remove_checksum_output_cache(dep)


def _uses_old_schema(e: KeyError) -> bool:
    """Origins without `title` use old schema before rename. This can be removed once
    we recompute all datasets."""
    return e.args[0] == "title"


@contextmanager
def isolated_env(
    working_dir: Path,
    keep_modules: str = r"openpyxl|pyarrow|lxml|PIL|pydantic|sqlalchemy|sqlmodel|pandas|frictionless|numpy|pyproj|geopandas|google|plotly|shapely|h5py",
) -> Generator[None, None, None]:
    """Add given directory to pythonpath, run code in context, and
    then remove from pythonpath and unimport modules imported in context.

    Note that unimporting modules means they'll have to be imported again, but
    it has minimal impact on performance (ms).

    :param keep_modules: regex of modules to keep imported
    """
    # Remember original sys.path and modules
    original_path = sys.path.copy()
    imported_modules = set(sys.modules.keys())

    # Create a temporary module registry for this context
    context_modules: dict[str, ModuleType] = {}

    try:
        # Insert working_dir at the beginning to give it highest priority
        # This ensures this process's modules take precedence
        sys.path.insert(0, working_dir.as_posix())

        # Monkey-patch __import__ to handle relative imports more safely
        original_import = __builtins__["__import__"]

        def safe_import(name, globals=None, locals=None, fromlist=(), level=0):
            # For relative imports or modules that might exist in working_dir,
            # check working_dir first
            if level == 0 and globals and hasattr(globals.get("__spec__"), "submodule_search_locations"):
                # Try to load from working_dir first for potential conflicts
                module_path = working_dir / f"{name}.py"
                if module_path.exists() and name not in context_modules:
                    spec = importlib.util.spec_from_file_location(name, module_path)
                    if spec and spec.loader:
                        module = importlib.util.module_from_spec(spec)
                        context_modules[name] = module
                        sys.modules[name] = module
                        spec.loader.exec_module(module)
                        return module

            return original_import(name, globals, locals, fromlist, level)

        __builtins__["__import__"] = safe_import

        yield

    finally:
        # Restore original import function
        __builtins__["__import__"] = original_import

        # Restore original sys.path
        sys.path[:] = original_path

        # Unimport modules imported during execution unless they match `keep_modules`
        for module_name in set(sys.modules.keys()) - imported_modules:
            if not re.search(keep_modules, module_name):
                sys.modules.pop(module_name, None)

        # Clean up context modules
        for module_name in context_modules:
            sys.modules.pop(module_name, None)


def _load_tables_metadata(ds: catalog.Dataset) -> dict[str, dict[str, Any]]:
    """Load metadata for all tables in a dataset."""
    table_meta = {}
    for table_name in ds.table_names:
        with open(Path(ds.path) / f"{table_name}.meta.json") as f:
            table_meta[table_name] = json.load(f)
    return table_meta
