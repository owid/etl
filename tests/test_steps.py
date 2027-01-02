#
#  test_steps.py
#

"""
Test that the different step types work as expected.
"""

import json
import random
import shutil
import socket
import string
import sys
import tempfile
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
import pytest
import requests
import yaml
from owid.catalog import Dataset

from etl import paths
from etl.dag_helpers import load_dag
from etl.steps import (
    DataStep,
    DataStepPrivate,
    SnapshotStep,
    Step,
    StepFailedError,
    _unshare_hardlinked_files,
    filter_to_subgraph,
    get_etag,
    isolated_env,
    select_dirty_steps,
    to_dependency_order,
)


def _create_mock_py_file(step_name: str) -> None:
    py_file = paths.STEP_DIR / "data" / f"{step_name}.py"
    assert not py_file.exists()
    with open(str(py_file), "w") as ostream:
        print(
            """
from owid.catalog import Dataset
def run(dest_dir):
    ds = Dataset.create_empty(dest_dir)
    ds.metadata.short_name = "test"
    ds.metadata.namespace = "test_ns"
    ds.save()
            """,
            file=ostream,
        )


def test_data_step():
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        DataStep(step_name, []).run()
        Dataset((paths.DATA_DIR / step_name).as_posix())


def test_data_step_edited_while_running_stays_dirty():
    # The recorded checksum is of the inputs the step was built from. A file saved mid-run must
    # leave the step dirty, or `etlr --watch` reports that edit as up to date and never builds it.
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        step = DataStep(step_name, [])
        py_file = paths.STEP_DIR / "data" / f"{step_name}.py"
        run_py = DataStep._run_py

        def run_then_edit(self: DataStep) -> None:
            run_py(self)
            with open(py_file, "a") as ostream:
                ostream.write("# edited while the step was running\n")

        # DEBUG off, so the step goes through _run_py whatever the local .env says.
        with patch.object(DataStep, "_run_py", run_then_edit), patch("etl.config.DEBUG", False):
            step.run()
        assert step.is_dirty()

        # The next run builds from the edited file and comes out clean.
        step.run()
        assert not step.is_dirty()


def test_static_viz_step_writing_its_image_comes_out_clean():
    # A static step saves its image next to its recipe, where the image counts as one of its inputs.
    # A changed image must not leave the step dirty, or every redraw costs a second run.
    from etl.steps import VizStep

    namespace = "".join(random.choice(string.ascii_lowercase) for i in range(10))
    step_dir = paths.STEP_DIR / "viz" / "static" / namespace / "latest"
    step = VizStep(f"static/{namespace}/latest/chart", dependencies=[])
    try:
        step_dir.mkdir(parents=True)
        (step_dir / "chart.py").write_text(
            "import uuid\nfrom pathlib import Path\n\n"
            "def run() -> None:\n"
            "    (Path(__file__).parent / 'chart.svg').write_text(uuid.uuid4().hex)\n"
        )
        with patch("etl.config.DEBUG", False):
            step.run()
        assert (step_dir / "chart.svg").exists()
        assert not step.is_dirty()
    finally:
        shutil.rmtree(paths.STEP_DIR / "viz" / "static" / namespace, ignore_errors=True)
        shutil.rmtree(paths.VIZ_DIR / "static" / namespace, ignore_errors=True)


def test_viz_step_publishes_again_to_a_new_target(monkeypatch):
    # A chart published to one database has to be written again when the next run targets another
    # (STAGING=1 after a local publish), even though nothing in the repo changed.
    from etl import config
    from etl.steps import VizStep

    namespace = "".join(random.choice(string.ascii_lowercase) for i in range(10))
    step_dir = paths.STEP_DIR / "viz" / "chart" / namespace / "latest"
    step = VizStep(f"chart/{namespace}/latest/chart", dependencies=[])
    monkeypatch.setattr(config, "DEBUG", False)
    monkeypatch.setattr(config, "GRAPHER_ENABLED", True)
    monkeypatch.setattr(config, "DB_HOST", "staging-site-a")
    try:
        step_dir.mkdir(parents=True)
        (step_dir / "chart.py").write_text("def run() -> None:\n    pass\n")
        step.run()
        assert not step.is_dirty()

        monkeypatch.setattr(config, "DB_HOST", "staging-site-b")
        assert step.is_dirty()
        # A build that doesn't publish has nothing to write there.
        monkeypatch.setattr(config, "GRAPHER_ENABLED", False)
        assert not step.is_dirty()
        monkeypatch.setattr(config, "GRAPHER_ENABLED", True)

        step.run()
        assert not step.is_dirty()

        # staging-site-master publishes to its own DB; a server cloned from it, output and DB included,
        # targets its own DB under its own name and must see the inherited output as published.
        monkeypatch.setattr(socket, "gethostname", lambda: "staging-site-master")
        monkeypatch.setattr(config, "DB_HOST", "staging-site-master")
        step.run()
        monkeypatch.setattr(socket, "gethostname", lambda: "staging-site-clone")
        monkeypatch.setattr(config, "DB_HOST", "staging-site-clone")
        assert not step.is_dirty()
        monkeypatch.setattr(config, "DB_HOST", "127.0.0.1")
        assert not step.is_dirty()

        # An output recorded before targets were tracked counts as current, so deploying this
        # doesn't republish every chart.
        ds = step._output_dataset
        ds.metadata.additional_info = None
        ds.metadata.save(ds._index_file)
        monkeypatch.setattr(config, "DB_HOST", "staging-site-a")
        assert not step.is_dirty()
    finally:
        shutil.rmtree(paths.STEP_DIR / "viz" / "chart" / namespace, ignore_errors=True)
        shutil.rmtree(paths.VIZ_DIR / "chart" / namespace, ignore_errors=True)


def test_data_step_recovers_from_partial_output():
    # Simulate a previously interrupted run that left dest_dir without index.json
    # (e.g. shutil.rmtree partially failed mid-write). The next run should
    # self-heal rather than crash on the corrupt state.
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        dest_dir = paths.DATA_DIR / step_name
        dest_dir.mkdir(parents=True)
        (dest_dir / "leftover.parquet").write_bytes(b"junk")
        assert not (dest_dir / "index.json").exists()

        DataStep(step_name, []).run()

        assert (dest_dir / "index.json").exists()
        assert not (dest_dir / "leftover.parquet").exists()
        Dataset(dest_dir.as_posix())


def test_data_step_failure_raises_step_failed_error(tmp_path, monkeypatch):
    # A step whose run() raises must surface as a regular Exception carrying the step name and the
    # traceback from the child that ran it. It used to exit via sys.exit(1), and that SystemExit
    # sailed past the `except Exception` handlers in the runners, ending the whole run without
    # logging the step or printing anything.

    # Give this test its own temp dir, so the leftover check below sees only the file this step
    # creates. The system temp dir is shared with everything else on the host - on CI, several
    # jobs of the same build run side by side and their traceback files come and go mid-test.
    # gettempdir() memoises into tempfile.tempdir, so setting $TMPDIR here would have no effect.
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    with temporary_step() as step_name:
        py_file = paths.STEP_DIR / "data" / f"{step_name}.py"
        py_file.write_text("def run() -> None:\n    raise ValueError('boom in step code')\n")

        leftovers_before = set(Path(tempfile.gettempdir()).glob("etl-step-traceback-*"))

        # DEBUG runs steps in-process; the runners use a forked child in a real run.
        with patch("etl.config.DEBUG", False), pytest.raises(StepFailedError) as exc_info:
            DataStep(step_name, []).run()

    # The message carries the child's traceback, so whoever handles the failure can print it.
    message = str(exc_info.value)
    assert step_name in message
    assert "ValueError: boom in step code" in message
    assert "Traceback (most recent call last)" in message
    # The file the child passes its traceback through is the parent's to clean up.
    assert set(Path(tempfile.gettempdir()).glob("etl-step-traceback-*")) == leftovers_before


def test_data_step_becomes_dirty_when_pandas_version_changes():
    pandas_version = pd.__version__
    try:
        with temporary_step() as step_name:
            _create_mock_py_file(step_name)
            d = DataStep(step_name, [])
            assert d.is_dirty()
            d.run()
            assert not d.is_dirty()

            pd.__version__ += ".test"
            assert d.is_dirty()

    finally:
        pd.__version__ = pandas_version


def test_data_step_rebuilds_once_when_a_rebuild_entry_lists_it(monkeypatch):
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        d = DataStep(step_name, [])
        d.run()
        assert not d.is_dirty()

        # An entry that lists another step leaves this one as it is.
        monkeypatch.setattr("etl.steps.rebuilds_by_step", lambda: {"data://garden/other/2026-01-01/other": ["entry"]})
        assert not d.is_dirty()

        # An entry that lists it makes it rebuild, and only once.
        monkeypatch.setattr("etl.steps.rebuilds_by_step", lambda: {str(d): ["entry"]})
        assert d.is_dirty()
        d.run()
        assert not d.is_dirty()


def test_rebuilds_file_entries_are_valid():
    text = paths.REBUILDS_FILE.read_text()
    # YAML keeps only the last of two entries with the same name, so the first one's steps would rebuild again.
    names = [key.value for key, _ in yaml.compose(text).value]
    assert len(names) == len(set(names)), "Two rebuild entries have the same name."
    # The complete DAG, with archived steps, since an entry stays in the file after its steps are archived.
    dag = load_dag(paths.DAG_ARCHIVE_FILE)
    for name, steps in yaml.safe_load(text).items():
        # YAML reads a name that is only a date or a number as a non-string, which breaks the checksum of its steps.
        assert isinstance(name, str), f"Rebuild entry {name} needs a name that is more than a date or a number."
        assert isinstance(steps, list) and steps, f"Rebuild entry {name} lists no steps."
        for step in steps:
            # A grapher:// upsert or a snapshot has no checksum of its own that an entry could change.
            assert step.startswith(("data://", "data-private://", "viz://", "export://")), (
                f"Rebuild entry {name} lists {step}, which it can't rebuild."
            )
            assert step in dag, f"Rebuild entry {name} lists {step}, which is not in the DAG."


@contextmanager
def temporary_step() -> Generator[str, None, None]:
    "Make a step in the etl/ directory, but clean up afterwards."
    name = "".join(random.choice(string.ascii_lowercase) for i in range(10))
    try:
        yield name
    finally:
        data_dir = paths.DATA_DIR / name

        if data_dir.is_dir():
            shutil.rmtree(data_dir.as_posix())

        py_file = paths.STEP_DIR / "data" / f"{name}.py"

        if py_file.exists():
            py_file.unlink()


def test_dependency_ordering():
    "Check that a dependency will be scheduled to run before things that need it."
    dag = {"a": {"b", "c"}, "b": {"c"}}
    assert to_dependency_order(dag) == ["c", "b", "a"]


def test_dependency_filtering():
    dag = {
        "e": {"a"},
        "c": {"b", "d"},
        "b": {"a"},
    }
    assert filter_to_subgraph(dag, ["b"], downstream=True) == {
        "d": set(),
        "c": {"b", "d"},
        "b": {"a"},
        "a": set(),
    }
    assert filter_to_subgraph(dag, ["b"], downstream=False) == {
        "b": {"a"},
        "a": set(),
    }


def test_dependency_filtering_full_name_is_exact():
    """An include equal to a step name selects that step only; anything else is a regex."""
    dag = {
        "data://garden/x/2024-01-01/foo": {"data://meadow/x/2024-01-01/foo"},
        "data://garden/x/2024-01-01/foo_extended": {"data://garden/x/2024-01-01/foo"},
        "data://meadow/x/2024-01-01/foo": set(),
    }
    assert set(filter_to_subgraph(dag, ["data://garden/x/2024-01-01/foo"])) == {
        "data://garden/x/2024-01-01/foo",
        "data://meadow/x/2024-01-01/foo",
    }
    assert set(filter_to_subgraph(dag, ["garden/x/2024-01-01/foo"])) == set(dag)
    # An excluded step is not selected even when named in full.
    assert set(filter_to_subgraph(dag, ["data://garden/x/2024-01-01/foo"], excludes=["garden"])) == set()


def test_dependency_filtering_with_excludes():
    """Test that excludes properly remove steps and their downstream dependencies."""
    dag = {
        "f": {"e"},  # f depends on e
        "e": {"d"},  # e depends on d
        "d": {"c"},  # d depends on c
        "c": {"b"},  # c depends on b
        "b": {"a"},  # b depends on a
        "a": set(),  # a has no dependencies
        "g": {"a"},  # g also depends on a (parallel branch)
    }

    # Test excluding step "c" - should also exclude "d", "e", "f" (downstream dependencies)
    # but keep "a", "b", "g" (not dependent on c)
    result = filter_to_subgraph(dag, ["a", "b", "c", "d", "e", "f", "g"], excludes=["c"])
    expected = {
        "a": set(),
        "b": {"a"},
        "g": {"a"},
    }
    assert result == expected

    # Test excluding with regex pattern
    result = filter_to_subgraph(dag, ["a", "b", "c", "d", "e", "f", "g"], excludes=["[cd]"])
    expected = {
        "a": set(),
        "b": {"a"},
        "g": {"a"},
    }
    assert result == expected

    # Test excluding step "a" - should exclude everything since all depend on "a"
    result = filter_to_subgraph(dag, ["a", "b", "c", "d", "e", "f", "g"], excludes=["a"])
    expected = {}
    assert result == expected

    # Test excludes with empty includes (should include all except excluded and their downstream)
    result = filter_to_subgraph(dag, [], excludes=["c"])
    expected = {
        "a": set(),
        "b": {"a"},
        "g": {"a"},
    }
    assert result == expected


def test_dependency_filtering_empty_includes_with_excludes():
    """Test that excludes work properly when includes is empty."""
    dag = {
        "step1": set(),
        "step2": {"step1"},
        "step3": {"step2"},
        "step4": set(),
    }

    # When includes is empty but excludes has values, should exclude specified steps and their downstream
    result = filter_to_subgraph(dag, [], excludes=["step2"])
    expected = {
        "step1": set(),
        "step4": set(),
    }
    assert result == expected


class DummyStep(Step):
    def __init__(self, name: str):
        self.path = name

    def run(self) -> None: ...

    def is_dirty(self) -> bool:
        return False

    def checksum_output(self) -> str:
        return ""

    def __str__(self):
        return self.path

    def __repr__(self):
        return self.path


def test_data_step_private():
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        DataStepPrivate(step_name, []).run()
        ds = Dataset((paths.DATA_DIR / step_name).as_posix())
        assert not ds.metadata.is_public


def test_step_made_private_is_dirty():
    """Switching a built step from data:// to data-private:// must rebuild it, otherwise it stays public."""
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        DataStep(step_name, []).run()
        assert not DataStep(step_name, []).is_dirty()

        private_step = DataStepPrivate(step_name, [])
        assert private_step.is_dirty()
        private_step.run()
        assert not private_step.is_dirty()


@pytest.mark.parametrize("published_as_public", [True, False])
def test_private_step_downloads_only_a_private_catalog_copy(monkeypatch, published_as_public):
    """With PREFER_DOWNLOAD, a copy published before the step was made private would come back marked as public."""
    with temporary_step() as step_name:
        _create_mock_py_file(step_name)
        step = DataStepPrivate(step_name, [])
        index = {"source_checksum": step.checksum_output(), "is_public": published_as_public}
        monkeypatch.setattr("etl.steps.requests.get", lambda *args, **kwargs: Mock(ok=True, json=lambda: index))
        s3_utils = Mock(list_s3_objects=Mock(return_value=[]))
        monkeypatch.setattr("etl.steps.s3_utils", s3_utils)
        (paths.DATA_DIR / step_name).mkdir(parents=True)

        assert step._download_dataset_from_catalog() is not published_as_public
        assert s3_utils.download_s3_folder.called is not published_as_public


def test_select_dirty_steps():
    """select_dirty_steps should only select dirty steps, this can be tricky when using threads"""
    steps = [DummyStep(f"{i}") for i in range(20)]
    for s in steps:
        if random.random() < 0.5:
            s.is_dirty = lambda: False  # ty: ignore
        else:
            s.is_dirty = lambda: True  # ty: ignore
    assert all([s.is_dirty() for s in select_dirty_steps(steps, 10)])


def test_select_dirty_steps_checksums_a_shared_upstream_once():
    """A step that many steps depend on is checksummed once per selection, and freshly again afterwards."""
    calls = []

    class Upstream(DummyStep):
        def checksum_output(self) -> str:
            calls.append(self.path)
            return "upstream"

    class Downstream(DummyStep):
        def __init__(self, name: str, dependencies: list[Step]):
            super().__init__(name)
            self.dependencies = dependencies

        def is_dirty(self) -> bool:
            return any(d.checksum_output() != "upstream" for d in self.dependencies)

    # Each dependant gets its own object for the same upstream step, as `parse_step` builds them.
    upstreams = [Upstream("population") for _ in range(5)]
    steps = [Downstream(f"chart_{i}", [upstream]) for i, upstream in enumerate(upstreams)]

    # One worker, so two threads can't both miss the cache and compute the checksum at the same time.
    assert select_dirty_steps(steps, 1) == []  # ty: ignore[invalid-argument-type]
    assert calls == ["population"]

    # Outside the selection, checksums are computed again: a step that ran may have changed its inputs.
    upstreams[0].checksum_output()
    assert calls == ["population", "population"]
    assert all("_checksum_output" not in vars(upstream) for upstream in upstreams)


@pytest.mark.integration
def test_get_etag():
    try:
        etag = get_etag("https://raw.githubusercontent.com/owid/owid-grapher/master/README.md")
    # ignore SSL errors
    except requests.exceptions.SSLError:
        return
    assert etag


def test_SnapshotStep_checksum_output(tmp_path):
    """SnapshotStep checksum should depenet on metadata in .dvc file"""
    meta = {"origin": {"producer": "A"}, "outs": [{"md5": "123"}]}

    with patch("etl.paths.SNAPSHOTS_DIR", new=tmp_path / "snapshots") as snapshots_dir:
        snapshots_dir.mkdir()
        snapshot_dvc = snapshots_dir / "A.dvc"
        with open(snapshot_dvc, "w") as f:
            json.dump(meta, f)

        step = SnapshotStep("A")
        assert step.checksum_output() == "1867a4e329be8bb3c12a727513b931e8"

        # change metadata
        meta["origin"]["producer"] = "B"  # ty: ignore[not-subscriptable]
        with open(snapshot_dvc, "w") as f:
            json.dump(meta, f)

        assert step.checksum_output() == "a43b0c67d958884a0bc6487dcf5f4bca"


def test_isolated_env(tmp_path):
    (tmp_path / "shared.py").write_text("A = 1; import test_abc")
    (tmp_path / "test_abc.py").write_text("B = 1")

    with isolated_env(tmp_path):
        import shared  # ty: ignore

        assert shared.A == 1
        assert shared.test_abc.B == 1
        assert "test_abc" in sys.modules.keys()

    with pytest.raises(ModuleNotFoundError):
        import shared  # ty: ignore

    assert "test_abc" not in sys.modules.keys()


def test_instant_metadata_with_override_file():
    """Test that --instant mode picks up changes in .meta.override.yml files."""
    from owid.catalog import Table

    from etl import config

    # Save original INSTANT value
    original_instant = config.INSTANT

    try:
        # Create a temporary directory for the test dataset
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)

            # Create a dataset directory structure like garden/namespace/version/dataset
            parent_dir = tmp_path / "garden" / "test_ns" / "2024-01-01"
            parent_dir.mkdir(parents=True)
            dataset_dir = parent_dir / "test_dataset"

            # Create base metadata file
            meta_file = parent_dir / "test_dataset.meta.yml"
            with open(str(meta_file), "w") as f:
                f.write("""
tables:
  test_table:
    variables:
      value:
        title: Original title
        description_short: Original description
""")

            # Create override metadata file
            meta_override_file = parent_dir / "test_dataset.meta.override.yml"
            with open(str(meta_override_file), "w") as f:
                f.write("""
tables:
  test_table:
    variables:
      value:
        title: Override title
""")

            # Create initial dataset
            ds = Dataset.create_empty(dataset_dir.as_posix())
            ds.metadata.short_name = "test_dataset"
            ds.metadata.namespace = "test_ns"

            # Create a table with one indicator
            tb = Table(pd.DataFrame({"value": [1, 2, 3]}, index=pd.Index([2020, 2021, 2022], name="year")))
            tb.metadata.short_name = "test_table"
            tb["value"].metadata.title = "Test indicator"
            ds.add(tb)
            ds.save()

            # Load metadata from files (simulating what create_dataset does)
            ds = Dataset(dataset_dir.as_posix())
            ds.update_metadata(meta_file)
            ds.update_metadata(meta_override_file)
            ds.save()

            # Verify override was applied
            ds = Dataset(dataset_dir.as_posix())
            assert ds["test_table"]["value"].metadata.title == "Override title"
            assert ds["test_table"]["value"].metadata.description_short == "Original description"

            # Now test INSTANT mode - modify the override file
            with open(str(meta_override_file), "w") as f:
                f.write("""
tables:
  test_table:
    variables:
      value:
        title: Updated override title
""")

            # Simulate what _run_instant_metadata does
            config.INSTANT = True

            ds = Dataset(dataset_dir.as_posix())

            # Load metadata files as _run_instant_metadata should do
            ds.update_metadata(meta_file)
            # This is the critical line - it should load the override file
            if meta_override_file.exists():
                ds.update_metadata(meta_override_file)
            ds.save()

            # Verify that the override changes were picked up
            ds = Dataset(dataset_dir.as_posix())
            assert ds["test_table"]["value"].metadata.title == "Updated override title"
            assert ds["test_table"]["value"].metadata.description_short == "Original description"

    finally:
        # Restore original INSTANT value
        config.INSTANT = original_instant


def test_parse_step_viz_and_export():
    """viz:// and export:// steps have their own recipe and output folders."""
    from etl.steps import ExportStep, VizStep, parse_step

    chart = parse_step("viz://chart/animal_welfare/latest/banning_of_chick_culling", {})
    assert isinstance(chart, VizStep)
    assert str(chart) == "viz://chart/animal_welfare/latest/banning_of_chick_culling"
    assert chart._search_path == paths.STEP_DIR / "viz/chart/animal_welfare/latest/banning_of_chick_culling"
    assert chart._dest_dir == paths.VIZ_DIR / "chart/animal_welfare/latest/banning_of_chick_culling"

    export = parse_step("export://github/co2_data/latest/owid_co2", {})
    assert isinstance(export, ExportStep) and not isinstance(export, VizStep)
    assert str(export) == "export://github/co2_data/latest/owid_co2"
    assert export._search_path == paths.STEP_DIR / "export/github/co2_data/latest/owid_co2"
    assert export._dest_dir == paths.EXPORT_DIR / "github/co2_data/latest/owid_co2"


def test_viz_and_export_steps_publish_only_with_their_flag(monkeypatch):
    """Without the permission a step builds locally; static steps have nothing to gate."""
    from etl import config
    from etl.steps import ExportStep, VizStep

    chart = VizStep("chart/happiness/latest/happiness", dependencies=[])
    static = VizStep("static/happiness/2023-01-01/happiness", dependencies=[])
    export = ExportStep("s3/happiness/latest/happiness", dependencies=[])

    monkeypatch.setattr(config, "GRAPHER_ENABLED", False)
    monkeypatch.setattr(config, "EXPORT_ENABLED", False)
    assert not chart.publishes
    assert static.publishes
    assert not export.publishes

    monkeypatch.setattr(config, "GRAPHER_ENABLED", True)
    assert chart.publishes
    assert not export.publishes
    monkeypatch.setattr(config, "EXPORT_ENABLED", True)
    assert export.publishes


def test_unshare_hardlinked_files_leaves_the_other_link_untouched(tmp_path: Path) -> None:
    """An in-place edit after unsharing must not reach a checkout whose data/ is hardlinked to this one."""
    main, worktree = tmp_path / "main", tmp_path / "worktree"
    main.mkdir()
    worktree.mkdir()
    (main / "index.json").write_text("original")
    (main / "table.feather").write_text("data")
    (worktree / "index.json").hardlink_to(main / "index.json")
    (worktree / "table.feather").hardlink_to(main / "table.feather")

    _unshare_hardlinked_files(worktree, "*.json")
    (worktree / "index.json").write_text("edited")

    assert (main / "index.json").read_text() == "original"
    assert (worktree / "index.json").stat().st_nlink == 1
    # Files outside the pattern keep sharing their inode.
    assert (worktree / "table.feather").stat().st_ino == (main / "table.feather").stat().st_ino
