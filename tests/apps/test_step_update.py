"""Tests for how `etl update` copies the files of a data step (fictional steps, no real dag)."""

from pathlib import Path

import pandas as pd
import pytest
from structlog.testing import capture_logs

from apps.step_update import cli
from apps.step_update.cli import StepUpdater

VERSION_OLD = "2020-01-01"
VERSION_NEW = "2021-01-01"


@pytest.fixture
def garden(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Folder with the versions of a fictional namespace, where two steps use the same `shared.py`."""
    monkeypatch.setattr(cli, "STEP_DIR", tmp_path)
    garden = tmp_path / "data" / "garden" / "fruit"
    folder = garden / VERSION_OLD
    folder.mkdir(parents=True)
    for name in ["apples", "pears"]:
        (folder / f"{name}.py").write_text(f"# {name}")
        (folder / f"{name}.meta.yml").write_text(f"title: {name}")
    (folder / "shared.py").write_text("# shared")
    return garden


@pytest.fixture
def dag_writes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Steps written to the dag, recorded instead of written."""
    writes: list[str] = []
    monkeypatch.setattr(cli, "get_comments_above_step_in_dag", lambda **kwargs: "")
    monkeypatch.setattr(cli, "write_to_dag_file", lambda dag_part, **kwargs: writes.extend(dag_part))
    return writes


def _updater(monkeypatch: pytest.MonkeyPatch, names: list[str], dry_run: bool = False) -> StepUpdater:
    monkeypatch.setattr(StepUpdater, "_load_version_tracker", lambda self: None)
    updater = StepUpdater(dry_run=dry_run, interactive=False)
    updater.steps_df = pd.DataFrame(
        [
            {
                "step": _step(name),
                "step_type": "data",
                "channel": "garden",
                "namespace": "fruit",
                "version": VERSION_OLD,
                "name": name,
                "direct_dependencies": [],
                "dag_file_path": Path("fruit.yml"),
            }
            for name in names
        ]
    )
    return updater


def _step(name: str, version: str = VERSION_OLD) -> str:
    return f"data://garden/fruit/{version}/{name}"


def _errors(logs: list) -> list[str]:
    return [entry["event"] for entry in logs if entry["log_level"] == "error"]


def test_identical_shared_helper_is_skipped(garden: Path, dag_writes: list[str], monkeypatch) -> None:
    updater = _updater(monkeypatch, ["apples", "pears"])

    # The first step copies `shared.py`, so the second one finds it already there.
    assert updater._update_data_step(_step("apples"), VERSION_NEW) == 0
    assert updater._update_data_step(_step("pears"), VERSION_NEW) == 0

    files = {path.name: path.read_text() for path in (garden / VERSION_NEW).iterdir()}
    assert files == {path.name: path.read_text() for path in (garden / VERSION_OLD).iterdir()}
    assert dag_writes == [_step("apples", VERSION_NEW), _step("pears", VERSION_NEW)]


@pytest.mark.parametrize("dry_run", [False, True])
def test_differing_shared_helper_is_refused(garden: Path, dag_writes: list[str], monkeypatch, dry_run: bool) -> None:
    shared_new = garden / VERSION_NEW / "shared.py"
    shared_new.parent.mkdir()
    shared_new.write_text("# shared, edited")
    updater = _updater(monkeypatch, ["apples"], dry_run=dry_run)

    with capture_logs() as logs:
        assert updater._update_data_step(_step("apples"), VERSION_NEW) == 1

    [error] = _errors(logs)
    assert "differs" in error and str(shared_new) in error
    # The edited copy is kept, and nothing else is written.
    assert [path.name for path in shared_new.parent.iterdir()] == ["shared.py"]
    assert shared_new.read_text() == "# shared, edited"
    assert dag_writes == []


def test_own_file_is_refused_even_if_identical(garden: Path, dag_writes: list[str], monkeypatch) -> None:
    # Use the own file that is listed last, so that the others would be copied first if each was checked in turn.
    own_old = list((garden / VERSION_OLD).glob("apples*"))[-1]
    own_new = garden / VERSION_NEW / own_old.name
    own_new.parent.mkdir()
    own_new.write_bytes(own_old.read_bytes())
    updater = _updater(monkeypatch, ["apples"])

    with capture_logs() as logs:
        assert updater._update_data_step(_step("apples"), VERSION_NEW) == 1

    assert _errors(logs) == [f"New file already exists: {own_new}"]
    assert list(own_new.parent.iterdir()) == [own_new]
    assert dag_writes == []


def test_shared_file_inside_a_step_folder_belongs_to_that_step(
    garden: Path, dag_writes: list[str], monkeypatch
) -> None:
    for version in [VERSION_OLD, VERSION_NEW]:
        folder = garden / version / "plums"
        folder.mkdir(parents=True)
        (folder / "shared.py").write_text("# plums")
    updater = _updater(monkeypatch, ["plums"])

    assert updater._update_data_step(_step("plums"), VERSION_NEW) == 1
    assert dag_writes == []
