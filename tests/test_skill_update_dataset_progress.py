"""Guards for the `update-dataset` skill's `progress.py` script and the checklist it reads.

Nothing under `.claude/` is linted or collected by CI, so these tests pin what the skill's gate depends on: that the
checklist parses, that every item has a unique id, that the two checkpoints exist, and that an update resumed on a
progress.md written before items had ids is still matched item by item.
"""

import importlib.util
from pathlib import Path

import pytest

RELATIVE = Path(".claude/skills/update-dataset/scripts/progress.py")


def _load_module():
    for directory in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
        candidate = directory / RELATIVE
        if candidate.is_file():
            spec = importlib.util.spec_from_file_location("progress", candidate)
            assert spec and spec.loader
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
    raise AssertionError(f"could not locate {RELATIVE} from {__file__}")


progress = _load_module()


@pytest.fixture
def workbench(tmp_path, monkeypatch):
    """A fictional checklist and an empty workbench, so the tests don't depend on the skill's real items."""
    checklist = tmp_path / "checklist.md"
    checklist.write_text(
        "\n".join(
            [
                "# Progress checklist",
                "",
                "Some words about the file that are not items.",
                "",
                "- [ ] [1] Run the update",
                "- [ ] [5c] Audit the countries",
                "<!-- checkpoint: handoff -->",
                "- [ ] [qa] Hand off the links",
                "<!-- checkpoint: merge -->",
                "- [ ] [9-post] Post the announcement",
                "",
            ]
        )
    )
    monkeypatch.setattr(progress, "CHECKLIST", checklist)
    monkeypatch.setattr(progress, "WORKBENCH", tmp_path / "workbench")
    return tmp_path / "workbench"


def test_real_checklist_parses_with_unique_ids_and_both_checkpoints():
    items, checkpoints = progress.checklist()
    ids = [progress.item_id(text) for text in items]
    assert len(items) > 40
    assert all(ids) and len(set(ids)) == len(ids)
    assert set(checkpoints) == {"handoff", "merge"}
    assert 0 < checkpoints["handoff"] < checkpoints["merge"] < len(items)


def test_checklist_reads_items_and_checkpoints(workbench):
    items, checkpoints = progress.checklist()
    assert items == [
        "[1] Run the update",
        "[5c] Audit the countries",
        "[qa] Hand off the links",
        "[9-post] Post the announcement",
    ]
    assert checkpoints == {"handoff": 2, "merge": 3}


def test_checklist_rejects_an_item_without_an_id(workbench):
    progress.CHECKLIST.write_text("- [ ] [1] Run the update\n- [ ] Audit the countries\n")
    with pytest.raises(AssertionError, match="needs an id"):
        progress.checklist()


def test_checklist_rejects_a_duplicate_id(workbench):
    progress.CHECKLIST.write_text("- [ ] [1] Run the update\n- [ ] [1] Audit the countries\n")
    with pytest.raises(AssertionError, match="Duplicate"):
        progress.checklist()


def test_init_then_check_reports_open_items_until_the_checkpoint(workbench, capsys):
    progress.init("dataset")
    path = workbench / "dataset" / "progress.md"
    assert "- [ ] [5c] Audit the countries" in path.read_text()

    with pytest.raises(SystemExit) as exit_:
        progress.check("dataset", "handoff")
    assert exit_.value.code == 1
    out = capsys.readouterr().out
    assert "Open (2)" in out and "[qa]" not in out

    path.write_text(
        path.read_text()
        .replace("- [ ] [1] Run the update", "- [x] [1] Run the update | evidence: etl update ran")
        .replace("- [ ] [5c] Audit the countries", "- [x] [5c] Audit the countries | evidence: harmonization_audit.md")
    )
    progress.check("dataset", "handoff")
    assert "2 later item(s) still open" in capsys.readouterr().out


def test_check_fails_on_a_tick_without_evidence(workbench, capsys):
    progress.init("dataset")
    path = workbench / "dataset" / "progress.md"
    path.write_text(path.read_text().replace("- [ ] [1] Run the update", "- [x] [1] Run the update"))
    with pytest.raises(SystemExit):
        progress.check("dataset", "handoff")
    out = capsys.readouterr().out
    assert "Ticked without evidence" in out and "  - [1] Run the update" in out


def test_progress_file_from_before_ids_is_matched_by_text(workbench, capsys):
    path = workbench / "dataset" / "progress.md"
    path.parent.mkdir(parents=True)
    path.write_text(
        "\n".join(
            [
                "## Checklist",
                "- [x] Run the update | evidence: etl update ran",
                "- [x] Audit the countries | evidence: harmonization_audit.md",
                "- [ ] Hand off the links",
                "- [ ] Post the announcement",
                "## Added during this update",
            ]
        )
    )
    progress.check("dataset", "handoff")
    assert "Every item due before 'handoff' is closed" in capsys.readouterr().out


def test_reworded_item_still_matches_by_id(workbench, capsys):
    progress.init("dataset")
    progress.CHECKLIST.write_text(progress.CHECKLIST.read_text().replace("Audit the countries", "Audit country names"))
    with pytest.raises(SystemExit):
        progress.check("dataset", "handoff")
    assert "Missing from progress.md" not in capsys.readouterr().out


def test_item_the_progress_file_lacks_is_reported_missing(workbench, capsys):
    progress.init("dataset")
    progress.CHECKLIST.write_text(
        progress.CHECKLIST.read_text().replace(
            "<!-- checkpoint: handoff -->", "- [ ] [7] Upgrade\n<!-- checkpoint: handoff -->"
        )
    )
    with pytest.raises(SystemExit):
        progress.check("dataset", "handoff")
    out = capsys.readouterr().out
    assert "Missing from progress.md" in out and "[7] Upgrade" in out


def test_item_added_during_the_update_is_always_due(workbench, capsys):
    progress.init("dataset")
    path = workbench / "dataset" / "progress.md"
    text = path.read_text()
    for id_, name in [("1", "Run the update"), ("5c", "Audit the countries")]:
        text = text.replace(f"- [ ] [{id_}] {name}", f"- [x] [{id_}] {name} | evidence: done")
    path.write_text(text + "- [ ] Compare three countries with the national office\n")
    with pytest.raises(SystemExit):
        progress.check("dataset", "handoff")
    assert "Compare three countries" in capsys.readouterr().out


def test_tick_closes_an_item_by_id_and_replaces_old_evidence(workbench):
    progress.init("demo")
    path = workbench / "demo" / "progress.md"
    progress.tick("demo", "5c", "first try")
    progress.tick("demo", "5c", "  workbench/demo/harmonization_audit.md \n")
    lines = path.read_text().splitlines()
    assert "- [x] [5c] Audit the countries | evidence: workbench/demo/harmonization_audit.md" in lines
    assert "- [ ] [1] Run the update" in lines


def test_tick_matches_a_legacy_item_by_id_and_an_added_item_by_its_start(workbench):
    path = workbench / "demo" / "progress.md"
    path.parent.mkdir(parents=True)
    path.write_text("- [ ] Audit the countries\n\n## Added during this update\n\n- [ ] Re-check Chile's 2019 value\n")
    progress.tick("demo", "5c", "done")
    progress.tick("demo", "Re-check Chile", "Chile matches the producer's table")
    text = path.read_text()
    assert "- [x] Audit the countries | evidence: done" in text
    assert "- [x] Re-check Chile's 2019 value | evidence: Chile matches the producer's table" in text


@pytest.mark.parametrize("name, evidence, message", [("7", "x", "No item '7'"), ("5c", "  ", "Give the evidence")])
def test_tick_refuses_an_unknown_item_or_empty_evidence(workbench, name, evidence, message):
    progress.init("demo")
    with pytest.raises(SystemExit, match=message):
        progress.tick("demo", name, evidence)


def test_tick_refuses_a_name_that_matches_several_added_items(workbench):
    progress.init("demo")
    path = workbench / "demo" / "progress.md"
    path.write_text(path.read_text() + "- [ ] Check the 2019 values\n- [ ] Check the 2020 values\n")
    with pytest.raises(SystemExit, match="matches 2 items"):
        progress.tick("demo", "Check the", "x")
