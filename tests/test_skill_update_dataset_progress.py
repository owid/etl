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


# Edits made after an audit closed


@pytest.fixture
def audited(tmp_path, monkeypatch):
    """A workbench inside a small repository, with one audit that reads metadata and one that reads data."""
    checklist = tmp_path / "checklist.md"
    checklist.write_text(
        "- [ ] [6b] Check the style\n- [ ] [7-entities] Audit the entities\n"
        "<!-- checkpoint: handoff -->\n<!-- checkpoint: merge -->\n"
    )
    monkeypatch.setattr(progress, "CHECKLIST", checklist)
    monkeypatch.setattr(progress, "WORKBENCH", tmp_path / "workbench")
    garden = tmp_path / "etl/steps/data/garden/ns/2026"
    snapshots = tmp_path / "snapshots/ns/2026"
    for folder in (garden, snapshots):
        folder.mkdir(parents=True)
    (garden / "demo.meta.yml").write_text("title: Demo\n")
    (garden / "demo.py").write_text("def run(): ...\n")
    (snapshots / "demo.csv.dvc").write_text("meta:\n  origin:\n    title: Demo\nouts:\n  - md5: aaa\n")
    progress.init("demo")
    run = {"namespace": "ns", "new_version": "2026", "snapshots": ["snapshot://ns/2025/demo.csv"]}
    (tmp_path / "workbench/demo/run.json").write_text(progress.json.dumps(run))
    progress.tick("demo", "6b", "style report")
    progress.tick("demo", "7-entities", "entities.md")
    return tmp_path


def test_check_passes_while_nothing_an_audit_read_has_changed(audited):
    (audited / "etl/steps/data/garden/ns/2026/another_dataset.meta.yml").write_text("title: Other\n")
    progress.check("demo", "handoff")


def test_a_metadata_edit_reopens_only_the_audits_that_read_metadata(audited, capsys):
    (audited / "etl/steps/data/garden/ns/2026/demo.meta.yml").write_text("title: Rewritten\n")
    # Due before the merge: during the user's review the edits keep coming, so the hand-off only lists it.
    progress.check("demo", "handoff")
    assert (
        "not due yet" in (out := capsys.readouterr().out) and "[6b] etl/steps/data/garden/ns/2026/demo.meta.yml" in out
    )
    with pytest.raises(SystemExit):
        progress.check("demo", "merge")
    out = capsys.readouterr().out
    assert "[6b] etl/steps/data/garden/ns/2026/demo.meta.yml" in out and "[7-entities]" not in out
    progress.tick("demo", "6b", "style report, run again on the new text")
    progress.check("demo", "merge")


def test_only_a_time_bound_in_the_metadata_reopens_the_time_pin_audit(audited):
    meta = audited / "etl/steps/data/garden/ns/2026/demo.meta.yml"
    progress.record_audit("demo", "7-years", "hardcoded_years.md")
    meta.write_text("title: Rewritten\n")
    assert "7-years" not in progress.changed_since_closed("demo")
    for pin in (
        "grapher_config:\n  maxTime: 2020\n",
        "grapher_config:\n  map:\n    time: 2020\n",
        "map: {time: 2020}\n",
    ):
        meta.write_text("title: Rewritten\n" + pin)
        assert progress.changed_since_closed("demo")["7-years"] == ["etl/steps/data/garden/ns/2026/demo.meta.yml"]


def test_new_data_in_a_snapshot_reopens_the_data_audits_not_the_style_check(audited):
    dvc = audited / "snapshots/ns/2026/demo.csv.dvc"
    dvc.write_text(dvc.read_text().replace("aaa", "bbb"))
    assert list(progress.changed_since_closed("demo")) == ["7-entities"]


def test_a_repointed_dependency_reopens_the_audits_that_read_the_data_or_the_chart(audited):
    dag = audited / "dag/main.yml"
    dag.parent.mkdir()
    steps = (
        "steps:\n  data://garden/ns/2026/demo:\n    - snapshot://ns/2026/demo.csv\n"
        "    - data://garden/people/2024/population\n"
        "  viz://chart/ns/latest/demo:\n    - data://grapher/ns/2026/demo\n"
        "  data://garden/ns/2026/another_dataset:\n    - data://garden/people/2024/population\n"
    )
    dag.write_text(steps)
    progress.record_audit("demo", "6b", "style report")
    progress.record_audit("demo", "7-entities", "entities.md")
    # A comment, the order, or another dataset's inputs change nothing this one reads.
    dag.write_text("# A comment\n" + steps.replace("another_dataset:\n    - data://garden/people/2024", "x:\n    - x"))
    assert progress.changed_since_closed("demo") == {}
    dag.write_text(steps.replace("2024/population", "2026/population"))
    assert progress.changed_since_closed("demo") == {"7-entities": ["dependencies of data://garden/ns/2026/demo"]}
    dag.write_text(steps.replace("- data://grapher/ns/2026/demo", "- data://grapher/ns/2027/demo"))
    assert progress.changed_since_closed("demo") == {"7-entities": ["dependencies of viz://chart/ns/latest/demo"]}


def test_an_audit_that_did_not_run_is_not_followed(audited):
    progress.tick("demo", "6b", "N/A, no text changed")
    (audited / "etl/steps/data/garden/ns/2026/demo.meta.yml").write_text("title: Rewritten\n")
    assert progress.changed_since_closed("demo") == {}


def test_reopen_unticks_the_named_items_and_refuses_an_unknown_one(audited):
    with pytest.raises(SystemExit, match="nothing was reopened"):
        progress.reopen("demo", ["6b", "nope"])
    progress.reopen("demo", ["6b"])
    text = (audited / "workbench/demo/progress.md").read_text()
    assert "- [ ] [6b] Check the style\n" in text and "- [x] [7-entities]" in text


def test_every_audit_followed_is_a_real_checklist_item():
    assert set(progress.AUDITS) <= {progress.item_id(text) for text in progress.checklist()[0]}
