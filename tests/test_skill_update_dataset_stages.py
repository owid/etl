"""Guards for the `update-dataset` skill's stage scripts (`update_step.py` and the `stage_*.py` modules it runs).

Nothing under `.claude/` is linted or collected by CI, so these tests pin the lessons each script carries in code:
a value present on one side only counts as a change, new series in long tables are found by their dimension
combinations, `etl update`'s re-indentation of other datasets is caught, a resumed workbench is never wiped, and the
like. They use fictional steps and frames, with no database or network.
"""

import importlib
import json
import re
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

import etl.grapher.model as gm

SCRIPTS = Path(".claude/skills/update-dataset/scripts")


def _scripts_dir() -> Path:
    for directory in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
        if (directory / SCRIPTS / "update_step.py").is_file():
            return directory / SCRIPTS
    raise AssertionError(f"could not locate {SCRIPTS} from {__file__}")


sys.path.insert(0, str(_scripts_dir()))
update_step = importlib.import_module("update_step")
run_state = importlib.import_module("run_state")
dag_checks = importlib.import_module("dag_checks")
stage_start = importlib.import_module("stage_start")
stage_bump = importlib.import_module("stage_bump")
stage_compare = importlib.import_module("stage_compare")
owid_issues = importlib.import_module("owid_issues")
progress = importlib.import_module("progress")
stage_staging = importlib.import_module("stage_staging")
stage_preflight = importlib.import_module("stage_preflight")
stage_checks = importlib.import_module("stage_checks")
stage_handoff = importlib.import_module("stage_handoff")
stage_pr = importlib.import_module("stage_pr")
stage_downstream = importlib.import_module("stage_downstream")
stage_schedule = importlib.import_module("stage_schedule")


# update_step


def test_every_checklist_item_has_a_reference_file_that_exists():
    items, _ = progress.checklist()
    ids = {progress.item_id(text) for text in items}
    assert ids == set(update_step.ITEM_FILES), "update_step.ITEM_FILES must name every checklist id, and only those"
    reference = _scripts_dir().parent / "reference"
    for name in set(update_step.ITEM_FILES.values()):
        assert (reference / name).is_file(), name


def test_item_files_agree_with_the_spine_table():
    spine = (_scripts_dir().parent / "SKILL.md").read_text()
    for name in set(update_step.ITEM_FILES.values()):
        assert f"reference/{name}" in spine, f"the spine's stage table doesn't route to {name}"


def test_every_stage_module_exists():
    for name, (module, _) in update_step.STAGES.items():
        if module:
            assert (_scripts_dir() / f"{module}.py").is_file(), f"stage {name} names a missing module {module}.py"


@pytest.fixture
def workbench(tmp_path, monkeypatch):
    monkeypatch.setattr(run_state, "WORKBENCH", tmp_path)
    monkeypatch.setattr(progress, "WORKBENCH", tmp_path)
    return tmp_path


def test_status_names_the_first_open_item_and_its_file(workbench, capsys):
    progress.init("demo")
    progress.tick("demo", "0-inputs", "run.json")
    run_state.write_run("demo", {"namespace": "ns", "old_version": "2025-01-01", "new_version": "2026-01-01"})
    assert update_step.status("demo") == 0
    out = capsys.readouterr().out
    assert "1 closed" in out
    assert "Next: [0-workbench]" in out
    assert "reference/etl-update.md" in out


# run_state


def test_need_names_the_stage_that_settles_a_missing_field(workbench):
    run_state.write_run("demo", {"namespace": "ns"})
    run = run_state.read_run("demo")
    assert run_state.need(run, "namespace") == ["ns"]
    with pytest.raises(run_state.RunError, match="update_step.py staging"):
        run_state.need(run, "dataset_id_new")


def test_read_run_without_a_file_says_to_start(workbench):
    with pytest.raises(run_state.RunError, match="update_step.py start"):
        run_state.read_run("missing")


# stage_start

DAG = {
    "data://grapher/ns/2025-01-01/demo": {"data://garden/ns/2025-01-01/demo"},
    "data://garden/ns/2025-01-01/demo": {
        "data://meadow/ns/2025-01-01/demo",
        "data://garden/ns/2025-01-01/deflator",
        "data://garden/regions/2023-01-01/regions",
    },
    "data://meadow/ns/2025-01-01/demo": {"snapshot://ns/2025-01-01/demo.csv"},
    "data://garden/ns/2025-01-01/deflator": {"snapshot://ns/2025-01-01/deflator.csv"},
    "data://garden/ns/2024-01-01/demo": set(),
    "data://garden/other/2025-06-01/demo": set(),
}


def test_resolve_takes_the_latest_version_of_a_bare_name_and_refuses_several_namespaces():
    single = {k: v for k, v in DAG.items() if "/other/" not in k}
    assert stage_start.resolve("demo", single) == ("ns", "2025-01-01", "demo")
    with pytest.raises(SystemExit, match="several namespaces"):
        stage_start.resolve("demo", DAG)
    with pytest.raises(SystemExit, match="No active DAG step"):
        stage_start.resolve("ns/2020-01-01/demo", DAG)


def test_companions_are_same_date_garden_deps_with_another_short_name():
    chain, _ = stage_start.chain_of(DAG, "ns", "2025-01-01", "demo")
    assert stage_start.companion_steps(DAG, chain, "ns", "2025-01-01", "demo") == [
        "data://garden/ns/2025-01-01/deflator"
    ]


def test_a_foundational_dataset_gets_direct_only_and_its_siblings_as_seeds():
    snapshots = ["snapshot://wb/2025-01-01/income_groups.xlsx"]
    siblings = ["data://garden/wb/2025-01-01/income_groups_aggregations"]
    few = stage_start.update_command(snapshots, [], siblings, ["c"] * 3, "2026-01-01")
    many = stage_start.update_command(snapshots, [], siblings, ["c"] * 50, "2026-01-01")
    assert "--direct-only" not in few and "income_groups_aggregations" not in few
    assert "--direct-only" in many and "data://garden/wb/2025-01-01/income_groups_aggregations" in many
    assert many.count("etl update") == 1 and "--include-usages" in many


def test_direct_only_keeps_the_chain_when_the_snapshots_have_other_names():
    from apps.step_update.cli import _filter_direct_only_steps

    snapshots = ["snapshot://un/2024/un_wpp_fertility.csv", "snapshot://un/2024/un_wpp_deaths.csv"]
    chain = [f"data://{channel}/un/2024/un_wpp" for channel in ("garden", "grapher", "meadow")]
    consumers = [f"data://garden/ns{i}/2025/consumer" for i in range(50)]
    command = stage_start.update_command(snapshots, chain, snapshots, consumers, "2026-01-01")
    seeds = [word for word in command.split() if "://" in word]
    # What `etl update` keeps of everything the usages reach: the whole chain, and no consumer.
    assert _filter_direct_only_steps(seeds, snapshots + chain + consumers) == snapshots + chain


# dag_checks


def test_a_new_step_on_an_old_twin_is_stale_but_a_shared_input_is_not():
    dag = {
        "data://garden/ns/2026-01-01/demo": {"data://meadow/ns/2025-01-01/demo", "data://garden/ns/2025-01-01/other"},
        "data://meadow/ns/2026-01-01/demo": set(),
    }
    assert dag_checks.stale_internal_refs(dag, "ns", "2025-01-01", "2026-01-01") == [
        ("data://garden/ns/2026-01-01/demo", "data://meadow/ns/2025-01-01/demo")
    ]


def test_undeclared_reachable_finds_a_bare_leaf_deep_in_the_chain():
    dag = {
        "data://grapher/ns/2026/demo": {"data://garden/ns/2026/demo"},
        "data://garden/ns/2026/demo": {"data://meadow/x/2020/y"},
    }
    assert dag_checks.undeclared_reachable(dag, ["data://grapher/ns/2026/demo"]) == ["data://meadow/x/2020/y"]


def test_unrelated_dag_changes_flags_rewritten_blocks_of_other_datasets():
    diff = "\n".join(
        [
            "--- a/dag/main.yml",
            "+++ b/dag/main.yml",
            "+  data://garden/ns/2026-01-01/demo:",
            "-    - data://garden/other/2020-01-01/thing",
            "+      - data://garden/other/2020-01-01/thing",
            "+  # a comment",
        ]
    )
    found = dag_checks.unrelated_dag_changes(diff, ["demo", "2026-01-01"])
    assert found == ["-    - data://garden/other/2020-01-01/thing", "+      - data://garden/other/2020-01-01/thing"]


def test_flat_entries_flags_the_flat_form_only():
    flat = "steps:\n  data://grapher/ns/2026/demo:\n    - data://garden/ns/2026/demo\n  data://garden/ns/2026/demo:\n    - x\n"
    nested = "steps:\n  data://grapher/ns/2026/demo:\n    - data://garden/ns/2026/demo:\n      - x\n"
    assert len(dag_checks.flat_entries(flat, "ns", "2026", "demo")) == 2
    assert dag_checks.flat_entries(nested, "ns", "2026", "demo") == []


# stage_bump


def test_notes_skip_boilerplate_and_sanity_checks_find_both_forms_with_their_flag(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_bump, "ROOT", tmp_path)
    step = tmp_path / "etl/steps/data/garden/ns/2026/demo.py"
    step.parent.mkdir(parents=True)
    step.write_text(
        "SHOW_SANITY_CHECK_LOGS = False\n"
        "# NOTE: To learn more about the fields, hover over their names.\n"
        "# TODO: drop the Sierra Leone fix once the producer corrects it\n"
        "def run():\n"
        "    # Sanity checks\n"
        "    assert True\n"
        "    sanity_check_values(tb)\n"
    )
    notes = stage_bump.notes_in(step, copy_to=None)
    assert [n["line"] for n in notes] == [3] and notes[0]["step"] == "garden"
    sites = stage_bump.sanity_in(step)
    assert [(s["line"], s["form"]) for s in sites] == [(5, "inline comment"), (7, "function")]
    assert sites[1]["flags"] == ["SHOW_SANITY_CHECK_LOGS"]


def test_dvc_notes_come_from_the_old_twin_with_where_to_copy_them(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_bump, "ROOT", tmp_path)
    old = tmp_path / "snapshots/ns/2025/demo.csv.dvc"
    new = tmp_path / "snapshots/ns/2026/demo.csv.dvc"
    old.parent.mkdir(parents=True)
    new.parent.mkdir(parents=True)
    old.write_text("meta:\n  # NOTE: the producer also ships an index file; re-check it\n")
    new.write_text("meta:\n")
    notes, _ = stage_bump.catalog_notes("ns", "2025", "2026", {"snapshots": ["snapshot://ns/2025/demo.csv"]})
    dvc = [n for n in notes if n["path"].endswith(".dvc")]
    assert len(dvc) == 1 and dvc[0]["copy_to"] == "snapshots/ns/2026/demo.csv.dvc"


# stage_compare


def _table(rows, index):
    return pd.DataFrame(rows).set_index(index)


def test_a_value_on_one_side_only_counts_as_a_change():
    old = pd.Series([1.0, 2.0, None, 4.0])
    new = pd.Series([1.0, None, 3.0, 4.000000000001])
    result = stage_compare.compare_values(old, new)
    assert result["only_old"] == 1 and result["only_new"] == 1 and result["changed"] == 0


def test_a_real_change_is_counted_with_its_signed_size():
    result = stage_compare.compare_values(pd.Series([10.0, 5.0]), pd.Series([11.0, 5.0]))
    assert result["changed"] == 1
    assert result["largest_change"]["relative"] == pytest.approx(0.1)


def test_a_new_series_in_a_long_table_is_found_by_its_combination_of_dimensions():
    old = _table(
        [
            {"country": "A", "year": 2020, "sex": "male", "metric": "rate", "value": 1},
            {"country": "A", "year": 2020, "sex": "female", "metric": "count", "value": 2},
        ],
        ["country", "year", "sex", "metric"],
    )
    new = _table(
        [
            {"country": "A", "year": 2020, "sex": "male", "metric": "rate", "value": 1},
            {"country": "A", "year": 2020, "sex": "female", "metric": "count", "value": 2},
            {"country": "A", "year": 2020, "sex": "male", "metric": "count", "value": 3},
        ],
        ["country", "year", "sex", "metric"],
    )
    result = stage_compare.compare_tables(old, new)
    assert result["columns_added"] == []
    assert result["dimension_combinations_added"] == [("male", "count")]


def test_new_entity_years_and_entities_are_listed():
    old = _table([{"country": "A", "year": 2020, "x": 1}], ["country", "year"])
    new = _table([{"country": "A", "year": 2020, "x": 1}, {"country": "B", "year": 2021, "x": 2}], ["country", "year"])
    result = stage_compare.compare_tables(old, new)
    assert result["entities_added"] == ["B"]
    assert result["entity_times_added"] == [("B", "2021")]
    assert result["indicators"]["x"]["only_new"] == 1


def test_new_columns_are_sorted_into_new_dropped_and_renamed():
    meadow = {"tables": {"t": {"columns_added": ["a", "b"], "columns_removed": []}}}
    garden = {"tables": {"t": {"columns_added": ["a", "a_share"], "columns_removed": ["old_a"]}}}
    sorted_ = stage_compare.sort_new_columns(meadow, garden)
    assert sorted_["new_in_meadow_and_garden"] == ["a"]
    assert sorted_["new_in_meadow_dropped_in_garden"] == ["b"]
    assert sorted_["new_in_garden_only"] == ["a_share"]
    assert sorted_["possible_renames"]["removed"] == ["old_a"]


def test_tables_in_one_version_only_count_as_added_or_removed_columns(tmp_path, monkeypatch):
    from owid.catalog import Dataset, Table

    def build(channel, version, tables):
        ds = Dataset.create_empty(tmp_path / f"data/{channel}/ns/{version}/demo")
        ds.metadata.short_name, ds.metadata.namespace = "demo", "ns"
        for name, columns in tables.items():
            tb = Table({"country": ["A", "B"], "year": [2020, 2021], **{c: [1.0, 2.0] for c in columns}})
            tb = tb.set_index(["country", "year"])
            tb.metadata.short_name = name
            ds.add(tb)
        ds.save()

    for channel in ("meadow", "garden"):
        build(channel, "2025", {"main": ["x"], "by_age": ["rate"]})
        build(channel, "2026", {"main": ["x"], "by_age_group": ["rate"], "regions": ["deaths"]})
    monkeypatch.setattr(stage_compare, "ROOT", tmp_path)
    run = {"namespace": "ns", "old_version": "2025", "new_version": "2026", "short_name": "demo"}
    meadow, garden = (stage_compare.compare_datasets(run, channel) for channel in ("meadow", "garden"))

    added = garden["tables"]["regions"]
    assert added["rows"] == [0, 2] and added["columns_added"] == ["deaths"]
    assert added["time"] == [[], ["2020", "2021"]] and added["latest"]["values"] == {"deaths": {"B": 2.0}}
    assert garden["tables"]["by_age"]["columns_removed"] == ["rate"]
    new = stage_compare.sort_new_columns(meadow, garden)
    assert new["new_in_meadow_and_garden"] == ["deaths"]  # `rate` only moved, with its renamed table
    assert new["new_in_meadow_dropped_in_garden"] == [] and "rate" in new["possible_renames"]["removed"]
    text = stage_compare.render_dataset("garden", garden)
    assert "Table `regions` (added; index: country, year)" in text and "Time: none -> 2020 to 2021" in text
    # The step-7 mapping pairs within a table, so it must still flag the moved column as a possible missed rename.
    (tmp_path / "changes_garden.json").write_text(json.dumps(garden, default=str))
    assert stage_staging.garden_new_indicators(tmp_path) == {"deaths"}


def test_comparisons_survive_archiving_the_old_step(tmp_path, monkeypatch):
    from etl import paths

    for module in (stage_checks, stage_compare, run_state):
        monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(paths, "SNAPSHOTS_DIR", tmp_path / "snapshots")

    def git(*args):
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
                *args,
            ],
            cwd=tmp_path,
            text=True,
        ).strip()

    git("init", "-q")
    old, new = "2024-01-01", "2025-01-01"
    folder = tmp_path / "etl/steps/data/garden/demo" / old
    folder.mkdir(parents=True)
    (folder / "test.countries.json").write_text('{"A": "Club members"}')
    (folder / "test.excluded_countries.json").write_text('["B"]')
    for version in (old, new):
        dvc = paths.SNAPSHOTS_DIR / "demo" / version / "test.csv.dvc"
        dvc.parent.mkdir(parents=True)
        dvc.write_text("meta:\n  origin:\n    producer: Demo\n    title: Test\nouts:\n  - md5: abc\n")
    git("add", ".")
    git("commit", "-qm", "Initial update")
    run = dict(
        namespace="demo",
        short_name="test",
        old_version=old,
        new_version=new,
        snapshots=[f"snapshot://demo/{old}/test.csv"],
        init_commit=git("rev-parse", "HEAD"),
    )
    expected = stage_compare.compare_snapshots(run)
    assert expected[0]["identical"] == "abc"
    git("rm", "-qr", f"snapshots/demo/{old}", f"etl/steps/data/garden/demo/{old}")
    git("commit", "-qm", "Remove archived files")
    assert stage_compare.compare_snapshots(run) == expected
    assert stage_checks.old_version_state(run) == ({"A": "Club members"}, ["B"], None)
    assert run_state.previous_file(run, folder / "test.corrections.yml") is None
    assert not folder.exists() and not (paths.SNAPSHOTS_DIR / "demo" / old).exists()
    assert not git("status", "--porcelain")


def test_a_sheet_in_one_file_only_is_described_too(tmp_path):
    import types

    snaps = []
    for version, sheets in (("2025", ["data", "old"]), ("2026", ["data", "new"])):
        path = tmp_path / f"{version}.xlsx"
        with pd.ExcelWriter(path) as writer:
            for sheet in sheets:
                pd.DataFrame({"country": ["A"], sheet: [1]}).to_excel(writer, sheet_name=sheet, index=False)
        meta = types.SimpleNamespace(version=version, outs=[{"md5": f"md5-of-{version}"}])
        snaps.append(types.SimpleNamespace(path=path, m=meta))
    result = stage_compare.compare_snapshot_pair(*snaps, "demo.xlsx")
    assert result["sheets"]["new"]["columns_added"] == ["country", "new"]
    assert result["sheets"]["old"]["columns_removed"] == ["country", "old"]
    assert "Sheet `new`: rows 0 -> 1" in stage_compare.render_snapshots([result])


def test_a_rerun_replaces_only_its_own_section_of_changes_md(tmp_path):
    path = tmp_path / "changes.md"
    stage_compare.write_section(path, "garden", "## Garden (a -> b)\n\nfirst")
    stage_compare.write_section(path, "snapshot", "## Snapshot\n\nsnap")
    stage_compare.write_section(path, "garden", "## Garden (a -> b)\n\nsecond")
    text = path.read_text()
    assert text.index("## Snapshot") < text.index("## Garden")
    assert "second" in text and "first" not in text


# owid_issues


def test_the_cron_is_read_from_the_unquoted_yaml_on_key(tmp_path):
    workflow = tmp_path / "update-ns-demo.yml"
    workflow.write_text(
        "on:\n  schedule:\n    - cron: 0 0 14 3,6,9,12 *\njobs:\n  issue:\n    steps:\n"
        "      - uses: imjohnbo/issue-bot@v3\n        with:\n          title: 'Data update: Demo'\n"
        "          body: |\n            Run:\n            /update-dataset demo\n"
    )
    w = owid_issues.read_workflow(workflow)
    assert w.cron == ["0 0 14 3,6,9,12 *"] and w.problems == []
    assert owid_issues.body_problems(w.body, ["demo"]) == []


def test_a_body_without_the_command_or_with_a_generic_checklist_is_flagged():
    body = "Update it.\n- [ ] Import the latest data from the source\n- [ ] Announce in #data-updates-comms\n"
    problems = owid_issues.body_problems(body, ["demo"])
    assert any("no `/update-dataset" in p for p in problems)
    assert any("generic checklist" in p for p in problems)
    assert owid_issues.body_problems("/update-dataset demo", ["demo", "other"]) == ["the command doesn't name other"]


def test_find_workflows_widens_from_the_exact_name_to_content(tmp_path):
    folder = tmp_path / ".github/workflows"
    folder.mkdir(parents=True)
    (folder / "update-ns-demo.yml").write_text("on: {}\n")
    (folder / "update-demo-group.yml").write_text("on: {}\n")
    (folder / "update-family.yml").write_text("# covers demo and others\non: {}\n")
    (folder / "update-unrelated.yml").write_text("on: {}\n")
    found = {w.path.name: w.matched_by for w in owid_issues.find_workflows(tmp_path, "ns", "demo")}
    assert found == {
        "update-ns-demo.yml": "exact name",
        "update-demo-group.yml": "filename",
        "update-family.yml": "content",
    }


# stage_staging


def test_like_escapes_underscores_in_every_literal_part_and_keeps_wildcards():
    assert stage_staging.like("worldbank_wdi", "%", "fertility_rate") == "worldbank\\_wdi/%/fertility\\_rate"


def _variables(rows):
    frame = pd.DataFrame(rows, columns=["id", "shortName", "name", "dataset_id", "version", "charts"])
    frame["catalogPath"] = [f"grapher/ns/{v}/demo/annual#{s}" for v, s in zip(frame["version"], frame["shortName"])]
    return frame


def test_mapping_pairs_every_older_version_and_reports_what_has_no_twin():
    variables = _variables(
        [
            (1, "gdp", "GDP", 10, "2024", 3),
            (2, "pop", "Population", 10, "2024", 0),
            (3, "old_rate", "Rate", 10, "2024", 2),
            (4, "gdp", "GDP", 5, "2020", 1),
            (11, "gdp", "GDP (constant)", 20, "2025", 0),
            (12, "pop", "Population", 20, "2025", 0),
            (13, "rate", "Rate", 20, "2025", 0),
        ]
    )
    result = stage_staging.shortname_mapping(variables, "2025")
    assert result["new_dataset_id"] == 20
    assert result["mappings"] == {"10": {1: 11, 2: 12}, "5": {4: 11}}
    assert result["name_changed"] == ["annual#gdp"]
    assert result["unpaired_new"] == ["annual#rate"]
    assert [r["shortName"] for r in result["unpaired_charted"]] == ["annual#old_rate"]


def test_stale_narrative_pins_and_pinned_faust_are_found():
    narratives = pd.DataFrame(
        [
            {
                "id": 1,
                "name": "a",
                "parentChartId": 7,
                "parentMultiDimXChartConfigId": None,
                "full": '{"dimensions": [{"variableId": 4}]}',
                "patch": "{}",
            },
            {
                "id": 2,
                "name": "b",
                "parentChartId": 8,
                "parentMultiDimXChartConfigId": None,
                "full": '{"dimensions": [{"variableId": 11}]}',
                "patch": "{}",
            },
        ]
    )
    assert stage_staging.stale_narrative_pins(narratives, {4}) == [{"id": 1, "name": "a", "parent": 7, "variable": 4}]
    charts = pd.DataFrame(
        [
            {"id": 1, "slug": "x", "published": 1, "patch": '{"subtitle": "Old text", "note": ""}'},
            {"id": 2, "slug": "y", "published": 0, "patch": "{}"},
        ]
    )
    assert stage_staging.charts_pinning_faust(charts) == [
        {"id": 1, "slug": "x", "published": True, "fields": ["subtitle"]}
    ]


def test_narrative_charts_showing_the_parents_old_text_are_found_under_charts_and_multidims():
    def row(number, chart, view, full, patch="{}"):
        return {"id": number, "name": f"n{number}", "parentChartId": chart, "parentMultiDimXChartConfigId": view,
                "full": json.dumps({"dimensions": [{"variableId": 11}], **full}), "patch": patch}  # fmt: skip

    new, old = {"title": "T", "subtitle": "In 2024 US$"}, {"title": "T", "subtitle": "In 2023 US$"}
    narratives = pd.DataFrame(
        [
            row(1, 7, None, old),
            row(2, 7, None, new),
            row(3, 7, None, old, '{"subtitle": "In 2023 US$"}'),  # pinned: a stale copy, not an outdated merge
            row(4, None, 9, old),
            row(5, 8, None, old),  # its parent isn't on the new version
        ]
    )
    narratives.loc[4, "full"] = json.dumps({"dimensions": [{"variableId": 1}], **old})

    class Env:
        def read_sql(self, query, params):
            parents = {
                "charts": {
                    7: {"dimensions": [{"variableId": 11}], **new},
                    8: {"dimensions": [{"variableId": 1}], **new},
                },
                "multi_dim": {9: {"dimensions": [{"variableId": 11}], **new}},
            }["multi_dim" if "multi_dim" in query else "charts"]
            return pd.DataFrame([{"id": i, "config": json.dumps(parents[i])} for i in params["ids"]])

    found = stage_staging.outdated_narratives(Env(), narratives, {11})
    assert [(f["id"], f["fields"], f["foreign"]) for f in found] == [(1, ["subtitle"], []), (4, ["subtitle"], [])]
    narratives.loc[0, "full"] = json.dumps({"dimensions": [{"variableId": 5}], **old})
    assert stage_staging.outdated_narratives(Env(), narratives, {11})[0]["foreign"] == [5]
    assert [f["id"] for f in stage_staging.stale_faust(Env(), narratives, {11})] == [3]


# stage_preflight


def test_dvc_findings_catch_the_copied_date_a_stale_citation_year_and_the_copied_license():
    old = {"date_published": "2024-05-01", "license": {"name": "CC BY 4.0", "url": "https://p.org/terms"}}
    new = {
        "date_published": "2024-05-01",
        "date_accessed": "2025-06-01",
        "citation_full": "Producer (2023).",
        "license": old["license"],
    }
    found = " | ".join(stage_preflight.dvc_findings(new, old))
    assert "`date_published` is unchanged" in found
    assert "`citation_full` names 2023, not 2024" in found
    assert "license copied as is" in found


def test_urls_lose_markdown_and_punctuation_and_comment_lines_are_skipped(tmp_path):
    path = tmp_path / "x.meta.yml"
    path.write_text(
        "# Learn more: http://docs.owid.io/x\n"
        "description: See [the methods](https://p.org/methods#key-insights). Also https://p.org/a_(b).\n"
    )
    assert stage_preflight.urls_in([path]) == ["https://p.org/a_(b)", "https://p.org/methods#key-insights"]


@pytest.mark.parametrize(
    "fragment, dom",
    [("key-insights", True), (":~:text=foo", False), ("gid=0", False), ("data/FBS", False), ("!x", False)],
)
def test_only_dom_fragments_get_an_anchor_check(fragment, dom):
    assert (stage_preflight.NON_DOM.search(fragment) is None) == dom


def test_has_anchor_matches_ids_and_names_literally():
    body = "<h2 id=\"section.2\">x</h2><a name='top'></a>"
    assert stage_preflight.has_anchor(body, "section.2") and stage_preflight.has_anchor(body, "top")
    assert not stage_preflight.has_anchor('<h2 id="section-2">', "section.2")


def test_indicator_problems_require_description_processing_for_major():
    meta = {
        "title": "x",
        "unit": "",
        "short_unit": "",
        "description_short": "x",
        "description_key": ["x"],
        "processing_level": "major",
        "presentation": {"topic_tags": ["t"], "attribution_short": "P"},
        "display": {"numDecimalPlaces": 1, "tolerance": 0, "name": "x"},
    }

    class Meta(dict):
        __getattr__ = dict.get

    problems = stage_preflight.indicator_problems(Meta(meta))
    assert problems == ["`processing_level: major` without `description_processing`"]


# stage_checks


def test_log_warnings_read_the_entity_list_under_each_warning():
    log = "\n".join(
        [
            "UserWarning: 2 missing values in mapping.",
            "* Kosovo",
            "* Somaliland",
            "info: something else",
            "UserWarning: Unknown country names in excluded countries file:",
            "* Atlantis",
        ]
    )
    assert stage_checks.log_warnings(log) == {"missing": ["Kosovo", "Somaliland"], "unknown_excluded": ["Atlantis"]}


def test_targets_not_canonical_group_their_sources():
    mapping = {
        "UK": "United Kingdom",
        "Europe & Central Asia": "Europe and Central Asia (WB)",
        "ECA": "Europe and Central Asia (WB)",
    }
    found = stage_checks.targets_not_canonical(mapping, {"United Kingdom"})
    assert found == [{"target": "Europe and Central Asia (WB)", "sources": ["ECA", "Europe & Central Asia"]}]


def test_the_audit_verdict_stops_on_the_blocking_sections_only():
    empty = {key: [] for key, _ in stage_checks.SECTIONS}
    assert "nothing blocks" in stage_checks.render_audit({**empty, "unused": ["X"]}, [])
    report = stage_checks.render_audit({**empty, "output_not_canonical": ["Argentina (urban)"]}, [])
    assert "stop and decide" in report and "`Argentina (urban)`" in report


def test_set_flags_flips_only_the_named_module_level_flags():
    text = "DEBUG = False\nOTHER = False\nx = DEBUG\n"
    assert stage_checks.set_flags(text, ["DEBUG"], True) == "DEBUG = True\nOTHER = False\nx = DEBUG\n"


def test_provider_sets_include_membership_sets_and_their_reference_notes():
    text = "\n".join(
        [
            "# OECD members",
            "# https://www.oecd.org/en/about/members-partners.html",
            "- code: OWID_OECD",
            "  name: OECD members",
            "  defined_by: oecd_members",
            "- code: X",
            "  defined_by: who",
        ]
    )
    sets = stage_checks.provider_sets(text, "oecd")
    assert list(sets) == ["oecd_members"]
    assert "https://www.oecd.org/en/about/members-partners.html" in sets["oecd_members"]["notes"]


# stage_handoff, stage_pr, stage_downstream, stage_schedule


def test_the_data_diff_url_keeps_dots_and_underscores_of_the_branch():
    links = stage_handoff.qa_links("staging-site-data-x", "data/update_v1.2")
    assert links[-1].endswith("/diffs/data-update_v1.2/data-diff.html")
    assert links[0].startswith("Anomalist: http://staging-site-data-x/")


@pytest.mark.parametrize("count, size", [(0, None), (1, "handful"), (10, "moderate"), (50, "large"), (200, "massive")])
def test_size_qualifier(count, size):
    assert stage_handoff.size_qualifier(count) == size


def test_work_branch_fits_the_staging_container_limit():
    branch = stage_pr.work_branch("a_very_long_short_name_for_a_dataset")
    assert len(branch) <= 28 and not branch.endswith("-") and "_" not in branch


def test_old_version_consumers_skip_the_old_chain_itself():
    dag = {
        "data://grapher/ns/2025/demo": {"data://garden/ns/2025/demo"},
        "data://garden/ns/2025/demo": {"data://meadow/ns/2025/demo"},
        "data://garden/other/2026/derived": {"data://garden/ns/2025/demo"},
        "viz://chart/ns/latest/demo_view": {"data://grapher/ns/2025/demo"},
    }
    assert stage_downstream.old_version_consumers(dag, "ns", "2025", "demo") == [
        ("data://garden/other/2026/derived", "data://garden/ns/2025/demo"),
        ("viz://chart/ns/latest/demo_view", "data://grapher/ns/2025/demo"),
    ]


@pytest.mark.parametrize(
    "cron, days",
    [
        ("0 0 14 3,6,9,12 *", 91),
        ("0 8 15 */3 *", 90),
        ("0 0 8 7 *", 365),
        ("0 0 1 * *", 30),
        ("0 9 * * 1", 7),
        ("bad", None),
    ],
)
def test_cron_period_days(cron, days):
    assert stage_schedule.cron_period_days(cron) == days


def test_schedule_takes_a_dataset_without_an_update_run(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_schedule, "ROOT", tmp_path)
    meta = tmp_path / "etl/steps/data/garden/ns/2026-01-01/demo.meta.yml"
    meta.parent.mkdir(parents=True)
    meta.write_text("dataset:\n  update_period_days: 365\n")
    assert stage_schedule.dataset_parts("ns/2026-01-01/demo") == ("ns", "2026-01-01", "demo")
    assert stage_schedule.update_period("ns", "2026-01-01", "demo") == 365
    for wrong in ("ns/2026-01-01/typo", "ns/demo"):
        with pytest.raises(stage_schedule.RunError):
            stage_schedule.dataset_parts(wrong)


@pytest.mark.parametrize(
    "period, words", [(None, "set it first"), (0, "None is needed"), (365, "propose one"), (1460, "a yearly check")]
)
def test_what_to_propose_without_a_workflow(period, words):
    assert words in stage_schedule.without_workflow(period)


@pytest.mark.parametrize(
    "days, period, fits", [(365, 365, True), (365, 1460, True), (90, 365, False), (90, 1460, False)]
)
def test_a_yearly_check_fits_a_longer_period(days, period, fits):
    assert stage_schedule.cron_fits(days, period) is fits


def test_the_body_check_reads_a_dataset_named_in_full():
    body = "/update-dataset un/<version>/demo other"
    assert owid_issues.body_problems(body, ["demo", "other"]) == []
    assert owid_issues.body_problems(body, ["missing"]) == ["the command doesn't name missing"]


# resume_hint

resume_hint = importlib.import_module("resume_hint")


def test_the_resume_hint_names_only_open_runs_on_this_branch(tmp_path):
    for name, branch, progress_text in [
        ("open_here", "data-x", "- [x] [1] a\n- [ ] [2] b\n"),
        ("done_here", "data-x", "- [x] [1] a\n"),
        ("open_elsewhere", "data-y", "- [ ] [1] a\n"),
    ]:
        folder = tmp_path / name
        folder.mkdir()
        (folder / "run.json").write_text(f'{{"branch": "{branch}"}}')
        (folder / "progress.md").write_text(progress_text)
    (tmp_path / "broken").mkdir()
    (tmp_path / "broken" / "run.json").write_text("{not json")
    assert resume_hint.open_runs(tmp_path, "data-x") == ["open_here"]


def test_the_allowed_tools_leave_out_the_stages_that_write_outside_the_workbench():
    import yaml

    text = (_scripts_dir().parent / "SKILL.md").read_text()
    allowed = yaml.safe_load(text.split("---")[1])["allowed-tools"]
    for stage in ("bump", "staging", "pr", "archive"):
        assert not any(f"update_step.py {stage}:" in entry for entry in allowed), stage
    for stage, (module, _) in update_step.STAGES.items():
        if stage not in ("bump", "staging", "pr", "archive"):
            assert any(f"update_step.py {stage}:" in entry for entry in allowed), stage


def test_new_entity_years_are_grouped_by_entity():
    pairs = [("Finland", "1989"), ("Finland", "1990"), ("Finland", "2024"), ("Austria", "2024")]
    assert stage_compare.by_entity(pairs) == "Austria 2024; Finland 1989-2024 (3)"


def test_raw_snapshot_tables_report_new_entity_years():
    old = pd.DataFrame({"cname": ["A"], "year": [2020], "value": [1]})
    new = pd.DataFrame({"cname": ["A", "B"], "year": [2020, 2021], "value": [1, 2], "extra": [0, 0]})
    result = stage_compare.describe_pair(old, new)
    assert result["entity_times_added"] == [("B", "2021")]
    assert result["columns_added"] == ["extra"] and result["new_entities"] == 2


def test_status_lists_the_stage_outputs_already_on_disk(workbench, capsys):
    progress.init("demo")
    (workbench / "demo" / "changes.md").write_text("# Changes\n")
    (workbench / "demo" / "scratch.txt").write_text("")
    update_step.status("demo")
    out = capsys.readouterr().out
    assert "Stage outputs on disk" in out and "changes.md" in out and "scratch.txt" not in out


# Fixes from review


def test_owid_links_keep_the_shared_session_user_agent(monkeypatch):
    calls = []

    class Session:
        def head(self, url, **kwargs):
            calls.append(kwargs.get("headers"))
            return type("R", (), {"status_code": 200})()

    monkeypatch.setattr(stage_preflight, "owid_session", lambda: Session())
    monkeypatch.setattr(stage_preflight.requests, "head", Session().head)
    stage_preflight.fetch("https://ourworldindata.org/poverty", want_body=False)
    stage_preflight.fetch("https://producer.org/data", want_body=False)
    assert calls == [None, stage_preflight.HEADERS]


def test_pr_commit_takes_the_message_before_the_paths(monkeypatch):
    seen = {}
    monkeypatch.setattr(stage_pr, "read_run", lambda short_name: {"branch": "b"})
    monkeypatch.setattr(stage_pr, "commit", lambda run, args: seen.update(paths=args.paths, message=args.message) or 0)
    stage_pr.main(["demo", "commit", "-m", "🐛 Fix", "a.py", "b.py", "--apply"])
    assert seen == {"paths": ["a.py", "b.py"], "message": "🐛 Fix"}


def test_release_facts_come_from_the_runs_own_snapshot_not_a_neighbour(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_handoff, "ROOT", tmp_path)
    folder = tmp_path / "snapshots/economics/2026-07-28"
    folder.mkdir(parents=True)
    (folder / "aaa_other.csv.dvc").write_text("meta:\n  origin:\n    date_published: '2020-01-01'\n")
    (folder / "demo.xlsx.dvc").write_text(
        "meta:\n  origin:\n    date_published: '2026-07-01'\n    url_main: https://p.org\n"
    )
    run = {
        "short_name": "demo",
        "new_version": "2026-07-28",
        "snapshots": ["snapshot://economics/2025-01-01/demo.xlsx"],
    }
    assert stage_handoff.release_facts(run) == {"release_date": "2026-07-01", "url_main": "https://p.org"}
    assert stage_handoff.release_facts({**run, "snapshots": []}) == {}


def _fake_etl(monkeypatch, staging, host):
    import types

    config = types.SimpleNamespace(
        STAGING=staging,
        OWID_ENV=types.SimpleNamespace(conf=types.SimpleNamespace(DB_HOST=host)),
        get_container_name=lambda branch: f"staging-site-{branch}",
    )
    monkeypatch.setitem(sys.modules, "etl", types.SimpleNamespace(config=config))
    monkeypatch.delenv("STAGING", raising=False)
    return config


def test_staging_env_refuses_a_database_other_than_the_branchs_staging_server(monkeypatch):
    # ENV_FILE makes etl.config ignore STAGING, so it can resolve to another database: the stages must refuse it.
    _fake_etl(monkeypatch, staging=None, host="prod-db")
    with pytest.raises(run_state.RunError, match="is ENV_FILE set"):
        run_state.staging_env("data-x")
    config = _fake_etl(monkeypatch, staging="data-x", host="staging-site-data-x")
    assert run_state.staging_env("data-x") is config.OWID_ENV


def test_a_same_date_dataset_reading_the_old_version_is_a_consumer():
    dag = {
        "data://garden/energy/2026-06-30/electricity_mix": {"data://meadow/energy/2026-06-30/electricity_mix"},
        "data://garden/energy/2026-06-30/energy_ai": {"data://garden/energy/2026-06-30/electricity_mix"},
    }
    assert stage_downstream.old_version_consumers(dag, "energy", "2026-06-30", "electricity_mix") == [
        ("data://garden/energy/2026-06-30/energy_ai", "data://garden/energy/2026-06-30/electricity_mix")
    ]


def test_rebuild_old_skips_a_meadow_the_dag_doesnt_have(monkeypatch):
    import etl.dag_helpers

    ran = []
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda: {"data://garden/energy/2025/energy_mix": set()})
    monkeypatch.setattr(
        stage_compare.subprocess, "run", lambda cmd, **kw: ran.append(cmd[1]) or type("R", (), {"returncode": 0})()
    )
    stage_compare.rebuild_old({"namespace": "energy", "old_version": "2025", "short_name": "energy_mix"}, "garden")
    assert ran == ["data://garden/energy/2025/energy_mix"]
    with pytest.raises(SystemExit, match="can't be rebuilt"):
        stage_compare.rebuild_old({"namespace": "energy", "old_version": "2025", "short_name": "other"}, "garden")


def test_pr_open_keeps_a_branch_named_on_purpose():
    run = {"short_name": "demo_data", "branch": "shared-with-grapher"}
    assert stage_pr.chosen_branch({**run, "branch_requested": True}) == "shared-with-grapher"
    assert stage_pr.chosen_branch({**run, "branch_requested": False}) == "update-demo-data"


def test_a_shortname_shared_by_two_tables_maps_within_its_own_table():
    rows = [
        (1, "coal", "Coal", 10, "2024", 2, "grapher/energy/2024/mix/annual#coal"),
        (2, "coal", "Coal", 10, "2024", 2, "grapher/energy/2024/mix/monthly#coal"),
        (11, "coal", "Coal", 20, "2025", 0, "grapher/energy/2025/mix/annual#coal"),
        (12, "coal", "Coal", 20, "2025", 0, "grapher/energy/2025/mix/monthly#coal"),
    ]
    variables = pd.DataFrame(
        rows, columns=["id", "shortName", "name", "dataset_id", "version", "charts", "catalogPath"]
    )
    assert stage_staging.shortname_mapping(variables, "2025")["mappings"] == {"10": {1: 11, 2: 12}}


def test_pr_open_commits_only_the_updates_own_files():
    run = {
        "namespace": "ns", "new_version": "2026", "short_name": "demo",
        "snapshots": ["snapshot://ns/2025/demo.csv", "snapshot://other/2024/deflator.xlsx"],
        "companions": ["data://garden/ns/2025/deflator_series"],
    }  # fmt: skip
    changed = [
        "dag/main.yml",
        "dag/archive/main.yml",
        "snapshots/ns/2026/demo.csv.dvc",
        "snapshots/ns/2026/demo.py",
        "snapshots/other/2026/deflator.xlsx.dvc",
        "snapshots/ns/2026/unrelated.csv.dvc",
        "etl/steps/data/garden/ns/2026/demo.py",
        "etl/steps/data/garden/ns/2026/demo.meta.yml",
        "etl/steps/data/garden/ns/2026/demo_helpers/shared.py",
        "etl/steps/data/garden/ns/2026/demolition.py",
        "etl/steps/data/garden/ns/2026/deflator_series.py",
        "etl/steps/data/garden/ns/2026/another_dataset.py",
        "etl/helpers.py",
    ]
    assert stage_pr.update_files(run, changed, read=lambda path: "") == [
        "dag/main.yml",
        "etl/steps/data/garden/ns/2026/deflator_series.py",
        "etl/steps/data/garden/ns/2026/demo.meta.yml",
        "etl/steps/data/garden/ns/2026/demo.py",
        "snapshots/ns/2026/demo.csv.dvc",
        "snapshots/ns/2026/demo.py",
        "snapshots/other/2026/deflator.xlsx.dvc",
    ]


def test_pr_open_commits_the_viz_and_export_steps_the_dag_diff_adds_and_shared_files():
    run = {"namespace": "who", "new_version": "2026", "short_name": "growth", "snapshots": []}
    own = [
        "etl/steps/data/garden/who/2026/growth.py",
        "etl/steps/data/garden/who/2026/shared.meta.yml",
        "etl/steps/export/github/who/2026/growth_files.py",
        "etl/steps/viz/static/who/2026/height_for_age.py",
        "etl/steps/viz/static/who/2026/shared.py",
    ]
    others = [
        "etl/steps/data/garden/who/2026/height_for_age.py",  # the viz step's name, but a data step the diff doesn't add
        "etl/steps/viz/static/oecd/2026/shared.py",
        "etl/steps/viz/static/who/2026/someone_elses.py",
    ]
    diff = "+  viz://static/who/2026/height_for_age:\n+  export://github/who/2026/growth_files:\n"
    assert stage_pr.update_files(run, own + others, diff, read=lambda path: "") == own


def test_stages_that_use_staging_load_no_config_before_they_point_it_there():
    # etl.config reads STAGING once, when first imported: too early, and `staging_env` refuses to go on.
    for path in sorted(_scripts_dir().glob("stage_*.py")):
        if "staging_env(" in path.read_text():
            code = f"import sys; sys.path.insert(0, {str(path.parent)!r}); import {path.stem}; print('etl.config' in sys.modules)"
            result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
            assert result.stdout.strip() == "False", f"{path.stem} loads etl.config when imported"


def test_pr_open_commits_the_snapshot_scripts_etl_update_copied(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_pr, "ROOT", tmp_path)
    old_files = [
        "other/2024/deflator.xlsx.dvc",
        "other/2024/deflator.py",
        "other/2024/hens.py",
        "gcp/2024/budget_national.xlsx.dvc",
        "gcp/2024/global_carbon_budget.py",
        "plain/2024/rates.csv.dvc",
    ]
    for name in old_files:
        path = tmp_path / "snapshots" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("")
    run = {
        "namespace": "ns", "new_version": "2026", "short_name": "demo",
        "snapshots": ["snapshot://other/2024/deflator.xlsx", "snapshot://plain/2024/rates.csv"],
    }  # fmt: skip
    own = [
        "snapshots/gcp/2026/budget_national.xlsx.dvc",
        "snapshots/gcp/2026/global_carbon_budget.py",  # the folder's only script, under another name
        "snapshots/other/2026/deflator.py",
        "snapshots/other/2026/deflator.xlsx.dvc",
        "snapshots/plain/2026/rates.csv.dvc",
    ]
    # Another dataset's scripts: one the closest name rules out, one beside a snapshot that never had a script.
    others = ["snapshots/other/2026/hens.py", "snapshots/plain/2026/someone_elses.py"]
    diff = "+      - snapshot://gcp/2026/budget_national.xlsx\n"
    assert stage_pr.update_files(run, own + others, diff, read=lambda path: "") == own


def test_an_mdim_with_an_old_variable_in_any_slot_is_listed():
    views = pd.DataFrame(
        [
            {
                "slug": "a",
                "config": '{"dimensions": [{"property": "y", "variableId": 11}, {"property": "x", "variableId": 4}]}',
            },
            {"slug": "a", "config": '{"dimensions": [{"property": "y", "variableId": 11}]}'},
            {"slug": "b", "config": '{"dimensions": [{"property": "color", "variableId": 5}]}'},
        ]
    )
    assert stage_staging.mdims_on_old_variables(views, {4, 5}) == {"a": 1, "b": 1}


def test_pr_commit_refuses_when_other_files_are_already_staged(monkeypatch):
    import types

    answers = {("branch", "--show-current"): "b", ("diff", "--cached", "--name-only"): "dag/main.yml\nsomeone/else.py"}
    monkeypatch.setattr(stage_pr, "git", lambda *args, check=True: answers.get(args, ""))
    args = types.SimpleNamespace(message="m", paths=["dag/main.yml"], apply=True)
    with pytest.raises(SystemExit, match="someone/else.py"):
        stage_pr.commit({"branch": "b"}, args)


def test_pr_open_commits_the_helpers_steps_import_and_the_steps_the_dag_diff_adds():
    run = {
        "namespace": "cyber",
        "new_version": "2026",
        "short_name": "attacks",
        "snapshots": ["snapshot://cyber/2025/attacks.csv"],
    }
    changed = [
        "dag/cyber.yml",
        "etl/steps/data/garden/cyber/2026/attacks.py",
        "etl/steps/data/garden/cyber/2026/shared.py",
        "etl/steps/data/garden/cyber/2026/unrelated_helper.py",
        "etl/steps/data/garden/other/2026/derived.py",
        "etl/steps/data/garden/other/2026/someone_elses.py",
    ]
    diff = "+  data://grapher/cyber/2026/attacks:\n+      - data://garden/other/2026/derived\n"
    sources = {"etl/steps/data/garden/cyber/2026/attacks.py": "from .shared import clean\n"}
    found = stage_pr.update_files(run, changed, diff, read=lambda path: sources.get(path, ""))
    assert found == [
        "dag/cyber.yml",
        "etl/steps/data/garden/cyber/2026/attacks.py",
        "etl/steps/data/garden/cyber/2026/shared.py",
        "etl/steps/data/garden/other/2026/derived.py",
    ]


def test_rebuild_old_uses_the_private_scheme_of_a_private_dataset(monkeypatch):
    import etl.dag_helpers

    ran = []
    dag = {"data-private://garden/bmi/2025/prices": set(), "data-private://meadow/bmi/2025/prices": set()}
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda: dag)
    monkeypatch.setattr(
        stage_compare.subprocess, "run", lambda cmd, **kw: ran.append(cmd[1]) or type("R", (), {"returncode": 0})()
    )
    stage_compare.rebuild_old({"namespace": "bmi", "old_version": "2025", "short_name": "prices"}, "garden")
    assert ran == ["data-private://meadow/bmi/2025/prices", "data-private://garden/bmi/2025/prices"]


def test_the_handoff_finds_mdims_by_any_slot_of_their_views():
    views = pd.DataFrame(
        [
            {"slug": "a", "published": 1, "config": '{"dimensions": [{"property": "x", "variableId": 7}]}'},
            {"slug": "a", "published": 1, "config": '{"dimensions": [{"property": "size", "variableId": 7}]}'},
            {"slug": "b", "published": 0, "config": '{"dimensions": [{"property": "y", "variableId": 8}]}'},
        ]
    )
    assert stage_handoff.views_naming(views, {7}).to_dict("records") == [{"slug": "a", "published": 1}]


def test_step_uri_uses_the_dags_scheme_and_refuses_a_step_it_doesnt_have():
    run = {"namespace": "bmi", "new_version": "2026", "old_version": "2025", "short_name": "prices"}
    dag = {"data-private://garden/bmi/2026/prices": set(), "data://meadow/bmi/2026/prices": set()}
    assert run_state.step_uri(run, "garden", dag=dag) == "data-private://garden/bmi/2026/prices"
    assert run_state.step_uri(run, "meadow", dag=dag) == "data://meadow/bmi/2026/prices"
    with pytest.raises(run_state.RunError, match="is in the active DAG"):
        run_state.step_uri(run, "grapher", dag=dag)


def test_checks_run_the_private_garden_step(monkeypatch, tmp_path):
    ran = []
    monkeypatch.setattr(stage_checks, "step_uri", lambda run, channel: f"data-private://{channel}/bmi/2026/prices")
    monkeypatch.setattr(
        stage_checks.subprocess,
        "run",
        lambda cmd, **kw: ran.append(cmd[1]) or type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})(),
    )
    stage_checks.run_garden({}, tmp_path / "log")
    assert ran == ["data-private://garden/bmi/2026/prices"]


def test_checks_run_the_garden_step_whatever_dot_env_prefers(monkeypatch, tmp_path):
    environments = []
    monkeypatch.setenv("PREFER_DOWNLOAD", "1")
    monkeypatch.setattr(stage_checks, "step_uri", lambda run, channel: f"data://{channel}/energy/2026/energy_mix")
    monkeypatch.setattr(
        stage_checks.subprocess,
        "run",
        lambda cmd, **kw: (
            environments.append((kw.get("env") or {}).get("PREFER_DOWNLOAD"))
            or type("R", (), {"returncode": 0, "stdout": "", "stderr": ""})()
        ),
    )
    # A downloaded build logs no harmonization warning and runs no sanity check.
    stage_checks.run_garden({}, tmp_path / "log")
    assert environments == ["0"]


def test_a_renamed_index_level_is_reported_not_a_crash():
    old = _table([{"location": "A", "date": 2020, "x": 1}], ["location", "date"])
    new = _table([{"country": "A", "year": 2020, "x": 1}], ["country", "year"])
    result = stage_compare.compare_tables(old, new)
    assert result["index_changed"] == [["location", "date"], ["country", "year"]]
    assert "entities_added" not in result and result["latest"]["time"] == "2020"


def test_a_resume_must_be_the_same_update():
    saved = {"namespace": "ns", "short_name": "demo", "old_version": "2025-01-01", "new_version": "2026-01-01"}
    assert stage_start.resume_mismatch(saved, "ns", "2025-01-01", "demo") is None
    assert stage_start.resume_mismatch(saved, "ns", "2026-01-01", "demo") is None  # after bump, the DAG's latest
    assert "not from 2025-06-01" in stage_start.resume_mismatch(saved, "ns", "2025-06-01", "demo")
    assert "not other/demo" in stage_start.resume_mismatch(saved, "other", "2025-01-01", "demo")


def test_saved_run_needs_a_progress_file(tmp_path):
    (tmp_path / "run.json").write_text('{"namespace": "ns"}')
    assert stage_start.saved_run(tmp_path) is None
    (tmp_path / "progress.md").write_text("- [ ] [1] x\n")
    assert stage_start.saved_run(tmp_path) == {"namespace": "ns"}


DRY_RUN_OWN = """\
2026-12-14 17:42:50 [info     ] Updating snapshot://ns/2025/demo.xlsx to version 2026.
2026-12-14 17:42:50 [info     ] Updating data://meadow/ns/2025/demo to version 2026.
2026-12-14 17:42:50 [info     ] Updating data://garden/ns/2025/demo to version 2026.
2026-12-14 17:42:50 [info     ] Updating data://grapher/ns/2025/demo to version 2026.
"""
RUN = {"namespace": "ns", "old_version": "2025", "short_name": "demo", "snapshots": ["snapshot://ns/2025/demo.xlsx"]}


def test_a_dry_run_of_only_the_datasets_own_chain_needs_no_approval():
    assert stage_bump.dry_run_scope(DRY_RUN_OWN, {**RUN, "companions": []}, ["etl", "update"]) == []


def test_a_dry_run_that_bumps_another_dataset_asks_for_approval():
    log = DRY_RUN_OWN + "x [info] Updating data://garden/other/2025/consumer to version 2026.\n"
    reasons = stage_bump.dry_run_scope(log, RUN, ["etl", "update"])
    assert len(reasons) == 1 and "data://garden/other/2025/consumer" in reasons[0]


def test_a_latest_consumer_rewired_by_the_dry_run_asks_for_approval():
    # `etl update` logs a `latest` step without "to version": it is still a consumer the bump rewires.
    log = DRY_RUN_OWN + "x [info] Updating viz://chart/ns/latest/demo_chart (by simply updating the DAG).\n"
    reasons = stage_bump.dry_run_scope(log, RUN, ["etl", "update"])
    assert len(reasons) == 1 and "viz://chart/ns/latest/demo_chart" in reasons[0]


def test_a_same_named_step_at_another_version_or_namespace_is_not_the_datasets_own():
    assert not stage_bump.own_step("data://garden/ns/2024/demo", "ns", "2025", {"demo"})
    assert not stage_bump.own_step("data://garden/elsewhere/2025/demo", "ns", "2025", {"demo"})
    assert stage_bump.own_step("snapshot://ns/2025/demo.xlsx", "ns", "2025", {"demo"})


def test_companions_direct_only_and_an_unreadable_dry_run_ask_for_approval():
    with_companion = {**RUN, "companions": ["data://garden/ns/2025/demo_aggregations"]}
    assert any("companions" in r for r in stage_bump.dry_run_scope(DRY_RUN_OWN, with_companion, ["etl"]))
    assert any("--direct-only" in r for r in stage_bump.dry_run_scope(DRY_RUN_OWN, RUN, ["etl", "--direct-only"]))
    assert stage_bump.dry_run_scope("nothing here", RUN, ["etl"])


# Grouped updates and survey-shaped tables (lessons from the first real run)


def test_compare_reads_a_categorical_date_index_and_a_group_entity_and_sees_rows_only_added():
    def table(dates, groups, values):
        index = pd.MultiIndex.from_arrays(
            [pd.Categorical(dates), pd.Categorical(groups)], names=["date", "group"]
        )  # ISO strings in an unordered categorical, as `safe_types=False` reads them
        return pd.DataFrame({"worried": values}, index=index)

    old = table(["2025-12-31", "2025-12-31"], ["All", "18-29"], [40.0, 30.0])
    new = table(
        ["2025-12-31", "2025-12-31", "2026-07-08", "2026-07-08"],
        ["All", "18-29", "All", "18-29"],
        [40.0, 30.0, 45.0, 35.0],
    )
    result = stage_compare.compare_tables(old, new)
    assert result["time"] == [["2025-12-31", "2025-12-31"], ["2025-12-31", "2026-07-08"]]
    assert result["entity_times_added"] == [("18-29", "2026-07-08"), ("All", "2026-07-08")]
    assert "latest" in result
    text = stage_compare.render_dataset(
        "garden", {"versions": ["a", "b"], "tables_added": [], "tables_removed": [], "tables": {"t": result}}
    )
    assert "values only added" in text and "changed values" not in text


def test_start_reads_every_dataset_a_group_issue_names():
    body = "Update AI survey data:\n- artificial_intelligence/*/yougov_job_automation\n- artificial_intelligence/*/yougov_robots\n"
    assert stage_start.datasets_named(body) == ["yougov_job_automation", "yougov_robots"]
    assert stage_start.datasets_named("```\n/update-dataset monthly_revenue operating_data\n```") == [
        "monthly_revenue",
        "operating_data",
    ]


@pytest.fixture
def start(workbench, monkeypatch):
    """Run the `start` stage on a small DAG, without git, GitHub, the pipeline overview or the network."""
    import types

    import etl.dag_helpers

    dag = {}
    for name in ("robots", "automation", "jobs"):
        dag[f"data://garden/ai/2025-01-01/{name}"] = {f"snapshot://ai/2025-01-01/{name}.csv"}
    # A derived dataset: no snapshot of its own, and an input outside the group.
    dag["data://garden/ai/2025-01-01/doubling_times"] = {"data://garden/ai/2024-01-01/computers"}
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda *args, **kwargs: dag)
    monkeypatch.setattr(stage_start, "git", lambda *args: "master")
    monkeypatch.setattr(stage_start, "print_schedule", lambda *args: None)
    monkeypatch.setattr(stage_start, "print_tracking_issues", lambda *args: None)
    monkeypatch.setattr(stage_start.first_message, "write", lambda *args: "First message")
    done = types.SimpleNamespace(returncode=0, stdout="", stderr="")
    monkeypatch.setattr(stage_start, "subprocess", types.SimpleNamespace(run=lambda *args, **kwargs: done))
    return stage_start.main


def test_start_relinks_a_saved_run_that_joins_a_group(start):
    start(["robots", "--branch", "data-x"])
    run_state.update_run("robots", new_version="2025-06-01", pr=7)  # started on an earlier day
    start(["robots", "automation"])
    robots, automation = run_state.read_run("robots"), run_state.read_run("automation")
    assert "ai/2025-01-01/automation.csv" in robots["etl_update_command"]
    for field in ("group", "etl_update_command", "new_version", "branch", "branch_requested"):
        assert robots[field] == automation[field], field
    assert robots["branch"] == "data-x" and robots["branch_requested"]
    assert robots["pr"] == 7 and robots["old_version"] == "2025-01-01"


def test_a_groups_command_also_starts_from_a_derived_dataset(start):
    start(["robots", "doubling_times"])
    for name in ("robots", "doubling_times"):
        command = run_state.read_run(name)["etl_update_command"].split()
        assert [word for word in command if "://" in word] == [
            "snapshot://ai/2025-01-01/robots.csv",
            "data://garden/ai/2025-01-01/doubling_times",
        ]


def test_start_keeps_the_group_of_a_resumed_run(start):
    start(["robots", "automation"])
    run_state.update_run("robots", new_version="2025-06-01")
    run_state.update_run("automation", new_version="2025-06-01")
    start(["robots"])
    start(["automation", "robots"])
    robots = run_state.read_run("robots")
    assert robots["new_version"] == "2025-06-01" and robots["group"] == ["robots", "automation"]


def test_start_refuses_to_group_a_dataset_that_was_already_updated(start):
    start(["robots"])
    run_state.update_run("robots", bumped=True)
    with pytest.raises(SystemExit, match="already ran for robots"):
        start(["robots", "automation"])
    assert "group" not in run_state.read_run("robots")


def test_start_asks_for_a_branch_when_saved_runs_disagree(start):
    start(["robots", "--branch", "data-x"])
    start(["automation", "--branch", "data-y"])
    with pytest.raises(SystemExit, match="data-x, data-y"):
        start(["robots", "automation"])
    start(["robots", "automation", "--branch", "data-y"])
    assert run_state.read_run("robots")["branch"] == "data-y"


@pytest.mark.parametrize("left", [["robots", "automation"], ["robots", "--fresh"]])
def test_bump_refuses_a_group_that_one_of_its_datasets_left(start, monkeypatch, left):
    start(["robots", "automation", "jobs"])
    start(left)
    run_state.update_run("robots", bumped=True)
    monkeypatch.setattr(stage_bump.subprocess, "run", lambda *args, **kwargs: pytest.fail("ran etl update"))
    with pytest.raises(run_state.RunError, match="robots is no longer in the group"):
        stage_bump.main(["jobs", "--apply"])


def test_bump_runs_a_groups_update_once_even_if_a_members_checks_failed(start, monkeypatch):
    start(["robots", "automation"])
    run_state.update_run("robots", bumped=True)
    checked = []
    monkeypatch.setattr(stage_bump.subprocess, "run", lambda *args, **kwargs: pytest.fail("ran etl update"))
    monkeypatch.setattr(stage_bump, "checks", lambda run, args: checked.append(run["short_name"]))
    assert stage_bump.main(["automation", "--apply"]) == 0
    assert checked == ["automation"]


def test_a_groups_dry_run_counts_every_members_chain_as_its_own():
    log = DRY_RUN_OWN + "x [info] Updating data://garden/ns/2025/other to version 2026.\n"
    assert stage_bump.dry_run_scope(log, {**RUN, "group": ["demo", "other"]}, ["etl"]) == []


# Lessons from the first run of the stage scripts on a real update


def test_pr_push_names_its_destination_and_checks_the_remote_ref_itself(monkeypatch):
    calls = []
    answers = {
        ("rev-parse", "HEAD"): "abc123",
        ("ls-remote", "origin", "refs/heads/data-x"): "abc123\trefs/heads/data-x",
    }
    monkeypatch.setattr(stage_pr, "git", lambda *args, check=True: calls.append(args) or answers.get(args, ""))
    assert stage_pr.push("data-x", set_upstream=True)
    # With push.default=upstream, `git push origin data-x` would update the branch data-x tracks.
    assert ("push", "-u", "origin", "data-x:refs/heads/data-x") in calls
    answers[("ls-remote", "origin", "refs/heads/data-x")] = "fff999\trefs/heads/data-x"
    assert not stage_pr.push("data-x")


def test_pr_open_adopts_a_branch_that_isnt_master_instead_of_cutting_a_new_one(monkeypatch, tmp_path):
    import types

    ran = []
    answers = {
        ("branch", "--show-current"): "data-yougov",
        ("ls-files", "-m", "-o", "--exclude-standard"): "dag/ai.yml",
        ("rev-parse", "HEAD"): "init1",
        ("ls-remote", "origin", "refs/heads/data-yougov"): "init1\trefs/heads/data-yougov",
    }
    monkeypatch.setattr(stage_pr, "git", lambda *args, check=True: answers.get(args, ""))
    recorded = {}
    monkeypatch.setattr(stage_pr, "update_run", lambda name, **fields: recorded.update({name: fields}))
    open_prs = []

    def run_command(cmd, **kw):
        ran.append(cmd)
        stdout = json.dumps(open_prs) if cmd[:3] == ["gh", "pr", "list"] else '{"number": 7}'
        return types.SimpleNamespace(returncode=0, stdout=stdout, stderr="")

    monkeypatch.setattr(stage_pr.subprocess, "run", run_command)
    run = {"namespace": "ai", "old_version": "2026-03-23", "new_version": "2026-12-14", "short_name": "robots",
           "group": ["robots", "automation"]}  # fmt: skip
    args = types.SimpleNamespace(apply=True, base="skill-stack", trailer=[])
    assert stage_pr.open_pr(run, args) == 0
    assert not any("etl" in str(cmd[0]) and "pr" in cmd for cmd in ran)  # no `etl pr`: it can't adopt a branch
    create = next(cmd for cmd in ran if cmd[:3] == ["gh", "pr", "create"])
    assert create[create.index("--base") + 1] == "skill-stack" and create[create.index("--head") + 1] == "data-yougov"
    assert "robots, automation" in create[create.index("--title") + 1]
    # The PR is the group's, so every member's run gets it, not only the one named.
    shared = {"branch": "data-yougov", "pr": 7, "init_commit": "init1"}
    assert recorded == {"robots": shared, "automation": shared}

    # `etl pr --worktree` already opened the branch's PR: a second `gh pr create` would fail after the push.
    ran.clear()
    recorded.clear()
    open_prs.append({"number": 7, "baseRefName": "master"})
    assert stage_pr.open_pr(run, args) == 0
    assert not any(cmd[:3] == ["gh", "pr", "create"] for cmd in ran)
    assert recorded == {"robots": shared, "automation": shared}


def test_pr_open_commits_a_helper_imported_with_plain_import():
    run = {"namespace": "ai", "new_version": "2026", "short_name": "robots", "snapshots": []}
    changed = ["etl/steps/data/meadow/ai/2026/robots.py", "etl/steps/data/meadow/ai/2026/shared.py"]
    sources = {"etl/steps/data/meadow/ai/2026/robots.py": "import shared\nimport pandas as pd\n"}
    found = stage_pr.update_files(run, changed, read=lambda path: sources.get(path, ""))
    assert "etl/steps/data/meadow/ai/2026/shared.py" in found


def test_handoff_flags_no_differences_once_the_old_version_left_the_dag():
    run = {"namespace": "ai", "old_version": "2026-03-23", "short_name": "robots"}
    caveat = stage_handoff.data_diff_caveat(run, "✅ No differences found", mentions=lambda pattern: [])
    assert caveat and "nothing to compare" in caveat and "changes.md" in caveat
    in_dag = lambda pattern: ["dag/ai.yml:3: data://garden/ai/2026-03-23/robots"]  # noqa: E731
    assert stage_handoff.data_diff_caveat(run, "✅ No differences found", mentions=in_dag) is None
    assert stage_handoff.data_diff_caveat(run, "⚠️ 3 tables changed", mentions=lambda pattern: []) is None


def test_handoff_coverage_reads_date_and_group_levels():
    index = pd.DataFrame({"date": ["2025-12-31", "2026-07-08"], "group": ["All adults", "18-29"]})
    years, entities = stage_handoff.time_and_entities(index)
    assert years == [2025, 2026] and entities == {"All adults", "18-29"}
    assert stage_handoff.time_and_entities(pd.DataFrame({"country": ["A"], "year": [2000]})) == ([2000, 2000], {"A"})
    assert stage_handoff.is_empty(None) and stage_handoff.is_empty([]) and not stage_handoff.is_empty(0)


def test_checks_say_na_when_there_is_nothing_to_audit(tmp_path, monkeypatch):
    import types

    step = tmp_path / "garden/ai/2026/robots"
    step.parent.mkdir(parents=True)
    step.with_suffix(".py").write_text("def run():\n    tb = load()\n")
    monkeypatch.setattr(stage_checks, "garden_step", lambda run: step)
    monkeypatch.setattr(stage_checks, "workbench", lambda short_name: tmp_path)
    monkeypatch.setattr(stage_checks, "run_garden", lambda run, log: pytest.fail("nothing to run"))
    run = {"short_name": "robots"}
    assert stage_checks.sanity(run, types.SimpleNamespace()) == 0
    assert "N/A" in (tmp_path / "sanity_checks.md").read_text()
    monkeypatch.setattr(stage_checks, "garden_entities", lambda run: set())
    assert stage_checks.harmonization(run, types.SimpleNamespace(no_rerun=True)) == 0
    assert "N/A" in (tmp_path / "harmonization_audit.md").read_text()


def test_preflight_carried_numbers_come_from_prose_and_catch_ranges():
    text = (
        "meta:\n  origin:\n    date_published: '2026-01-07'\n"
        "    description: |-\n      Each wave asks 460 - 568 adults whether they worry. Results are weighted.\n"
    )
    assert stage_preflight.number_sentences(text) == ["Each wave asks 460 - 568 adults whether they worry."]
    meta = "tables:\n  t:\n    variables:\n      v:\n        description_key:\n          - Samples range from 1001 to 1085 people.\n"
    assert stage_preflight.number_sentences(meta) == ["Samples range from 1001 to 1085 people."]


def test_preflight_reads_only_the_runs_own_files_and_reports_permanent_redirects(tmp_path, monkeypatch):
    import types

    monkeypatch.setattr(stage_preflight, "ROOT", tmp_path)
    folder = tmp_path / "snapshots/ai/2026"
    folder.mkdir(parents=True)
    for name in ("robots.xlsx.dvc", "automation.xlsx.dvc", "someone_else.csv.dvc"):
        (folder / name).write_text("meta: {}\n")
    names = stage_preflight.own_names({"short_name": "robots", "group": ["robots", "automation"], "snapshots": []})
    assert [p.name for p in stage_preflight.metadata_files("ai", "2026", names)] == [
        "automation.xlsx.dvc",
        "robots.xlsx.dvc",
    ]
    moved = types.SimpleNamespace(url="https://new.org/page", history=[types.SimpleNamespace(status_code=301)])
    temporary = types.SimpleNamespace(url="https://new.org/page", history=[types.SimpleNamespace(status_code=302)])
    assert stage_preflight.moved_to(moved) == "https://new.org/page" and stage_preflight.moved_to(temporary) is None


def test_staging_affected_charts_is_empty_without_old_variables():
    assert stage_staging.affected_charts(None, []).empty


def test_preflight_reads_the_extent_of_a_table_with_dates(tmp_path, monkeypatch):
    from owid.catalog import Dataset, Table

    # The catalog stores date strings as an unordered categorical, which has no min or max.
    tb = Table({"country": ["France", "Spain"], "date": ["2026-05-01", "2025-03-01"], "share": [1.0, 2.0]})
    tb = tb.astype({"date": "category"}).set_index(["country", "date"])
    tb.metadata.short_name = "robots"
    ds = Dataset.create_empty(tmp_path / "data/garden/ai/2026/robots")
    ds.metadata.short_name = "robots"
    ds.add(tb)
    ds.save()
    monkeypatch.setattr(stage_preflight, "ROOT", tmp_path)
    text = stage_preflight.data_extent("ai", "2026", "robots")
    assert text == "- The new data: `robots`: 2 entities, 2025-03-01 to 2026-05-01"


def test_preflight_chart_texts_list_pins_and_say_when_staging_is_unreachable(monkeypatch):
    run = {"namespace": "ai", "old_version": "2026-03-23", "new_version": "2026-12-14", "short_name": "robots",
           "branch": "data-x"}  # fmt: skip
    long_note = "A note that runs well past three hundred characters. " * 8
    rows = pd.DataFrame(
        [
            {
                "id": 6985,
                "slug": "worry",
                "published": 1,
                "title": "Worry",
                "subtitle": "Share.",
                "note": long_note,
                "min_time": None,
                "max_time": 2178,
            },
            # A NULL beside filled rows reads back as NaN.
            {
                "id": 7001,
                "slug": "jobs",
                "published": 1,
                "title": float("nan"),
                "subtitle": float("nan"),
                "note": float("nan"),
                "min_time": float("nan"),
                "max_time": float("nan"),
            },
            {"id": 7002, "slug": "draft", "published": 0, "title": "A draft", "subtitle": None, "note": None,
             "min_time": None, "max_time": None},
        ]
    )  # fmt: skip
    queries = []
    env = type("Env", (), {"read_sql": lambda self, q, params=None: queries.append(q) or rows})()
    monkeypatch.setattr(run_state, "staging_env", lambda branch: env)
    text = stage_preflight.chart_texts(run)
    # A column the schema doesn't have would fail every run into the "read by hand" fallback below.
    for alias, model in (("cc", gm.ChartConfig), ("c", gm.Chart)):
        used = set(re.findall(rf"\b{alias}\.(\w+)", queries[0]))
        assert used and used <= set(model.__table__.columns.keys())
    assert "6985 `worry`" in text and "maxTime 2178" in text and "subtitle: Share." in text
    assert "7001 `jobs`: (title from the indicator)" in text and "nan" not in text
    # 6b-docs checks every sentence, so a note is printed whole; and a chart left out is said to be.
    assert " ".join(long_note.split()) in text
    assert (
        "7002" not in text.split("Not listed")[0]
        and "Not listed: 1 draft chart(s) on the old version (ids 7002)" in text
    )

    def unreachable(branch):
        raise run_state.RunError("no staging server")

    monkeypatch.setattr(run_state, "staging_env", unreachable)
    text = stage_preflight.chart_texts(run)
    assert "RunError" in text and "production configs by hand" in text


def test_handoff_ranks_the_most_viewed_pages_across_a_group(monkeypatch):
    views = {"robots": [("r1", 50), ("shared", 90)], "automation": [("a1", 70), ("shared", 90)]}
    monkeypatch.setattr(
        stage_handoff,
        "top_pages",
        lambda env, run, n=5: pd.DataFrame(
            [{"slug": s, "kind": "chart", "views_365d": v} for s, v in views[run["short_name"]]]
        ),
    )
    run = {"short_name": "robots", "group": ["robots", "automation"]}
    pages = stage_handoff.group_top_pages(None, run, n=3, read=lambda m: {"short_name": m})
    assert list(pages["slug"]) == ["shared", "a1", "r1"]


# After the merge


def _production(monkeypatch, tmp_path, sync="success", state="MERGED", live="2026-07-08"):
    steps = {"build-etl": "success", "sync-charts-to-production": sync}
    statuses = [{"context": f"{stage_handoff.DEPLOY}/{k}", "state": v} for k, v in steps.items()]
    statuses.append({"context": stage_handoff.DEPLOY, "state": sync})
    monkeypatch.setattr(
        stage_handoff,
        "gh_json",
        lambda *args: (
            {"statuses": statuses} if args[0] == "api" else {"state": state, "mergeCommit": {"oid": "a" * 40}}
        ),
    )
    ends = {"automation": "2026-07-08", "robots": "2026-06-24"}
    monkeypatch.setattr(stage_handoff, "latest_period", lambda run: ends[run["short_name"]])
    monkeypatch.setattr(stage_handoff, "read_run", lambda short_name: {"short_name": short_name})
    monkeypatch.setattr(stage_handoff, "live_period", lambda slug: {"a": live, "r": "2026-06-24"}[slug])
    monkeypatch.setattr(stage_handoff, "workbench", lambda short_name: tmp_path)
    code = stage_handoff.production(
        {"short_name": "automation", "pr": 7, "top_pages": {"a": "automation", "r": "robots"}}
    )
    report = tmp_path / "production.md"
    return code, report.read_text() if report.exists() else ""


def test_production_compares_each_live_chart_with_its_own_dataset(monkeypatch, tmp_path):
    code, report = _production(monkeypatch, tmp_path)
    assert code == 0 and report.count("like the dataset") == 2
    _, report = _production(monkeypatch, tmp_path, live="2026-01-07")
    assert "ends at 2026-01-07, but the dataset reaches 2026-07-08" in report


def test_production_waits_for_the_merge_and_the_chart_sync(monkeypatch, tmp_path):
    assert _production(monkeypatch, tmp_path, state="OPEN") == (1, "")
    code, report = _production(monkeypatch, tmp_path, sync="pending")
    assert code == 1 and "Not checked" in report


def test_last_period_reads_years_and_days():
    assert stage_handoff.last_period(pd.DataFrame({"Entity": ["A", "A"], "Year": [2022, 2023]})) == "2023"
    assert stage_handoff.last_period(pd.DataFrame({"Day": ["2026-01-07", "2026-07-08"]})) == "2026-07-08"
    assert (
        stage_handoff.last_period(pd.DataFrame({"date": pd.Categorical(["2026-07-08", "2025-01-01"])})) == "2026-07-08"
    )
    assert stage_handoff.last_period(pd.DataFrame({"Entity": ["A"]})) is None


def test_production_falls_back_to_the_end_period_the_handoff_saved(monkeypatch, tmp_path):
    _production(monkeypatch, tmp_path)  # sets the stand-ins
    monkeypatch.setattr(stage_handoff, "latest_period", lambda run: None)  # the worktree's built data is gone
    run = {"short_name": "automation", "pr": 7, "top_pages": {"a": "automation"}}
    stage_handoff.production({**run, "latest_periods": {"automation": "2026-07-08"}})
    assert "like the dataset" in (tmp_path / "production.md").read_text()


# Lessons of a run on a large dataset: checks that passed without checking, and results cut without saying so.


def test_gh_calls_leave_out_the_token_that_dot_env_put_in_the_environment(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("OTHER=1\nGITHUB_TOKEN='from-the-file'\n")
    # The ETL's token, loaded by `etl.config`, would replace gh's own login.
    assert "GITHUB_TOKEN" not in run_state.gh_env({"GITHUB_TOKEN": "from-the-file", "PATH": "/bin"}, env_file)
    # A token the shell exported itself is the login there.
    assert run_state.gh_env({"GITHUB_TOKEN": "from-the-shell"}, env_file)["GITHUB_TOKEN"] == "from-the-shell"
    assert run_state.gh_env({"GITHUB_TOKEN": "x"}, tmp_path / "missing")["GITHUB_TOKEN"] == "x"


def test_gh_runs_with_the_environment_as_it_is_when_it_has_no_login_of_its_own(monkeypatch):
    import types

    calls = []

    def fake_run(command, **kw):
        calls.append(kw.get("env"))
        return types.SimpleNamespace(
            returncode=run_state.GH_NEEDS_LOGIN if len(calls) == 1 else 0, stdout="", stderr=""
        )

    monkeypatch.setenv("GITHUB_TOKEN", "t")
    monkeypatch.setattr(run_state.subprocess, "run", fake_run)
    assert run_state.gh("pr", "view").returncode == 0
    assert len(calls) == 2 and calls[1] is None


def test_every_gh_call_of_the_skill_goes_through_the_helper():
    for path in sorted(_scripts_dir().glob("*.py")):
        if path.name != "run_state.py":
            assert not re.search(r"""\[\s*["']gh["']""", path.read_text()), f"{path.name} calls gh directly"


def test_pr_body_says_ghs_error_instead_of_raising(workbench, monkeypatch):
    import types

    (workbench / "robots").mkdir()
    (workbench / "robots" / "pr_body.md").write_text("> _Written by Claude X — @someone at the wheel._\n\nSummary.\n")
    failed = types.SimpleNamespace(returncode=1, stdout="", stderr="your token lacks the read:org scope")
    monkeypatch.setattr(stage_pr, "gh", lambda *args: failed)
    with pytest.raises(SystemExit, match="read:org"):
        stage_pr.body({"short_name": "robots", "pr": 7}, types.SimpleNamespace(apply=True))


def test_a_long_list_is_cut_on_the_terminal_with_a_count_and_the_file():
    report = "\n".join(["## Charts", "- Pinned (30):", *[f"  - chart {n}" for n in range(30)], "- Next", "  - one"])
    shown = run_state.shorten(report, "staging_verify.md", limit=5)
    assert "  - chart 4" in shown and "  - chart 5" not in shown
    assert "  - … and 25 more in staging_verify.md" in shown
    # Lists of other levels, and short ones, are left alone.
    assert shown.endswith("- Next\n  - one")
    assert run_state.shorten("- a\n- b", "f.md", limit=5) == "- a\n- b"


def test_the_staging_reports_hold_every_line():
    # A slice with a fixed length is how a list of 29 became 25 with nothing said: the file gets all, `shorten` trims
    # what is printed, and says so.
    source = (_scripts_dir() / "stage_staging.py").read_text()
    assert not re.search(r"(?<!sha)\[:\d+\]|\.head\(\d+\)", source)  # a short commit hash is no list
    assert "print(shorten(report, path))" in source


def test_the_inputs_of_the_datasets_own_new_step_arent_another_datasets_lines():
    diff = "\n".join(
        [
            "--- a/dag/main.yml",
            "+++ b/dag/main.yml",
            "@@ -10,0 +11,5 @@",
            "+  data://garden/ns/2026-01-01/demo:",
            "+    - data://garden/regions/2023-01-01/regions",
            "+    - data://garden/demography/2024-07-15/population",
            "+    - data://meadow/ns/2026-01-01/demo",
            "+  data://garden/other/2020-01-01/thing:",
            "+    - data://garden/regions/2023-01-01/regions",
        ]
    )
    found = dag_checks.unrelated_dag_changes(diff, ["demo", "2026-01-01"])
    assert found == ["+  data://garden/other/2020-01-01/thing:", "+    - data://garden/regions/2023-01-01/regions"]


def test_bump_lists_each_steps_metadata_for_the_outdated_practices_check(tmp_path, monkeypatch):
    garden = tmp_path / "etl/steps/data/garden/ns/2026"
    garden.mkdir(parents=True)
    for name in ("demo.py", "demo.meta.yml", "demo.countries.json"):
        (garden / name).write_text("")
    monkeypatch.setattr(stage_bump, "ROOT", tmp_path)
    # Some rules read the metadata: listing only the `.py` files, the check passes without having read it.
    assert stage_bump.new_step_files("ns", "2026") == [
        "etl/steps/data/garden/ns/2026/demo.meta.yml",
        "etl/steps/data/garden/ns/2026/demo.py",
    ]


OLD_DVC = """# Learn more at:
# http://docs.owid.io
meta:
  origin:
    # NOTE: the producer replaces this file in place at each release.
    title: Aid
    date_published: "2026-04-16"  # NOTE: the April release
    url_main: https://example.org/a#b
    license:
      name: CC BY 4.0
outs:
  - md5: abc
"""
NEW_DVC = """meta:
  origin:
    title: Aid
    date_published: '2026-04-16'
    url_main: https://example.org/a#b
    date_accessed: 2026-12-15
    license:
      name: CC BY 4.0
"""


def test_the_comments_of_an_old_dvc_go_back_next_to_their_field():
    text, placed, unplaced = stage_bump.copy_comments(OLD_DVC, NEW_DVC)
    lines = text.splitlines()
    assert lines[:2] == ["# Learn more at:", "# http://docs.owid.io"]
    assert (
        lines[lines.index("    title: Aid") - 1]
        == "    # NOTE: the producer replaces this file in place at each release."
    )
    assert "    date_published: '2026-04-16'  # NOTE: the April release" in lines
    assert "    url_main: https://example.org/a#b" in lines  # a `#` inside a URL is no comment
    assert (placed, unplaced) == (4, [])
    # Running it again changes nothing.
    assert stage_bump.copy_comments(OLD_DVC, text) == (text, 0, [])


def test_a_comment_whose_field_is_gone_is_said_not_dropped(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_bump, "ROOT", tmp_path)
    (tmp_path / "old.dvc").write_text("meta:\n  origin:\n    # NOTE: check the embargo date\n    embargo: 2026\n")
    (tmp_path / "new.dvc").write_text("meta:\n  origin:\n    title: Aid\n")
    notes = stage_bump.notes_in(tmp_path / "old.dvc", copy_to=tmp_path / "new.dvc")
    said = stage_bump.restore_dvc_comments(notes)
    assert said == [
        "couldn't place in new.dvc (its field changed or repeats): copy by hand: # NOTE: check the embargo date"
    ]
    assert "NOTE" not in (tmp_path / "new.dvc").read_text()


def test_a_sanity_function_is_catalogued_once_with_what_it_asserts(tmp_path, monkeypatch):
    monkeypatch.setattr(stage_bump, "ROOT", tmp_path)
    step = tmp_path / "etl/steps/data/garden/ns/2026/demo.py"
    step.parent.mkdir(parents=True)
    step.write_text(
        "from shared import sanity_check_inputs\n\n\ndef run():\n    sanity_check_inputs(tb)\n    sanity_check_outputs(tb)\n"
        '\n\ndef sanity_check_outputs(tb):\n    """Shares add up to 100."""\n    assert True\n'
    )
    found = stage_bump.sanity_in(step)
    # The call to a function the file defines isn't a second site; the call to an imported one is the only trace.
    assert [(s["line"], s["asserts"]) for s in found] == [(5, ""), (9, "Shares add up to 100.")]


def _snapshot(path, version, md5):
    import types

    def pull(force=False):
        raise AssertionError("an identical file needs no download")

    return types.SimpleNamespace(path=path, pull=pull, m=types.SimpleNamespace(version=version, outs=[{"md5": md5}]))


def test_identical_snapshot_files_are_reported_as_identical(tmp_path):
    old, new = (_snapshot(tmp_path / f"{v}.zip", v, "same-md5") for v in ("2025", "2026"))
    result = stage_compare.compare_snapshot_pair(old, new, "aid.zip")
    assert result["identical"] == "same-md5" and "note" not in result
    text = stage_compare.render_snapshots([result])
    assert "Identical bytes to 2025" in text and 'isn\'t "no new data"' in text
    # Before `etls` ran there is nothing to compare, and that is said too.
    new.m.outs = None
    assert "no `outs` yet" in stage_compare.compare_snapshot_pair(old, new, "aid.zip")["note"]


def test_the_tables_inside_a_zip_are_compared(tmp_path):
    import zipfile

    snaps = []
    for version, rows in (("2025", "A;2023;1\n"), ("2026", "A;2023;1\nA;2024;2\n")):
        path = tmp_path / f"{version}.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data/aid.csv", "country;year;aid\n" + rows)
            archive.writestr("readme.pdf", "not a table")
        snaps.append(_snapshot(path, version, f"md5-{version}"))
    result = stage_compare.compare_snapshot_pair(*snaps, "aid.zip")
    assert result["sheets"]["data/aid.csv"]["rows"] == [1, 2]
    assert result["sheets"]["data/aid.csv"]["entity_times_added"] == [("A", "2024")]
    assert result["unread"] == ["readme.pdf"]
    assert "Not read (not tables): `readme.pdf`" in stage_compare.render_snapshots([result])


def test_rebuild_old_builds_whatever_dot_env_prefers(monkeypatch):
    import etl.dag_helpers

    environments = []
    monkeypatch.setenv("PREFER_DOWNLOAD", "1")
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda: {"data://garden/energy/2025/energy_mix": set()})
    monkeypatch.setattr(
        stage_compare.subprocess,
        "run",
        lambda cmd, **kw: environments.append(kw["env"]["PREFER_DOWNLOAD"]) or type("R", (), {"returncode": 0})(),
    )
    run = {"namespace": "energy", "old_version": "2025", "short_name": "energy_mix"}
    # With PREFER_DOWNLOAD=1, `etlr --force --only` fetches the published dataset: no rebuild at all.
    stage_compare.rebuild_old(run, "garden")
    assert environments == ["0"]


def _save_dataset(path, values):
    from owid.catalog import Dataset, Table

    tb = Table({"country": ["A", "A", "B"], "year": [2022, 2023, 2023], "aid": values}).set_index(["country", "year"])
    tb.metadata.short_name = "aid"
    ds = Dataset.create_empty(path)
    ds.metadata.short_name = "aid"
    ds.add(tb)
    ds.save()


def test_rebuild_old_says_what_the_rebuild_changed_in_the_old_version(tmp_path, monkeypatch):
    import etl.dag_helpers

    built = tmp_path / "data/garden/agency/2025/aid"
    _save_dataset(built, [1.0, 2.0, 3.0])
    monkeypatch.setattr(stage_compare, "ROOT", tmp_path)
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda: {"data://garden/agency/2025/aid": set()})

    def rebuild(cmd, **kw):
        # A regression in shared code blanks two values. The new version would have it too, so the comparison of
        # the two rebuilds shows nothing: only the build that was on disk still has them.
        _save_dataset(built, [1.0, None, None])
        return type("R", (), {"returncode": 0})()

    monkeypatch.setattr(stage_compare.subprocess, "run", rebuild)
    drift = stage_compare.rebuild_old({"namespace": "agency", "old_version": "2025", "short_name": "aid"}, "garden")
    assert drift["tables"]["aid"]["lost"] == {"aid": 2} and drift["tables"]["aid"]["gained"] == {}
    text = "\n".join(stage_compare.render_old_build("garden", drift))
    assert "1 indicator(s) lost non-null values in the rebuild: `aid` (2)" in text
    assert "a regression shows nothing" in text


def test_a_rebuild_that_changes_nothing_says_so():
    drift = {"built": "2026-07-27", "tables": {"aid": stage_compare.values_drift({"indicators": {}, "columns_added": [], "columns_removed": []})}}  # fmt: skip
    assert stage_compare.render_old_build("garden", drift) == [
        "- The old version's build on disk (from 2026-07-27) against its rebuild: no difference."
    ]


def test_a_warning_the_step_turns_off_is_computed_or_said_to_be_unchecked():
    empty = {key: [] for key, _ in stage_checks.SECTIONS}
    code = "tb = paths.regions.harmonize_names(tb, warn_on_unused_countries=False)\n"
    mapping = {"France": "France", "Example Fund": "Example Fund"}
    # The step's log can never hold the "unused" warning, so an empty section there proves nothing.
    audit = dict(empty)
    not_checked = stage_checks.silenced_sections(audit, code, mapping, [], {"France", "Spain"})
    assert audit["unused"] == ["Example Fund"] and not_checked["unused"].startswith("computed")
    report = stage_checks.render_audit(audit, [], not_checked)
    assert "## Unused mappings (1)" in report and "`Example Fund`" in report

    audit = dict(empty)
    not_checked = stage_checks.silenced_sections(audit, code, mapping, [], None)
    report = stage_checks.render_audit(audit, [], not_checked)
    assert "## Not checked" in report and "warn_on_unused_countries=False" in report and "no meadow dataset" in report
    # A step that silences nothing leaves the audit to the log.
    assert stage_checks.silenced_sections(dict(empty), "harmonize_names(tb)\n", mapping, [], {"France"}) == {}


def test_text_values_reads_categories_and_strings_only():
    assert stage_checks.text_values(pd.Series(["A", "B", None])) == {"A", "B"}
    assert stage_checks.text_values(pd.Series(["A", "B"], dtype="category")) == {"A", "B"}
    assert stage_checks.text_values(pd.Series([1.0, 2.0])) == set()


def test_the_harmonization_audit_stops_only_on_what_the_old_version_didnt_have():
    empty = {key: [] for key, _ in stage_checks.SECTIONS}
    targets = [
        {"target": "Club members", "sources": ["Club", "Club (all)"]},
        {"target": "Northern donors", "sources": ["North"]},
    ]
    old_mapping = {"Club": "Club members", "North": "Northern donors"}
    audit = {
        **empty,
        "targets_not_canonical": list(targets),
        "output_not_canonical": ["Club members", "Northern donors"],
    }
    carried = stage_checks.carried_over(audit, old_mapping, [], {"Club members", "Northern donors"})
    report = stage_checks.render_audit(audit, [], {}, carried, "2026-07-27")
    # Everything was accepted in an earlier update: counted, listed last, and no stop.
    head, tail = report.split(stage_checks.CARRIED)
    assert "nothing blocks" in head and "2 targets not in" in head and "`Northern donors`" not in head
    assert "`Northern donors` <- `North`" in tail
    assert "new source names mapped to targets accepted earlier: `Club (all)` -> `Club members`" in head

    audit = {
        **empty,
        "targets_not_canonical": list(targets),
        "output_not_canonical": ["Northern donors", "Southern donors"],
    }
    carried = stage_checks.carried_over(audit, {"Club": "Club members"}, [], {"Northern donors"})
    report = stage_checks.render_audit(audit, [], {}, carried, "2026-07-27")
    head = report.split(stage_checks.CARRIED)[0]
    assert "stop and decide" in head and "`Northern donors` <- `North`" in head and "`Southern donors`" in head
    assert "new in this version (1)" in head

    # Without the old version on disk nothing can be called carried over, and the audit says so.
    audit = {**empty, "output_not_canonical": ["Northern donors"]}
    report = stage_checks.render_audit(audit, [], {}, stage_checks.carried_over(audit, None, None, None))
    assert "stop and decide" in report and "so every entry counts as new" in report


def test_the_sanity_log_lists_info_lines_that_say_what_the_step_did_to_the_data():
    finding = stage_checks.FINDING
    assert finding.search("[info] Setting to missing the totals of 2010 and 2020")
    assert finding.search("[info] 12 rows removed: no donor code")
    assert not finding.search("[info] Loading meadow dataset")


def test_preflight_strips_the_emphasis_around_a_markdown_link():
    clean = stage_preflight.clean_url
    assert clean("https://example.org/a.html)_") == "https://example.org/a.html"
    assert clean("https://example.org/a.html)**") == "https://example.org/a.html"
    assert clean("https://example.org/wiki/A_(b)") == "https://example.org/wiki/A_(b)"
    assert clean("https://example.org/a_") == "https://example.org/a_"


def test_an_unchanged_release_date_is_right_when_the_file_is_the_same():
    origin = {"date_published": "2026-04-16", "date_accessed": "2026-12-15"}
    (same,) = stage_preflight.dvc_findings(origin, {"date_published": "2026-04-16", "license": "x"}, same_file=True)
    assert "as it should be" in same and "another channel" in same
    (changed,) = stage_preflight.dvc_findings(origin, {"date_published": "2026-04-16", "license": "x"})
    assert "set the producer's release date" in changed


def test_a_failed_upsert_says_what_its_error_asks_for():
    (advice,) = stage_staging.upsert_advice("pymysql.err.OperationalError: (1054, \"Unknown column 'licenses'\")")
    assert "Merge master" in advice
    assert stage_staging.upsert_advice("Traceback ...") == ["Read the log: the step itself failed."]


def test_the_upgraders_warnings_and_narrative_charts_reach_the_report():
    logged = [
        {"log_level": "info", "event": "Affected narrative charts:"},
        {"log_level": "info", "event": "  - Narrative chart 12: aid-since-1960"},
        {"log_level": "warning", "event": "Narrative chart 12 (aid-since-1960) overrides user-facing text"},
    ]
    assert stage_staging.narrative_charts_named(logged) == ["12: aid-since-1960"]
    assert stage_staging.upgrader_warnings(logged) == [
        "- The upgrader's warnings (1):",
        "  - Narrative chart 12 (aid-since-1960) overrides user-facing text",
    ]
    assert stage_staging.upgrader_warnings(logged[:2]) == []


def test_a_commit_says_how_the_staging_build_of_the_previous_push_went():
    report = stage_pr.build_report
    assert report("abc1234567890", "success", "") == "Staging build of the previous push (abc1234567): success."
    failed = report("abc1234567890", "failure", "https://buildkite.example/1")
    assert "Read it now" in failed and "merge master" in failed and "https://buildkite.example/1" in failed
    assert "as expected" in report("abc1234567890", "failure", "https://buildkite.example/1", first_push=True)


def test_pr_open_ends_its_commits_with_the_trailers_given(monkeypatch):
    import types

    commits = []
    answers = {("branch", "--show-current"): "data-aid", ("ls-files", "-m", "-o", "--exclude-standard"): "dag/aid.yml",
               ("rev-parse", "HEAD"): "init1", ("ls-remote", "origin", "refs/heads/data-aid"): "init1\trefs"}  # fmt: skip

    def git(*args, check=True):
        if args[0] == "commit":
            commits.append(args)
        return answers.get(args, "")

    monkeypatch.setattr(stage_pr, "git", git)
    monkeypatch.setattr(stage_pr, "update_run", lambda name, **fields: None)
    monkeypatch.setattr(stage_pr, "gh", lambda *args: types.SimpleNamespace(returncode=0, stdout='[{"number": 7, "baseRefName": "master"}]' if args[1] == "list" else '{"number": 7}', stderr=""))  # fmt: skip
    run = {"namespace": "agency", "old_version": "2025", "new_version": "2026", "short_name": "aid"}
    trailer = "Co-Authored-By: Someone <someone@example.org>"
    assert stage_pr.open_pr(run, types.SimpleNamespace(apply=True, base="master", trailer=[trailer])) == 0
    assert len(commits) == 2 and all(commit[commit.index("--trailer") + 1] == trailer for commit in commits)


def test_the_pr_body_leaves_out_what_the_old_version_already_had_and_lists_partial_items(workbench):
    folder = workbench / "aid"
    folder.mkdir()
    (folder / "harmonization_audit.md").write_text(
        "# Harmonization audit (5c)\n\n**Verdict:** nothing blocks.\nAlready in 2025: 2 targets.\n\n## Notes\n\n- a note\n\n"
        f"{stage_checks.CARRIED} 2025 (accepted in earlier updates)\n\n### Targets (2)\n\n- `Club members` <- `Club`\n"
    )
    progress.init("aid")
    progress.tick("aid", "6b", "typos clean; style: the script's whitespace pass", partial="the style guide pass")
    body = "\n\n".join(stage_pr.body_sections({"short_name": "aid"}, folder))
    assert "a note" in body and "Club members" not in body
    assert "- `[6b]` done in part: the style guide pass" in body.split("## Open items")[1]


def test_an_item_done_in_part_stays_listed_until_it_is_finished(workbench, capsys):
    progress.init("aid")
    progress.tick("aid", "6b", "typos: clean", partial="/check-metadata-style: only its whitespace pass ran")
    assert progress.partials("aid") == [("6b", "/check-metadata-style: only its whitespace pass ran")]
    assert "List it under 'Still open'" in capsys.readouterr().out
    update_step.status("aid")
    assert "Done in part: [6b] /check-metadata-style: only its whitespace pass ran" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        progress.check("aid", "handoff")  # other items are open; the partial one is listed, not counted as open
    out = capsys.readouterr().out
    assert "Done in part" in out and "[6b] not done" in out
    assert "[6b]" not in out.split("Done in part")[0].split("Open (")[1]
    with pytest.raises(SystemExit, match="--partial"):
        progress.tick("aid", "6b", "x | partial: smuggled in")
    # Finishing the item clears it.
    progress.tick("aid", "6b", "both skills ran: no finding left")
    assert progress.partials("aid") == []


def test_ticking_an_item_that_names_a_skill_reminds_of_partial(workbench, capsys):
    progress.init("aid")
    assert progress.skills_named("Run `/check-metadata-typos` and `/check-metadata-style` on the new steps") == [
        "check-metadata-typos",
        "check-metadata-style",
    ]
    assert progress.skills_named("Run `etl update` with the `bump` stage") == []
    progress.tick("aid", "6b", "ran the script")
    assert "--partial" in capsys.readouterr().out
    progress.tick("aid", "6", "N/A, the dataset has no grapher step")
    assert "--partial" not in capsys.readouterr().out


def test_the_checklist_opens_the_pr_before_the_fixes_and_asks_for_etl_approve():
    items, checkpoints = progress.checklist()
    ids = [progress.item_id(text) for text in items]
    # Fixes made before the PR's first commit are hidden from the PR's link to the changes after it.
    assert ids.index("1") < ids.index("2") < ids.index("1a-bis")
    assert ids.index("approve") < checkpoints["handoff"]


def test_start_saves_what_the_previous_updates_pr_left_open(tmp_path, monkeypatch):
    import types

    overview = (
        "- Owners: A\n"
        "- Garden step created (the last update): abc1234 2026-07-27 Someone — 📊 Update aid (#6524)\n"
        "- Last commits touching the chain's files:\n"
    )
    body = (
        "## Summary\nNew year.\n\n<details><summary>Harmonization audit</summary>\nlong list\n</details>\n\n"
        "## Not covered in this PR\n- The index is in constant prices: left for the topic owner.\n\n"
        "## Per-step\nboilerplate\n"
    )
    asked = []

    def fake_gh(*args):
        asked.append(args)
        return types.SimpleNamespace(
            returncode=0, stdout=json.dumps({"title": "Update aid", "url": "u", "body": body}), stderr=""
        )

    monkeypatch.setattr(stage_start, "gh", fake_gh)
    said = stage_start.save_previous_update(overview, tmp_path)
    assert asked[0][:3] == ("pr", "view", "6524") and "PR #6524" in said
    text = (tmp_path / "previous_update.md").read_text()
    assert "left for the topic owner" in text and "New year." in text
    assert "long list" not in text and "boilerplate" not in text
    # Without a PR number, or when gh fails, it says so and writes nothing misleading.
    assert "by hand" in stage_start.save_previous_update(
        "- Garden step created (the last update): abc Someone — x\n", tmp_path
    )
    monkeypatch.setattr(
        stage_start, "gh", lambda *a: types.SimpleNamespace(returncode=1, stdout="", stderr="no access")
    )
    assert "couldn't read PR #6524 (no access)" in stage_start.save_previous_update(overview, tmp_path)


def test_a_pr_body_without_such_headings_is_kept_whole():
    assert stage_start.carried_sections("Just a paragraph.\n\nAnd another.") == "Just a paragraph.\n\nAnd another."
    assert stage_start.carried_sections("") == "(The PR has no description.)"


def test_the_handoff_of_a_group_checks_every_dataset(monkeypatch):
    import types

    def check(command, **kw):
        name = command[3]
        return types.SimpleNamespace(
            returncode=int(name == "b"), stdout="Open (1):\n  - [6b]" if name == "b" else "", stderr=""
        )

    monkeypatch.setattr(stage_handoff.subprocess, "run", check)
    # The hand-off covers the whole group, so one dataset's open audits hold it back whichever member is named.
    assert stage_handoff.open_before_handoff(["a", "b"]) == {"b": "Open (1):\n  - [6b]"}
    assert stage_handoff.open_before_handoff(["a"]) == {}


def test_start_keeps_the_lessons_log_and_lists_what_it_deletes(tmp_path, capsys):
    folder = tmp_path / "aid"
    (folder / "docs").mkdir(parents=True)
    (folder / "lessons.md").write_text("Start: 18:56")
    (folder / "changes.md").write_text("old")
    stage_start.clear_workbench(folder)
    assert [p.name for p in folder.iterdir()] == ["lessons.md"]
    out = capsys.readouterr().out
    assert "changes.md, docs" in out and "Kept: lessons.md" in out
    stage_start.clear_workbench(tmp_path / "missing")


def test_only_a_harmonization_call_can_silence_a_harmonization_warning():
    arguments = stage_checks.SILENCERS["missing"]
    per_capita = "tb = paths.regions.harmonize_names(tb)\ntb = add_per_capita(tb, warn_on_missing_countries=False)\n"
    assert stage_checks.silenced_by(per_capita, arguments) is None
    one_of_two = "a = harmonize_names(a)\nb = geo.harmonize_countries(df=b, warn_on_missing_countries=False)\n"
    assert stage_checks.silenced_by(one_of_two, arguments) == (
        "`warn_on_missing_countries=False` in 1 of its 2 harmonization calls"
    )


def test_raw_files_are_compared_by_label_and_by_value():
    old = pd.DataFrame({
        "code": ["A1", "A2", "A1", "A2"], "type": ["I. Grants", "II. Loans"] * 2,
        "year": [2022, 2022, 2023, 2023], "amount": [1.0, 2.0, 3.0, None],
    })  # fmt: skip
    new = old.assign(type=["I. Grants", "III. Loans"] * 2, amount=[1.0, 2.5, 3.0, 4.0])
    result = stage_compare.describe_pair(old, new)
    assert result["labels"] == {"type": {"added": ["III. Loans"], "removed": ["II. Loans"]}}
    # Matched on the code, which didn't change, so a relabeled category isn't a lost row.
    assert result["values"]["key"] == ["code", "year"] and result["values"]["rows_only_old"] == 0
    assert result["values"]["by_time"] == {"2022": [1, 2], "2023": [1, 2]}
    text = stage_compare.render_snapshots(
        [{"file": "aid.csv", "old_version": "1", "new_version": "2", "sheets": {"": result}}]
    )
    assert "Labels added in `type` (1): `III. Loans`" in text and "2022: 1 of 2, 2023: 1 of 2" in text


def test_a_wide_raw_file_counts_changes_per_year_column():
    old = pd.DataFrame({"country": ["A", "B"], "2022": [1.0, 2.0], "2023": [3.0, 4.0]})
    values = stage_compare.raw_value_changes(old, old.assign(**{"2023": [3.0, 5.0]}))
    assert values["by_time"] == {"2023": [1, 2]}


def test_raw_rows_that_nothing_identifies_are_said_to_be_uncompared():
    frame = pd.DataFrame({"country": ["A", "A"], "year": [2022, 2022], "amount": [1.0, 2.0]})
    text = "\n".join(stage_compare.render_raw_values(stage_compare.raw_value_changes(frame, frame)))
    assert "Values not compared" in text


def test_an_edit_is_reported_by_indicator_and_entity_year(tmp_path):
    _save_dataset(tmp_path / "before", [1.0, 2.0, None])
    _save_dataset(tmp_path / "after", [1.0, None, 3.0])
    edit = stage_compare.edit_changes(tmp_path / "before", tmp_path / "after")
    assert edit["tables"]["aid"]["indicators"] == {"aid": {"lost": [("A", "2023")], "gained": [("B", "2023")]}}
    text = stage_compare.render_edit("garden", edit)
    assert "Values lost in `aid` (1 entity-years each): A 2023" in text
    _save_dataset(tmp_path / "same", [1.0, 2.0, None])
    same = stage_compare.edit_changes(tmp_path / "before", tmp_path / "same")
    assert "No value, column or table changed." in stage_compare.render_edit("garden", same)


@pytest.mark.parametrize("built_from, stale", [("current code", False), ("old code", True)])
def test_a_build_older_than_its_code_is_not_compared(tmp_path, monkeypatch, built_from, stale):
    from owid.catalog import Dataset

    import etl.dag_helpers
    import etl.steps

    built = tmp_path / "data/garden/agency/2026/aid"
    _save_dataset(built, [1.0, 2.0, 3.0])
    ds = Dataset(built)
    ds.metadata.source_checksum = built_from
    ds.save()
    monkeypatch.setattr(stage_compare, "ROOT", tmp_path)
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda: {"data://garden/agency/2026/aid": set()})
    step = type("Step", (), {"checksum_input": lambda self: "current code"})()
    monkeypatch.setattr(etl.steps, "parse_step", lambda uri, dag: step)
    problem = stage_compare.stale_build({"namespace": "agency", "new_version": "2026", "short_name": "aid"}, "garden")
    assert ("--rebuild-new" in problem) if stale else (problem is None)


def test_a_rebuild_entry_goes_only_when_all_its_steps_are_archived():
    stage_archive = importlib.import_module("stage_archive")
    entries = {
        "2026-01-01-finished": ["data://garden/agency/2025/aid"],
        "2026-01-02-shared": ["data://garden/agency/2025/aid", "data://garden/agency/2025/trade"],
        "2026-01-03-other": ["data://garden/agency/2024/debt"],
    }
    found = stage_archive.finished_rebuilds(entries, {"data://garden/agency/2025/trade"}, "agency/2025/aid")
    assert len(found) == 1 and "2026-01-01-finished" in found[0]


def test_a_commit_without_apply_lists_what_is_ready_and_what_was_never_pushed(monkeypatch):
    answers = {
        "ls-files": "etl/steps/new.py", "diff": "3\t1\tetl/steps/aid.py", "log": "abc123 Fix aid",
    }  # fmt: skip
    calls = []

    def git(*args, check=True):
        calls.append(args[0])
        return answers[args[0]]

    monkeypatch.setattr(stage_pr, "git", git)
    monkeypatch.setattr(stage_pr, "remote_head", lambda branch: "fff")
    text = stage_pr.ready_to_commit("update-aid", [])
    assert "nothing committed yet (2 file(s))" in text and "etl/steps/aid.py (+3 -1)" in text
    assert "etl/steps/new.py (new)" in text and "Committed but not pushed (1)" in text
    assert not {"add", "commit", "push"} & set(calls)


def test_codex_and_the_final_commit_come_after_the_sign_off():
    items, checkpoints = progress.checklist()
    ids = [progress.item_id(text) for text in items]
    handoff, merge = checkpoints["handoff"], checkpoints["merge"]
    assert max(ids.index(i) for i in ("7-anomalist", "7-prose", "6c-bis", "approve")) < handoff
    assert handoff <= ids.index("qa") < ids.index("commit-final") < ids.index("archive") < ids.index("10") < merge
    assert ids.index("articles") >= merge


def test_the_hand_off_counts_what_changed_in_each_chart_and_approves_nothing(tmp_path):
    path = tmp_path / "chart_changes.md"
    commands = []

    def report(command, **kwargs):
        commands.append((command, kwargs["env"]["STAGING"]))
        charts = [{"status": s} for s in ("visible", "hidden", "unchanged", "unchanged")]
        path.with_suffix(".json").write_text(json.dumps({"charts": charts, "unchanged": [7], "order_is_exact": False}))
        return type("R", (), {"returncode": 0})()

    lines = stage_handoff.chart_changes("update-aid", path, run=report)
    assert "4 to review: 1 changed in the view they open on, 1 only in what they don't show" in lines[0]
    assert "approximate order" in lines[0] and "approve the 1 unchanged" in lines[1]
    assert [(c[1:3], s) for c, s in commands] == [(["approve", "--report"], "update-aid")]

    failed = lambda *a, **k: type("R", (), {"returncode": 1, "stderr": "no staging server", "stdout": ""})()  # noqa: E731
    (line,) = stage_handoff.chart_changes("update-aid", path, run=failed)
    assert line.startswith("NOT COMPARED") and "no staging server" in line and "still pending" in line


def test_the_first_message_says_what_to_read_and_what_could_not_be_opened(tmp_path, monkeypatch):
    first_message = importlib.import_module("first_message")
    table = {
        "table": "aid", "title": "", "dimensions": ["donor", "year"],
        "indicators": [("net", "Value", "US$"), ("gross", "Value", "US$"), ("share", "Share of income", "%")],
    }  # fmt: skip
    docs = [
        {"url": "https://agency.example/rules", "role": "metadata", "status": "unreachable", "title": ""},
        {"url": "https://agency.example/license", "role": "license", "status": "ok", "title": "Terms"},
        {"url": "https://agency.example/aid", "role": "url_main", "status": "ok", "title": "Aid\n statistics"},
    ]
    monkeypatch.setattr(first_message, "organization", lambda path: ([table], None))
    monkeypatch.setattr(first_message, "documents", lambda step: (docs, None))
    said = first_message.write("agency", "2025", "aid", tmp_path)
    assert "2 document(s) read, 1 that COULDN'T BE OPENED" in said
    text = (tmp_path / "first_message.md").read_text()
    assert "One row per donor, year; 3 indicator(s)" in text
    # Two indicators share a title, so their short names tell them apart.
    assert "`net` (US$)" in text and "Share of income (%)" in text
    read, unread = text.split("### Couldn't be opened")
    assert read.index("[Aid statistics](https://agency.example/aid)") < read.index("[Terms]")
    assert "https://agency.example/rules" in unread and "https://agency.example/rules" not in read


def test_the_first_message_says_when_it_could_not_look(tmp_path, monkeypatch):
    first_message = importlib.import_module("first_message")
    monkeypatch.setattr(first_message, "organization", lambda path: ([], "no credentials"))
    monkeypatch.setattr(first_message, "documents", lambda step: ([], "`prepare.py` failed"))
    first_message.write("agency", "2025", "aid", tmp_path)
    text = (tmp_path / "first_message.md").read_text()
    assert "NOT READ: no credentials" in text and "NOT FETCHED: `prepare.py` failed" in text


def test_pages_with_an_image_of_the_data_and_no_link_to_a_chart_are_read_too():
    found = [
        {"filename": "a.png", "places": [{"surface_id": "doc-1", "slug": "linked"}]},
        {"filename": "b.png", "places": [{"surface_id": "doc-2", "slug": "image-only"}, {"surface_id": "doc-1", "slug": "linked"}]},
    ]  # fmt: skip
    assert stage_staging.unlinked_pages(found, {"doc-1"}) == {"doc-2": "image-only"}


def test_a_failed_image_search_is_not_reported_as_no_image(workbench, monkeypatch):
    run = {"namespace": "agency", "new_version": "2026", "short_name": "aid"}
    (workbench / "aid").mkdir(parents=True, exist_ok=True)
    failed = lambda *a, **k: type("R", (), {"returncode": 1, "stderr": "No topic tags found", "stdout": ""})()  # noqa: E731
    monkeypatch.setattr(stage_staging.subprocess, "run", failed)
    assert stage_staging.static_images(run) == ["- Static images NOT searched: No topic tags found"]


def test_every_item_points_at_a_section_that_exists():
    for key in update_step.ITEM_FILES:
        where = update_step.where_to_read(key)
        assert ", lines " in where, f"{key}: no section of {update_step.ITEM_FILES[key]} starts with its step or title"
    assert '"5c) Country harmonization audit"' in update_step.where_to_read("5c")
    assert '"6b) Metadata quality checks' in update_step.where_to_read("6b-docs")
    assert '"1a-bis) ' in update_step.where_to_read("1a-bis") and '"1) ' not in update_step.where_to_read("1a-bis")


def test_a_section_ends_where_the_next_begins():
    text = "# File\n\n## 1) One\na\n### Inside\nb\n## 2) Two\nc\n"
    assert update_step.sections(text) == [("1) One", 3, 6), ("2) Two", 7, 8)]
