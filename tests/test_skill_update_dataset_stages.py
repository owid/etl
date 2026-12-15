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


def test_a_sheet_in_one_file_only_is_described_too(tmp_path):
    import types

    snaps = []
    for version, sheets in (("2025", ["data", "old"]), ("2026", ["data", "new"])):
        path = tmp_path / f"{version}.xlsx"
        with pd.ExcelWriter(path) as writer:
            for sheet in sheets:
                pd.DataFrame({"country": ["A"], sheet: [1]}).to_excel(writer, sheet_name=sheet, index=False)
        snaps.append(types.SimpleNamespace(path=path, m=types.SimpleNamespace(version=version)))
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
    for stage in ("bump", "staging", "pr"):
        assert not any(f"update_step.py {stage}:" in entry for entry in allowed), stage
    for stage, (module, _) in update_step.STAGES.items():
        if stage not in ("bump", "staging", "pr"):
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
    """Run the `start` stage on a DAG of three datasets, without git, GitHub or the pipeline overview."""
    import types

    import etl.dag_helpers

    dag = {}
    for name in ("robots", "automation", "jobs"):
        dag[f"data://garden/ai/2025-01-01/{name}"] = {f"snapshot://ai/2025-01-01/{name}.csv"}
    monkeypatch.setattr(etl.dag_helpers, "load_dag", lambda *args, **kwargs: dag)
    monkeypatch.setattr(stage_start, "git", lambda *args: "master")
    monkeypatch.setattr(stage_start, "print_schedule", lambda *args: None)
    monkeypatch.setattr(stage_start, "print_tracking_issues", lambda *args: None)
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
    args = types.SimpleNamespace(apply=True, base="skill-stack")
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
    run = {"namespace": "ai", "old_version": "2026-03-23", "short_name": "robots", "branch": "data-x"}
    rows = pd.DataFrame(
        [
            {
                "id": 6985,
                "slug": "worry",
                "title": "Worry",
                "subtitle": "Share.",
                "note": None,
                "min_time": None,
                "max_time": 2178,
            },
            # A NULL beside filled rows reads back as NaN.
            {
                "id": 7001,
                "slug": "jobs",
                "title": float("nan"),
                "subtitle": float("nan"),
                "note": float("nan"),
                "min_time": float("nan"),
                "max_time": float("nan"),
            },
        ]
    )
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
