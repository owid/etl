"""Guards for the scripts that replaced hand-written work in `/update-dataset`: the DAG block rewritten by `bump` and
`archive` (`dag_edit.py`), the group totals check (`group_totals.py`) and the article edits (`article_edits.py`).

Fictional steps, tables and documents; no network or database.
"""

import importlib
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / ".claude/skills/update-dataset/scripts"
sys.path.insert(0, str(SCRIPTS))
article_edits = importlib.import_module("article_edits")
dag_checks = importlib.import_module("dag_checks")
dag_edit = importlib.import_module("dag_edit")
group_totals = importlib.import_module("group_totals")
run_state = importlib.import_module("run_state")
stage_archive = importlib.import_module("stage_archive")
stage_bump = importlib.import_module("stage_bump")

OLD, NEW = "2025-01-01", "2026-01-01"
RUN = {
    "namespace": "agency", "short_name": "aid", "old_version": OLD, "new_version": NEW,
    "snapshots": [f"snapshot://agency/{OLD}/aid_raw.csv"],
}  # fmt: skip
is_old, is_new = dag_edit.own_steps(RUN, OLD), dag_edit.own_steps(RUN, NEW)

BEFORE = f"""steps:
  # Trade
  data://garden/agency/2024-01-01/trade:
    - snapshot://agency/2024-01-01/trade.csv

  # Aid from the agency
  data://grapher/agency/{OLD}/aid:
    - data://garden/agency/{OLD}/aid:
      # Income groups as of the release
      - data://garden/wb/2024-07-01/income_groups
      - data://meadow/agency/{OLD}/aid:
        - snapshot://agency/{OLD}/aid_raw.csv  # by hand
      - data://garden/other/2023-01-01/deflator:
        - snapshot://other/2023-01-01/deflator.csv

  # War
  data://garden/war/2024-01-01/deaths: []
"""
FLAT = f"""
  # Aid from the agency
  data://meadow/agency/{NEW}/aid:
    - snapshot://agency/{NEW}/aid_raw.csv
  data://garden/agency/{NEW}/aid:
    - data://meadow/agency/{NEW}/aid
    - data://garden/other/2023-01-01/deflator
    - data://garden/wb/2024-07-01/income_groups
  data://grapher/agency/{NEW}/aid:
    - data://garden/agency/{NEW}/aid
"""
INCLUDE = "\ninclude:\n  - dag/other.yml\n"


def renewed(text: str) -> str:
    return text.replace(f"agency/{OLD}/aid", f"agency/{NEW}/aid")


def test_flat_entries_are_nested_and_the_rest_of_the_file_is_untouched():
    text = BEFORE + FLAT + INCLUDE
    result = dag_edit.nest(text, is_new)
    assert dag_edit.graph_of(result) == dag_edit.graph_of(text)
    assert result.startswith(BEFORE) and result.endswith(INCLUDE)
    assert dag_checks.flat_entries(result, "agency", NEW, "aid") == []
    assert result.count("# Aid from the agency") == 2  # one above each version's block
    assert dag_edit.nest(result, is_new) == result


def test_the_new_block_takes_the_old_ones_slot_and_only_the_version_changes():
    """The old order, the comments, and the input that only the old block declared all survive."""
    result, notes = dag_edit.replace_old(BEFORE + FLAT + INCLUDE, is_old, is_new)
    assert result == renewed(BEFORE) + INCLUDE
    assert notes == [
        "declared data://garden/other/2023-01-01/deflator again in the new block: only the old one declared it"
    ]


def test_a_flat_old_block_goes_whole():
    old_flat = FLAT.replace(NEW, OLD)
    text = "steps:" + old_flat + "\n  # War\n  data://garden/war/2024-01-01/deaths: []\n" + FLAT
    text = text.replace("    - data://garden/other/2023-01-01/deflator\n", "")
    result, _ = dag_edit.replace_old(text, is_old, is_new)
    assert OLD not in result and result.index("aid") < result.index("war")
    assert result.count("# Aid from the agency") == 1


def test_a_comment_with_no_place_in_the_new_block_is_reported():
    text = BEFORE.replace(
        "      - data://meadow",
        "      # Drop once fixed\n      - data://garden/agency/2020-01-01/patch\n      - data://meadow",
    )
    _, notes = dag_edit.replace_old(text + FLAT, is_old, is_new)
    assert any("# Drop once fixed" in note for note in notes)


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        (BEFORE, "new version's steps aren't"),
        ("steps:" + FLAT, "no top-level entry of the old version"),
        (
            BEFORE + FLAT.replace("    - data://garden/other/2023-01-01/deflator\n", ""),
            "the new version doesn't use it",
        ),
        (BEFORE.replace("  # by hand", " | odd") + FLAT, "can't read this line"),
    ],
)
def test_an_edit_that_could_lose_something_is_refused(text, reason):
    with pytest.raises(dag_edit.DagEditError, match=reason):
        dag_edit.replace_old(text, is_old, is_new)


@pytest.fixture
def dag(tmp_path, monkeypatch):
    path = tmp_path / "dag/main.yml"
    path.parent.mkdir()
    path.write_text(BEFORE + FLAT)
    for module in (stage_archive, stage_bump):
        monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(dag_checks, "dag_files", lambda: [path])
    monkeypatch.setattr("etl.dag_helpers.load_dag", lambda: dag_edit.graph_of(path.read_text()))
    return path


def test_archive_writes_only_with_apply(dag, capsys):
    before = dag.read_text()
    assert not stage_archive.move(RUN, OLD, NEW, apply=False)
    assert dag.read_text() == before and "with --apply" in capsys.readouterr().out
    assert stage_archive.move(RUN, OLD, NEW, apply=True)
    assert dag.read_text() == renewed(BEFORE)


def test_archive_keeps_an_old_version_that_another_step_still_reads(dag, capsys):
    dag.write_text(dag.read_text() + f"  data://garden/x/2024-01-01/y:\n    - data://garden/agency/{OLD}/aid\n")
    before = dag.read_text()
    assert not stage_archive.move(RUN, OLD, NEW, apply=True)
    assert dag.read_text() == before
    assert f"data://garden/x/2024-01-01/y reads data://garden/agency/{OLD}/aid" in capsys.readouterr().out


def test_bump_nests_what_etl_update_wrote(dag):
    (line,) = stage_bump.nest_new_steps("agency", NEW, RUN)
    assert "nested the new steps" in line
    assert dag_checks.flat_entries(dag.read_text(), "agency", NEW, "aid") == []
    assert stage_bump.nest_new_steps("agency", NEW, RUN) == []


# group_totals

MEMBERS = {"Donors": ["Ada", "Bo", "Cy"]}


def table(rows: dict[int, dict[str, float]], column: str = "aid") -> pd.DataFrame:
    return pd.DataFrame(
        [{"country": c, "year": y, column: v} for y, values in rows.items() for c, v in values.items()]
    )  # fmt: skip


FULL = {y: {"Ada": 80.0, "Bo": 15.0, "Cy": 5.0, "Donors": 100.0} for y in range(2018, 2024)}


def compared(rows, **kwargs):
    return group_totals.compare(table(rows), MEMBERS, ["country", "year"], **kwargs)


def test_a_partial_year_is_weighed_by_value_not_by_count():
    """Two of three members reported, but the missing one gives most of the total."""
    result = compared(FULL | {2024: {"Bo": 15.0, "Cy": 5.0, "Donors": 20.0}})
    ((share, line),) = result.latest
    assert share == pytest.approx(0.8)
    assert "1 of 3 members have no value in 2024; they gave 80.0%" in line and "Ada 80.0%" in line


def test_a_longer_running_indicator_does_not_hide_a_partial_year():
    """Aid ends in 2024 with two donors; another indicator of the table already has 2025."""
    frame = table(FULL | {2024: {"Bo": 15.0, "Cy": 5.0, "Donors": 20.0}}).merge(
        table({2025: {"Ada": 1.0}}, "other"), on=["country", "year"], how="outer"
    )
    ((share, _),) = group_totals.compare(frame, MEMBERS, ["country", "year"]).latest
    assert share == pytest.approx(0.8)


def test_a_gap_the_series_has_every_year_is_not_a_finding():
    rows = {y: dict(v) for y, v in (FULL | {2024: dict(FULL[2023])}).items()}
    for year in (2019, 2021, 2023):  # Bo reports every other year
        rows[year] = {"Ada": 80.0, "Cy": 5.0, "Donors": 85.0}
    rows[2022]["Bo"] = 15.0
    rows[2024] = {"Ada": 80.0, "Bo": 15.0, "Donors": 95.0}
    assert compared(rows).latest == []


def test_the_usual_gap_is_measured_in_a_short_history_too():
    """Four earlier periods, fewer than the window: each is compared with the one before, not with itself."""
    rows = {y: {"Ada": 80.0, "Bo": 15.0, "Donors": 95.0} for y in (2020, 2022)}
    rows |= {y: {"Ada": 80.0, "Cy": 15.0, "Donors": 95.0} for y in (2021, 2023)}
    rows[2024] = {"Ada": 80.0, "Donors": 80.0}
    assert compared(rows).latest == []


def test_a_total_the_step_already_removed_is_counted_not_listed():
    result = compared(FULL | {2024: {"Cy": 5.0}})
    assert result.latest == [] and result.without_total == 1


def test_shares_are_not_compared_and_a_wrong_earlier_total_is_listed():
    shares = {y: {"Ada": 0.7, "Bo": 0.3, "Cy": 0.2, "Donors": 0.5} for y in range(2018, 2025)}
    result = compared(shares)
    assert result.agree == 0 and result.not_sums == {"aid, Donors"}
    assert "Nothing was checked" in group_totals.render({"t": result}, [])

    wrong = {y: dict(v) for y, v in (FULL | {2024: FULL[2023]}).items()}
    wrong[2019]["Donors"] = 50.0
    ((size, line),) = compared(wrong).earlier
    assert size == pytest.approx(1.0) and "1 of 6 earlier periods: 2019 +100.0%" in line


def test_each_combination_of_other_dimensions_is_compared_alone_even_when_missing():
    full = table(FULL | {2024: FULL[2023]}).assign(sector=None)
    health = table(FULL | {2024: {"Bo": 15.0, "Donors": 15.0}}).assign(sector="health")
    result = group_totals.compare(pd.concat([full, health]), MEMBERS, ["country", "year", "sector"])
    assert result.agree == 2
    assert [line.split(":")[0] for _, line in result.latest] == ["aid (health), Donors"]


def test_a_group_absent_from_the_data_says_so():
    result = group_totals.compare(table({2020: {"Ada": 1.0}}), MEMBERS, ["country", "year"])
    assert "N/A" in group_totals.render({"t": result}, ["Donors"])


def test_groups_come_from_the_producers_sets_or_by_name():
    regions = [
        {"code": "ADA", "name": "Ada"},
        {"code": "G1", "name": "Donors", "defined_by": "agency_donors", "members": ["ADA"]},
        {"code": "G2", "name": "Europe", "defined_by": "owid", "members": ["ADA"]},
    ]
    mine = lambda name: name.startswith("agency")  # noqa: E731
    assert group_totals.groups_of(regions, mine) == {"Donors": ["Ada"]}
    assert set(group_totals.groups_of(regions, mine, ["Europe"])) == {"Donors", "Europe"}
    with pytest.raises(ValueError, match="Atlantis"):
        group_totals.groups_of(regions, mine, ["Atlantis"])


def test_a_group_made_of_groups_is_compared_with_their_countries_once():
    regions = [{"code": c, "name": n} for c, n in (("ADA", "Ada"), ("BO", "Bo"), ("CY", "Cy"))] + [
        {"code": "EAST", "name": "East", "defined_by": "agency", "members": ["ADA", "BO"]},
        {"code": "WEST", "name": "West", "defined_by": "agency", "members": ["BO", "CY"]},
        {"code": "ALL", "name": "All", "defined_by": "agency", "members": ["EAST", "WEST"]},
    ]
    assert group_totals.groups_of(regions, lambda name: name == "agency")["All"] == ["Ada", "Bo", "Cy"]


def test_groups_in_the_data_under_another_producer_name_are_not_called_na():
    stage_checks = importlib.import_module("stage_checks")
    regions = [
        {"code": "A", "name": "Africa (FAO)", "defined_by": "fao_2", "members": ["X"]},
        {"code": "X", "name": "Xa"},
    ]
    said = stage_checks.no_group_defined("faostat", regions, {"Africa (FAO)", "Xa"})
    assert said.startswith("NOT CHECKED") and "Africa (FAO)" in said
    assert stage_checks.no_group_defined("faostat", regions, {"Xa"}).startswith("N/A")


def test_the_groups_stage_runs_on_a_built_dataset(tmp_path, monkeypatch, capsys):
    from owid.catalog import Dataset, DatasetMeta, Table

    stage_checks = importlib.import_module("stage_checks")
    path = tmp_path / "data/garden/agency/2026-01-01/aid"
    path.parent.mkdir(parents=True)
    ds = Dataset.create_empty(path, DatasetMeta(short_name="aid", namespace="agency", version="2026-01-01"))
    tb = Table(table(FULL | {2024: {"Bo": 15.0, "Cy": 5.0, "Donors": 20.0}}), short_name="aid")
    ds.add(tb.set_index(["country", "year"]))
    ds.save()
    regions = tmp_path / "regions.yml"
    regions.write_text(
        "- {code: A, name: Ada}\n- {code: B, name: Bo}\n- {code: C, name: Cy}\n"
        "- {code: D, name: Donors, defined_by: agency_donors, members: [A, B, C]}\n"
    )
    run = {"namespace": "agency", "new_version": "2026-01-01", "short_name": "aid", "old_version": OLD}
    monkeypatch.setattr(stage_checks, "ROOT", tmp_path)
    monkeypatch.setattr(stage_checks, "REGIONS_YML", regions)
    monkeypatch.setattr(stage_checks, "workbench", lambda _: tmp_path)
    monkeypatch.setattr(stage_checks, "read_run", lambda _: run)

    assert stage_checks.main(["aid", "groups"]) == 0
    assert "Ada 80.0%" in capsys.readouterr().out and "Ada 80.0%" in (tmp_path / "group_totals.md").read_text()
    regions.write_text(regions.read_text().replace("agency_donors", "someone_else"))
    stage_checks.main(["aid", "groups"])
    assert "NOT CHECKED" in capsys.readouterr().out
    with pytest.raises(SystemExit, match="Atlantis"):
        stage_checks.main(["aid", "groups", "--group", "Atlantis"])


# article_edits


def doc(*runs, revision="r1") -> dict:
    """A one-paragraph document. Each run is its text, or (text, {"url", "ins", "del"})."""
    elements, index = [], 1
    for run in runs:
        text, extra = run if isinstance(run, tuple) else (run, {})
        body = {"content": text, "textStyle": {"link": {"url": extra["url"]}} if "url" in extra else {}}
        if "ins" in extra:
            body["suggestedInsertionIds"] = ["s"]
        if "del" in extra:
            body["suggestedDeletionIds"] = ["s"]
        elements.append({"startIndex": index, "textRun": body})
        index += len(text.encode("utf-16-le")) // 2
    content = [{"paragraph": {"elements": elements}}]
    tabs = [{"tabProperties": {"tabId": "t.0"}, "documentTab": {"body": {"content": content}}}]
    return {"revisionId": revision, "tabs": tabs}


def test_edits_are_suggestions_at_utf16_positions_from_the_end_to_the_start():
    text = "🌍 In 2023, 22% of aid went to 31 countries."
    edits = [
        {"context": "22% of aid", "old": "22", "new": "23"},
        {"context": "31 countries", "old": "31", "new": "33"},
    ]
    request, lines = article_edits.build(doc(text), edits)
    assert request["writeControl"] == {"writeMode": "SUGGEST", "requiredRevisionId": "r1"}
    at = [1 + len(text[: text.index(old)].encode("utf-16-le")) // 2 for old in ("31", "22")]
    assert [r["deleteContentRange"]["range"]["startIndex"] for r in request["requests"][1::2]] == at
    assert [r["insertText"]["location"]["index"] for r in request["requests"][::2]] == [i + 2 for i in at]
    assert lines == ["[22 -> 23]% of aid", "[31 -> 33] countries"]


def test_a_bare_urls_link_follows_its_text():
    url = "https://example.org/grapher/aid"
    edit = {"context": url, "old": "/aid", "new": "/aid?time=2023"}
    request, _ = article_edits.build(doc("See ", (url, {"url": url})), [edit])
    style = request["requests"][-1]["updateTextStyle"]
    assert style["textStyle"]["link"]["url"] == url + "?time=2023"
    assert style["range"]["startIndex"] == 5 and style["range"]["endIndex"] == 5 + len(url) + len("/aid?time=2023")


@pytest.mark.parametrize(
    ("runs", "edit", "reason"),
    [
        (["22% and 22%"], {"context": "22%", "old": "22", "new": "23"}, "found 2 times"),
        (["22%"], {"context": "23%", "old": "23", "new": "24"}, "found 0 times"),
        (["a ", ("22", {"del": 1}), ("23", {"ins": 1}), "%"], {"context": "22", "old": "22", "new": "24"}, "already a suggestion"),
        (["plain words"], {"link": "words", "url": "https://example.org"}, "aren't all linked"),
        (["22 of 22"], {"context": "22 of 22", "old": "22", "new": "23"}, "must be once"),
    ],
)  # fmt: skip
def test_an_edit_that_cant_be_placed_stops_them_all(runs, edit, reason):
    with pytest.raises(article_edits.EditError, match=reason):
        article_edits.build(doc(*runs), [edit])


def test_overlapping_edits_are_refused():
    edits = [{"context": "one two", "old": "one two", "new": "x"}, {"context": "two three", "old": "two", "new": "y"}]
    with pytest.raises(article_edits.EditError, match="overlap"):
        article_edits.build(doc("one two three"), edits)


def test_two_edits_of_one_address_are_refused_since_its_link_is_set_whole():
    url = "https://example.org/grapher/aid?time=2023&country=USA"
    edits = [{"context": url, "old": "2023", "new": "2024"}, {"context": url, "old": "USA", "new": "FRA"}]
    with pytest.raises(article_edits.EditError, match="same address"):
        article_edits.build(doc((url, {"url": url})), edits)
    joined = {"context": url, "old": "2023&country=USA", "new": "2024&country=FRA"}
    request, _ = article_edits.build(doc((url, {"url": url})), [joined])
    link = request["requests"][-1]["updateTextStyle"]["textStyle"]["link"]["url"]
    assert link == "https://example.org/grapher/aid?time=2024&country=FRA"


def test_pending_shows_suggestions_and_a_saved_tool_result_is_read():
    with_suggestion = doc("In ", ("2022", {"del": 1}), ("2023", {"ins": 1}), ", aid fell.")
    assert article_edits.pending(with_suggestion) == ["In [-2022-]{+2023+}, aid fell."]
    assert article_edits.pending(doc("In 2023, aid fell.")) == []
    saved = [{"type": "text", "text": json.dumps({"content": json.dumps(doc("x"))})}]
    assert article_edits.unwrap(json.dumps(saved)) == doc("x")


def test_the_live_page_must_have_the_new_text_and_not_the_old():
    page = "<p>The donors’ 33 <b>countries</b></p><a href='https://e.org/a?x=1&amp;y=2'>0.4%</a><script>31 countries</script>"
    edits = [
        {"context": "donors' 31 countries", "old": "31", "new": "33"},
        {"context": "gave 10%", "old": "10", "new": "11"},
        {"link": "0.4%", "url": "https://e.org/a?x=1&y=2"},
    ]
    assert [ok for ok, _ in article_edits.on_page(page, edits)] == [True, False, True]
    elsewhere = page.replace("a?x=1&amp;y=2", "old") + "<iframe src='https://e.org/a?x=1&amp;y=2'></iframe>"
    assert not article_edits.on_page(elsewhere, edits[2:])[0][0]  # the address is there, but not on those words
    both = page + "<p>The donors' 31 countries</p>"
    assert not article_edits.on_page(both, edits[:1])[0][0]
