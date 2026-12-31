"""Tests for merging what changed in production into a chart on staging."""

import json
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session


@pytest.fixture
def cm():
    # Imported here for the reason given in `test_chart_diff.py`
    from apps.wizard.app_pages.chart_diff import config_merge

    return config_merge


def _dimension(id_: int, prop: str = "y", **display) -> dict:
    return {"property": prop, "variableId": id_, **({"display": display} if display else {})}


def _changed_in(differences) -> dict[str, int | None]:
    return {difference.label: difference.changed_in for difference in differences}


def test_each_setting_is_compared_with_how_it_was(cm):
    before = {"title": "A", "subtitle": "A", "note": "A", "maxTime": 2020, "map": {"time": 2020, "region": "World"}}
    production = {"title": "B", "subtitle": "B", "note": "A", "maxTime": 2024, "map": {"time": 2024, "region": "World"}}
    staging = {"title": "C", "subtitle": "A", "note": "C", "maxTime": 2024, "map": {"time": 2020, "region": "Asia"}}
    differences = cm.compare_versions(before, production, staging)
    # What both changed in the same way isn't there, and the settings inside an object have their own line
    assert _changed_in(differences) == {
        "Title": None,
        "Subtitle": cm.PRODUCTION,
        "Footnote": cm.STAGING,
        "Map settings › Time": cm.PRODUCTION,
        "Map settings › Region": cm.STAGING,
    }
    assert [difference.label for difference in differences][:3] == ["Title", "Subtitle", "Footnote"]

    merge = cm.Merge(differences)
    assert [difference.label for difference in merge.to_decide] == ["Title"]
    title = merge.to_decide[0]
    assert (title.path, title.before, title.production, title.staging) == (("title",), "A", "B", "C")


def test_without_knowing_how_it_was_everything_needs_a_decision(cm):
    differences = cm.compare_versions(None, {"title": "B", "note": "A"}, {"title": "A"})
    assert _changed_in(differences) == {"Title": None, "Footnote": None}
    assert {difference.before for difference in differences} == {cm.UNKNOWN}
    assert len(cm.Merge(differences).to_decide) == 2


def test_only_settings_that_make_a_difference_are_compared(cm, monkeypatch):
    schema = {"properties": {"hasMapTab": {"default": False}, "map": {"properties": {"region": {"default": "World"}}}}}
    monkeypatch.setattr("apps.chart_approval.config_utils._schema", lambda url: schema)
    before = {"$schema": "012", "version": 1, "title": "A", "map": {"region": "Asia"}}
    production = {
        "$schema": "013",
        "version": 7,
        "title": "A",
        "note": "",
        "hasMapTab": False,
        "map": {"region": "World"},
    }
    staging = {"$schema": "012", "version": 2, "title": "A", "map": {"region": "Asia"}}
    (region,) = cm.compare_versions(before, production, staging)
    # The value to take over is the one that production has, whether or not it's the default
    assert (region.label, region.production, region.changed_in) == ("Map settings › Region", "World", cm.PRODUCTION)


def test_how_an_indicator_is_shown_is_merged_across_versions(cm):
    """Production renames an indicator, while staging moves the chart to a new version of it."""
    indicators = {
        1: cm.Indicator(1, "Births", "grapher/un/2022/wpp/wpp#births"),
        2: cm.Indicator(2, "Deaths", "grapher/un/2022/wpp/wpp#deaths"),
        11: cm.Indicator(11, "Births", "grapher/un/2024/wpp/wpp#births"),
        12: cm.Indicator(12, "Deaths", "grapher/un/2024/wpp/wpp#deaths"),
    }
    before = {"dimensions": [_dimension(1, name="Births"), _dimension(2, zeroDay="2020-01-01")]}
    production = {"dimensions": [_dimension(1, name="Babies"), _dimension(2, unit="people", zeroDay="2021-01-01")]}
    staging = {"dimensions": [_dimension(12), _dimension(11, name="Births")]}
    merge = cm.Merge(cm.compare_versions(before, production, staging, indicators))
    assert merge.to_decide == []
    assert [difference.label for difference in merge.from_staging] == ["Indicators"]
    assert {difference.label: difference.production for difference in merge.from_production} == {
        "Indicator display › Name (Births)": "Babies",
        "Indicator display › Unit (Deaths)": "people",
    }
    merged = cm.apply_settings(staging, {d.path: d.production for d in merge.from_production})
    assert merged == {"dimensions": [_dimension(12, unit="people"), _dimension(11, name="Babies")]}


def test_other_indicators_are_taken_over_with_their_settings(cm):
    before = {"dimensions": [_dimension(1, name="Births")]}
    production = {"dimensions": [_dimension(2, name="Babies"), _dimension(3, prop="x")]}
    (indicators,) = cm.compare_versions(before, production, before)
    assert (indicators.path, indicators.changed_in) == (cm.DIMENSIONS, cm.PRODUCTION)
    assert cm.apply_settings(before, {indicators.path: indicators.production}) == production

    # If staging changed how it shows the ones it had, taking production's would undo that
    staging = {"dimensions": [_dimension(1, name="Newborns")]}
    assert _changed_in(cm.compare_versions(before, production, staging)) == {"Indicators": None}


def test_indicators_that_staging_lacks_cannot_be_taken_over(cm):
    before = {"dimensions": [_dimension(1)], "map": {"columnSlug": "1"}, "title": "A"}
    production = {"dimensions": [_dimension(-5)], "map": {"columnSlug": "-5"}, "title": "B"}
    indicators = {1: cm.Indicator(1, "Births"), -5: cm.Indicator(-5, "Deaths")}
    differences = cm.compare_versions(before, production, before, indicators, missing=[-5])
    merge = cm.Merge(differences, names={1: "Births", -5: "Deaths"})
    assert [difference.label for difference in merge.from_production] == ["Title"]
    assert {difference.missing_indicators for difference in merge.to_decide} == {("Deaths",)}
    assert {
        difference.label: merge.readable(difference.path, difference.production) for difference in merge.to_decide
    } == {
        "Indicators": ["Deaths"],
        "Map settings › Column slug": "Deaths",
    }


def test_configs_are_put_on_top_of_each_other_as_grapher_does(cm):
    indicator = {
        "title": "A",
        "map": {"time": 2020, "colorScale": {"baseColorScheme": "Reds"}},
        "chartTypes": ["LineChart"],
    }
    admin = {"map": {"time": 2024}, "chartTypes": []}
    merged = cm.merge_layers(indicator, {}, admin)
    assert merged == {
        "title": "A",
        "map": {"time": 2024, "colorScale": {"baseColorScheme": "Reds"}},
        "chartTypes": [],
    }
    assert indicator["map"]["time"] == 2020


def test_settings_are_changed_and_nothing_else(cm):
    config = {"title": "A", "map": {"colorScale": {"baseColorScheme": "Reds"}, "time": 2020}, "yAxis": {"min": 0}}
    changed = cm.apply_settings(
        config,
        {
            ("title",): None,
            ("note",): "",
            ("map", "colorScale", "baseColorScheme"): None,
            ("map", "tooltipUseCustomLabels"): False,
            ("yAxis", "min"): None,
            ("xAxis", "min"): 5,
            ("comparisonLines",): None,
        },
    )
    # Objects that end up empty are gone too
    assert changed == {"note": "", "map": {"time": 2020, "tooltipUseCustomLabels": False}, "xAxis": {"min": 5}}
    assert config["title"] == "A" and config["yAxis"] == {"min": 0}


@pytest.fixture
def database():
    """Make a database with the revisions of chart 7, and some indicators."""
    sessions = []

    def _database(revisions=(), indicators=()) -> Session:
        session = Session(create_engine("sqlite://"))
        sessions.append(session)
        for table in (
            "chart_revisions (id, chartId, userId, createdAt, config)",
            "users (id, fullName)",
            "variables (id, name, catalogPath)",
        ):
            session.execute(text(f"create table {table}"))
        session.execute(text("insert into users values (1, 'Ana'), (2, 'Bo')"))
        for id_, user, created_at, config in revisions:
            values = {"id": id_, "user": user, "at": created_at, "config": json.dumps(config)}
            session.execute(text("insert into chart_revisions values (:id, 7, :user, :at, :config)"), values)
        for id_, name, path in indicators:
            session.execute(text("insert into variables values (:i, :n, :p)"), {"i": id_, "n": name, "p": path})
        return session

    yield _database
    for session in sessions:
        session.close()


def test_the_last_revision_that_both_have_is_from_before_the_copy(cm, database):
    shared = [(1, 1, "Monday", {"title": "A"}), (2, 1, "Tuesday", {"title": "B"})]
    # Both gave the id 3 to their next revision
    staging = database([*shared, (3, 1, "Thursday", {"title": "Staging"})])
    production = database([*shared, (3, 2, "Wednesday", {"title": "C"}), (4, 9, "Friday", {"title": "C", "note": "D"})])
    before, edits = cm.load_revisions(staging, production, 7)
    assert (before.id, before.config) == (2, {"title": "B"})
    assert [(edit.id, edit.author) for edit in edits] == [(3, "Bo"), (4, "Someone")]
    # Each setting was changed by whoever did it last
    assert cm._authors([before, *edits]) == {("title",): "Bo", ("note",): "Someone"}

    assert cm.load_revisions(database(), production, 7) == (None, [])


def test_indicators_are_found_on_staging_by_their_catalog_path(cm, database):
    production = database(
        indicators=[
            (1, "Births", None),
            (50, "Deaths", "un#deaths"),
            (51, "Babies", "un#babies"),
            (52, "New", "un#new"),
        ]
    )
    # On staging, the id that production gave to an indicator belongs to another one
    staging = database(
        indicators=[
            (1, "Births", None),
            (50, "Something else", "x#y"),
            (60, "Deaths", "un#deaths"),
            (51, "Babies", "un#babies"),
        ]
    )
    config = {
        "dimensions": [_dimension(1), _dimension(50), _dimension(51), _dimension(52)],
        "map": {"columnSlug": "50"},
        "maxTime": 2024,
    }
    translated, missing = cm._with_staging_ids(config, {1}, staging, production)
    assert [d["variableId"] for d in translated["dimensions"]] == [1, 60, 51, -52]
    assert translated["map"] == {"columnSlug": "60"} and translated["maxTime"] == 2024
    assert {i: indicator.name for i, indicator in missing.items()} == {-52: "New"}

    # Nothing to translate
    config = {"dimensions": [_dimension(1), _dimension(51)]}
    assert cm._with_staging_ids(config, {1}, staging, production) == (config, {})


def _chart(config: dict, tags=("Health",), published: bool = True) -> SimpleNamespace:
    tags = [{"id": i, "name": name} for i, name in enumerate(tags)]
    return SimpleNamespace(config=config, published=published, tags=lambda session: tags)


def _diff(production: SimpleNamespace, staging: SimpleNamespace, change_types=("config",)) -> SimpleNamespace:
    return SimpleNamespace(
        chart_id=7,
        target_chart=production,
        source_chart=staging,
        change_types=list(change_types),
        publication_edited=production.published != staging.published,
    )


def test_a_conflict_is_compared_with_what_the_chart_inherited(cm, database, monkeypatch):
    """Revisions only hold what the admin sets, but production and staging have their complete configs."""
    layers = SimpleNamespace(
        inheritance_enabled=True,
        etl=SimpleNamespace(indicator_config={"note": "From ETL"}, chart_config={"tab": "map"}),
    )
    monkeypatch.setattr(cm, "load_chart_layers", lambda session, chart_ids: {7: layers})
    shared = (1, 1, "Monday", {"title": "A", "dimensions": [_dimension(1)]})
    indicators = [(1, "Births", "un#births")]
    source = database([shared], indicators)
    target = database([shared, (2, 2, "Friday", {"title": "B", "dimensions": [_dimension(1)]})], indicators)
    inherited = {"note": "From ETL", "tab": "map", "dimensions": [_dimension(1)]}
    diff = _diff(_chart({"title": "B", **inherited}), _chart({"title": "A", **inherited, "note": "Staging"}))

    merge = cm.load_merge(diff, source, target)
    assert _changed_in(merge.differences) == {"Title": cm.PRODUCTION, "Footnote": cm.STAGING}
    assert [difference.author for difference in merge.differences] == ["Bo", None]
    assert [edit.author for edit in merge.edits] == ["Bo"]


def test_publication_and_topic_tags_are_part_of_the_merge(cm, database):
    production, staging = _chart({}, tags=("Health", "Poverty")), _chart({}, published=False)
    # Staging's tags are those it was created with, so production's changed since then
    publication, tags = cm.load_merge(_diff(production, staging), database(), database()).differences
    assert (publication.path, publication.changed_in) == (cm.PUBLISHED, None)
    assert (tags.path, tags.changed_in) == (cm.TAGS, cm.PRODUCTION)
    merge = cm.Merge([publication, tags])
    assert merge.readable(cm.PUBLISHED, publication.staging) == "Draft"
    assert merge.readable(cm.TAGS, tags.production) == ["Health", "Poverty"]

    # If they were changed on staging as well, there's no way to know what production did
    _, tags = cm.load_merge(_diff(production, staging, ["tags"]), database(), database()).differences
    assert (tags.before, tags.changed_in) == (cm.UNKNOWN, None)
