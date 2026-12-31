"""Tests for describing what changed in a chart."""

from types import SimpleNamespace

import pytest


@pytest.fixture
def cc():
    # Imported here for the reason given in `test_chart_diff.py`
    from apps.wizard.app_pages.chart_diff import chart_changes

    return chart_changes


def _path(version: str, name: str) -> str:
    return f"grapher/un/{version}/wpp/wpp#{name}"


def _dimensions(*ids: int, prop: str = "y") -> list[dict]:
    return [{"property": prop, "variableId": i} for i in ids]


def test_indicators_are_paired_across_versions(cc):
    old = {
        1: cc.Indicator(1, "Population", _path("2022", "population")),
        2: cc.Indicator(2, "Births", _path("2022", "births")),
        3: cc.Indicator(3, "Deaths", _path("2022", "deaths")),
    }
    new = {
        11: cc.Indicator(11, "Population, total", _path("2024", "population")),
        12: cc.Indicator(12, "Births", "grapher/other/2024/births/births#n"),
        13: cc.Indicator(13, "Migration", _path("2024", "migration")),
        14: cc.Indicator(14, "Life expectancy", _path("2024", "life_expectancy")),
    }
    # In another order on staging: they are matched by path, then by name, and only the rest by position
    pairs = cc.pair_indicators(
        {"dimensions": _dimensions(1, 2, 3)}, {"dimensions": _dimensions(13, 12, 11, 14)}, old, new
    )
    assert [(p.old and p.old.id, p.new and p.new.id, p.is_same_indicator) for p in pairs] == [
        (3, 13, False),
        (2, 12, True),
        (1, 11, True),
        (None, 14, False),
    ]

    # An indicator isn't matched with one that the chart uses for something else
    pairs = cc.pair_indicators({"dimensions": _dimensions(1)}, {"dimensions": _dimensions(11, prop="x")}, old, new)
    assert [(p.property, p.old and p.old.id, p.new and p.new.id) for p in pairs] == [("x", None, 11), ("y", 1, None)]


def test_settings_are_listed_one_by_one(cc):
    pair = cc.IndicatorPair("y", cc.Indicator(1, "Population"), cc.Indicator(11, "Population"))
    old = {
        "id": 5,
        "version": 3,
        "hasMapTab": True,
        "map": {"columnSlug": "1", "colorScale": {"baseColorScheme": "YlOrBr"}},
        "dimensions": [{"property": "y", "variableId": 1, "display": {"name": "People", "zeroDay": "2020-01-01"}}],
    }
    new = {
        "id": 9,
        "version": 4,
        "hasMapTab": True,
        "map": {"columnSlug": "11", "colorScale": {"baseColorScheme": "YlGnBu"}},
        "note": "A note",
        "title": "Population",
        "dimensions": [{"property": "y", "variableId": 11, "display": {"name": "Persons", "zeroDay": "2021-01-01"}}],
    }
    # What readers see first comes first. Ids, versions, and the same indicator under another id aren't changes.
    assert cc.setting_changes(old, new, [pair]) == [
        cc.SettingChange("Title", "Title", None, "Population"),
        cc.SettingChange("Footnote", "Footnote", None, "A note"),
        cc.SettingChange("Map settings", "Map settings › Color scale › Color scheme", "YlOrBr", "YlGnBu"),
        cc.SettingChange("Indicator display", "Indicator display › Name", "People", "Persons"),
    ]


def test_same_setting_change_in_several_indicators_is_listed_once(cc):
    names = {1: "Births", 2: "Deaths"}
    pairs = [cc.IndicatorPair("y", *[cc.Indicator(i, name)] * 2) for i, name in names.items()]

    def _config(*displays: dict) -> dict:
        return {"dimensions": [{"property": "y", "variableId": i, "display": d} for i, d in zip(names, displays)]}

    old, new = _config({}, {"unit": "people"}), _config({"color": "red"}, {"color": "red", "unit": "persons"})
    assert cc.setting_changes(old, new, pairs) == [
        cc.SettingChange("Indicator display", "Indicator display › Color", None, "red", ("Births", "Deaths")),
        cc.SettingChange("Indicator display", "Indicator display › Unit", "people", "persons", ("Deaths",)),
    ]


def test_indicators_used_twice_are_listed_once(cc):
    births, deaths = (cc.Indicator(i, name) for i, name in ((1, "Births"), (2, "Deaths")))
    pairs = [
        cc.IndicatorPair(*args) for args in (("y", births, births), ("y", births, deaths), ("color", births, births))
    ]
    assert cc.unique_pairs(pairs) == pairs[:2]


def test_settings_equal_to_their_default_are_not_changes(cc, monkeypatch):
    schema = {"properties": {"hideTimeline": {"type": "boolean", "default": False}}}
    monkeypatch.setattr("apps.chart_approval.config_utils._schema", lambda url: schema)
    old = {"$schema": "schema.json", "hideTimeline": False}
    assert cc.setting_changes(old, {"$schema": "schema.json"}, []) == []
    assert cc.setting_changes(old, {"$schema": "schema.json", "hideTimeline": True}, []) == [
        cc.SettingChange("Hide timeline", "Hide timeline", None, True)
    ]


def test_metadata_changes_start_with_what_readers_see(cc):
    origin = {"producer": "UN", "datePublished": "2022-07-11", "urlMain": "https://un.org/2022"}
    old = {
        "id": 1,
        "updatedAt": "2022",
        "descriptionShort": "Number of people. ",
        "unit": "people",
        "display": {"numDecimalPlaces": 0},
        "origins": [origin],
    }
    new = {
        "id": 2,
        "updatedAt": "2024",
        "descriptionShort": "Number of people.",
        "shortUnit": "",
        "display": {"numDecimalPlaces": 1},
        "origins": [origin | {"datePublished": "2024-07-11", "urlMain": "https://un.org/2024"}],
    }
    changes = [(c.label, c.old, c.new) for c in cc.metadata_changes(old, new, is_new_version=True)]
    assert changes == [
        ("Unit", "people", None),
        ("Display › Num decimal places", None, 1),
        ("Source", "UN (2022)", "UN (2024)"),
    ]
    # In the same version, somebody edited the origin
    labels = [c.label for c in cc.metadata_changes(old, new, is_new_version=False)]
    assert labels[-2:] == ["Origin › Date published", "Origin › Url main"]


def test_labels_keep_names_and_acronyms(cc):
    assert cc._path_label("presentation.grapherConfigETL.subtitle") == "Presentation › Grapher config ETL › Subtitle"
    assert cc._path_label("selectedEntityColors.United States") == "Entity colors › United States"


def _diff(change_types: list[str], **kwargs) -> SimpleNamespace:
    state = {"is_new": False, "is_draft": False, "error": None, "in_conflict": False, "publication_edited": False}
    return SimpleNamespace(change_types=change_types, **(state | kwargs))


def _data(**kwargs):
    from apps.wizard.app_pages.chart_diff.data_changes import DataChange

    return DataChange(**({"years_old": (2000, 2020), "years_new": (2000, 2020), "n_entities_old": 1, "n_entities_new": 1} | kwargs))  # fmt: skip


def _texts(tags) -> list[str]:
    return [tag.text for tag in tags]


def test_tags_say_what_changed(cc):
    title = cc.SettingChange("Title", "Title", "a", "b")
    colors = [cc.SettingChange("Map settings", f"Map settings › {i}", 1, 2) for i in range(3)]
    pair = cc.IndicatorPair("y", cc.Indicator(1, "a"), cc.Indicator(2, "a"))
    changes = cc.ChartChanges([title, *colors], [pair])

    # Before the indicators are compared
    assert _texts(cc.change_tags(_diff(["config"]), changes, None)) == ["Comparing…", "Title", "Map settings"]
    assert _texts(cc.change_tags(_diff(["config"]), changes, None, "Not compared"))[0] == "Not compared"

    data = _data(n_common=10, n_revised=3, n_revised_notably=2, n_added=1, years_new=(2000, 2021))
    unit = cc.SettingChange("Unit", "Unit", "%", None)
    comparison = cc.ChartComparison([title, *colors], [cc.IndicatorComparison(pair, data, [unit])])
    tags = cc.change_tags(_diff(["config", "tags"], in_conflict=True), changes, comparison)
    assert _texts(tags) == ["Conflict", "Values revised", "New years", "Title", "Map settings", "Topic tags", "Indicator metadata"]  # fmt: skip


def test_tags_of_charts_without_visible_changes(cc):
    empty = cc.ChartComparison([], [])
    assert _texts(cc.change_tags(_diff(["config"]), cc.ChartChanges(), empty)) == ["No visible changes"]
    # Its state isn't a change
    tags = cc.change_tags(_diff(["config"], is_draft=True), cc.ChartChanges(), empty)
    assert _texts(tags) == ["Draft", "No visible changes"]
    # A new chart has nothing to be compared with
    assert _texts(cc.change_tags(_diff([], is_new=True, is_draft=True), cc.ChartChanges(), None)) == ["New", "Draft"]


def test_data_tags(cc):
    def tags(*changes) -> list[str]:
        return _texts(cc.data_tags(list(changes)))

    assert tags() == []
    assert tags(_data()) == ["Same values"]
    assert tags(_data(n_added=3)) == ["New values"]
    assert tags(_data(n_common=10, n_revised=10)) == ["Tiny revisions"]
    assert tags(_data(n_common=10, n_revised=10, n_revised_notably=6)) == ["Most values revised"]
    # Those of all the indicators together
    assert tags(_data(n_common=10, n_revised=1), _data(entities_removed=["USSR"])) == ["Tiny revisions", "Entities removed"]  # fmt: skip
    assert tags(_data(years_new=(2000, 2021), time_interval="month")) == ["New dates"]
