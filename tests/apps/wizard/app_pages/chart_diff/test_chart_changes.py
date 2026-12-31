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


def test_changes_that_nobody_made_in_the_chart_come_from_the_metadata(cc, monkeypatch):
    # The texts and units that charts take from each version of the indicators
    metadata = {
        "old": {1: {"unit": "people", "color": "red"}, 2: {"unit": "people", "entityNotes": {"France": "Old"}}},
        "new": {1: {"unit": "persons", "color": "red"}, 2: {"unit": "persons", "entityNotes": {"France": "New"}}},
    }

    def _as_shown(config: dict, api: str | None = None) -> dict:
        dims = [d | {"display": (metadata[api][d["variableId"]] if api else {}) | d["display"]} for d in config["dimensions"]]  # fmt: skip
        return config | {"dimensions": dims}

    monkeypatch.setattr(cc, "config_as_shown", _as_shown)

    def _changes(old: list[dict], new: list[dict]) -> dict[str, bool]:
        configs = [
            {"dimensions": [{"property": "y", "variableId": i, "display": d} for i, d in enumerate(displays, 1)]}
            for displays in (old, new)
        ]
        pairs = [cc.IndicatorPair("y", *[cc.Indicator(i, f"Name {i}")] * 2) for i in range(1, len(old) + 1)]
        changes = cc.setting_changes(*configs, pairs, "old", "new")
        return {f"{c.label.removeprefix('Indicator display › ')} {c.indicators}": c.from_metadata for c in changes}

    assert _changes([{}], [{"color": "blue"}]) == {"Unit ()": True, "Color ()": False}
    both = "('Name 1', 'Name 2')"
    assert _changes([{}, {}], [{}, {}]) == {f"Unit {both}": True, "Entity notes › France ('Name 2',)": True}
    # One of the indicators has its own unit in the chart
    assert _changes([{"unit": "people"}, {}], [{"unit": "persons"}, {}])[f"Unit {both}"] is False
    notes = [{}, {"entityAnnotationsMap": "France: Old"}], [{}, {"entityAnnotationsMap": "France: New"}]
    assert _changes(*notes)["Entity notes › France ('Name 2',)"] is False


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
        ("Display › Decimal places", None, 1),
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
    assert _texts(cc.change_tags(_diff(["config"]), changes, None)) == ["Title", "Map settings", "Comparing…"]
    assert cc.change_tags(_diff(["config"]), changes, None, cc.NOT_COMPARED)[-1] == cc.NOT_COMPARED

    data = _data(n_common=10, n_revised=3, n_revised_notably=2, n_added=1, years_new=(2000, 2021))
    unit = cc.SettingChange("Unit", "Unit", "%", None)
    comparison = cc.ChartComparison([title, *colors], [cc.IndicatorComparison(pair, data, [unit])])
    tags = cc.change_tags(_diff(["config", "tags"], in_conflict=True), changes, comparison)
    assert _texts(tags) == ["Conflict", "Title", "Map settings", "Topic tags", "Values revised", "New years", "Metadata"]  # fmt: skip


def test_tags_tell_edits_from_changes_in_metadata(cc):
    group = cc.INDICATOR_DISPLAY
    unit = cc.SettingChange(group, f"{group} › Unit", "%", "people", from_metadata=True)
    color = cc.SettingChange(group, f"{group} › Color", "red", "blue")
    # The chart has another subtitle now, wherever it comes from
    subtitle = cc.SettingChange("Subtitle", "Subtitle", "a", "b", from_metadata=True)

    def tags(*settings) -> list[tuple[str, str]]:
        comparison = cc.ChartComparison(list(settings), [])
        return [(t.part, t.text) for t in cc.change_tags(_diff(["config"]), cc.ChartChanges(), comparison)]

    assert tags(unit) == [("Metadata", "Metadata")]
    assert tags(subtitle, unit, color) == [
        ("Chart", "Subtitle"),
        ("Chart", "Indicator display"),
        ("Metadata", "Metadata"),
    ]


def test_charts_are_found_by_the_words_in_their_badges(cc):
    title, state = cc.Tag("Title", "blue", "Chart"), cc.Tag("Draft")
    values, metadata = cc.Tag("Values revised", "orange", "Data"), cc.Tag("Metadata", "yellow", "Metadata")
    assert cc.kinds_of_change([state, title, values, metadata]) == {
        *("Draft", "Chart", "Chart: title", "Data", "Data: values revised", "Metadata")
    }
    assert cc.kinds_of_change([title, cc.NOT_COMPARED_YET]) == {"Chart", "Chart: title"}

    counts = {"Metadata": 9, "Data: new years": 1, "Chart: title": 1, "Chart": 4, "Chart: map settings": 3, "Data": 5, "Draft": 1}  # fmt: skip
    assert cc.sort_kinds(counts) == ["Draft", "Chart", "Chart: map settings", "Chart: title", "Data", "Data: new years", "Metadata"]  # fmt: skip


def test_there_is_a_badge_for_each_part_that_changed(cc):
    def badges(*tags) -> list[tuple]:
        return [tuple(badge) for badge in cc.badges(cc.Tag(*tag) for tag in tags)]

    status, metadata = ("Conflict", "red"), ("Metadata", "yellow", "Metadata")
    chart = [(text, "blue", "Chart") for text in ("Title", "X axis", "Footnote", "Topic tags")]
    assert badges(status, *chart[:3], metadata) == [
        ("Conflict", "red", ()),
        ("Chart: title, x axis, footnote", "blue", ()),
        ("Metadata", "yellow", ()),
    ]
    # What doesn't fit is counted, and listed in the tooltip
    assert badges(*chart) == [("Chart: title, x axis", "blue", ("footnote", "topic tags"))]
    # Gray only if nothing in it needs attention
    tiny, removed = ("Tiny revisions", "gray", "Data"), ("Entities removed", "orange", "Data")
    assert badges(tiny) == [("Data: tiny revisions", "gray", ())]
    assert badges(tiny, removed) == [("Data: tiny revisions, entities removed", "orange", ())]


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
