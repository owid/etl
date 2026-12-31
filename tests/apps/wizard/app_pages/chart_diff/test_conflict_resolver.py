"""Tests for the panel that merges production's edits into a chart on staging.

It must never write something that the reviewer didn't choose. It used to (issue #6736): whatever was clicked, the text to
write stayed the one it was created with, and that was production's.
"""

import json
from types import SimpleNamespace

import pytest
from streamlit.testing.v1 import AppTest

# What production, staging and the chart before both of them have in common
COMMON = {
    "id": 42,
    "$schema": "https://files.ourworldindata.org/schemas/grapher-schema.013.json",
    "isInheritanceEnabled": True,
    "dimensions": [{"property": "y", "variableId": 1}],
}


@pytest.fixture
def cr():
    # Imported here for the reason given in `test_chart_diff.py`
    from apps.wizard.app_pages.chart_diff import conflict_resolver

    return conflict_resolver


@pytest.fixture
def written(cr, monkeypatch) -> list[tuple]:
    """What the panel writes to staging: the name of each call to the admin API, and its arguments."""
    calls = []

    class FakeAdminAPI:
        def __init__(self, env):
            assert env is cr.SOURCE

        def update_chart(self, chart_id, chart_config, user_id):
            if chart_config.get("title") == "Fail":
                raise ValueError("no such chart")
            calls.append(("config", chart_id, chart_config, user_id))

        def patch_chart(self, chart_id, published, force_datapage, user_id):
            calls.append(("settings", chart_id, published, force_datapage))

        def set_tags(self, chart_id, tags, user_id):
            calls.append(("tags", chart_id, tags))

    # Of the real schema, only that it has defaults matters here
    schema = {
        "type": "object",
        "properties": {"tab": {"default": "chart"}, "maxTime": {"type": "number", "default": 0}},
    }
    monkeypatch.setattr(cr, "AdminAPI", FakeAdminAPI)
    monkeypatch.setattr(cr, "get_schema_from_url", lambda url: schema)
    monkeypatch.setattr("apps.chart_approval.config_utils._schema", lambda url: schema)
    return calls


def _panel(diff, merge) -> None:
    """The app to test. AppTest runs its source, so it has to import what it needs."""
    import streamlit as st

    from apps.wizard.app_pages.chart_diff.conflict_resolver import ConflictResolver, toast_key

    if ConflictResolver(diff, merge, session="staging").show():  # ty: ignore
        st.text(st.session_state[toast_key(diff.chart_id)])


def _open(before: dict | None, production: dict, staging: dict, others=()) -> AppTest:
    """Open the panel for a chart, given the settings of each version that they don't have in common."""
    from apps.wizard.app_pages.chart_diff.config_merge import Merge, compare_versions

    configs = [None if config is None else {**COMMON, **config} for config in (before, production, staging)]
    merge = Merge([*compare_versions(*configs), *others])
    diff = SimpleNamespace(chart_id=42, slug="a-chart", resolved_with=[])
    diff.source_chart = SimpleNamespace(config=configs[2], updatedAt="Monday", lastEditedByUserId=13)
    diff.target_chart = SimpleNamespace(config=configs[1], lastEditedAt="Tuesday")
    diff.set_conflict_to_resolved = diff.resolved_with.append
    at = AppTest.from_function(_panel, default_timeout=30, kwargs={"diff": diff, "merge": merge}).run()
    assert not at.exception
    return at


def _click(at: AppTest, label: str) -> AppTest:
    (button,) = [button for button in at.button if button.label == label]
    assert not button.disabled
    at = button.click().run()
    assert not at.exception
    return at


def _is_resolved(at: AppTest) -> bool:
    assert at.kwargs is not None
    return at.kwargs["diff"].resolved_with == ["staging"]


def test_nothing_is_chosen_for_the_reviewer(cr, written):
    at = _open({"title": "A"}, {"title": "B"}, {"title": "C"})
    assert [radio.value for radio in at.radio] == [None]
    assert len(at.text_area) == 0
    assert at.button[0].label == "Merge into staging" and at.button[0].disabled
    assert at.caption[0].value == "Choose a version first: Title"


def test_the_text_follows_the_choice(cr, written):
    at = _open({"title": "A"}, {"title": "B"}, {"title": "C"})
    at = at.radio[0].set_value(cr.STAGING).run()
    assert at.text_area[0].value == "C"
    at = at.radio[0].set_value(cr.PRODUCTION).run()
    assert at.text_area[0].value == "B"

    # A text of one's own stays until the choice changes
    at = at.text_area[0].set_value("Mine").run()
    assert at.run().text_area[0].value == "Mine"
    at = at.radio[0].set_value(cr.STAGING).run()
    assert at.text_area[0].value == "C"
    at = at.radio[0].set_value(cr.PRODUCTION).run()

    at = _click(at, "Merge into staging")
    assert written == [("config", 42, {**COMMON, "title": "B"}, 13)]
    assert _is_resolved(at)
    assert at.text[0].value == "**a-chart**: merged 1 change into staging"


def test_only_what_was_chosen_is_written(cr, written):
    before = {"title": "A", "subtitle": "A", "note": "A", "selectedEntityNames": ["World"], "map": {"time": 2020}}
    production = {**before, "title": "B", "subtitle": "B", "note": "B", "map": {"time": 2024}}
    staging = {**before, "title": "C", "selectedEntityNames": ["Kenya", "Peru"]}
    at = _open(before, production, staging)
    assert [radio.label for radio in at.radio] == ["Version of Title"]
    # What only production changed is taken over, unless the reviewer says otherwise
    assert {checkbox.label: checkbox.value for checkbox in at.checkbox} == {
        "**Subtitle**": True,
        "**Footnote**": True,
        "**Map settings › Time**": True,
    }
    assert at.markdown[-1].value.endswith("Selected entities")

    at = at.radio[0].set_value(cr.STAGING).run()
    at = at.checkbox[1].uncheck().run()
    at = _click(at, "Merge into staging")
    # In particular, none of the schema's defaults is filled in: the chart would stop following its indicator
    assert written == [("config", 42, {**COMMON, **staging, "subtitle": "B", "map": {"time": 2024}}, 13)]
    assert at.text[0].value == "**a-chart**: merged 2 changes into staging"


@pytest.mark.parametrize("text", ['["Kenya", ', "{1, 2}"])
def test_a_text_that_is_not_a_value_is_not_written(cr, written, text):
    at = _open(None, {"selectedEntityNames": ["World"]}, {"selectedEntityNames": ["Kenya"]})
    at = at.radio[0].set_value(cr.STAGING).run()
    assert at.text_area[0].value == json.dumps(["Kenya"], indent=2)
    at = at.text_area[0].set_value(text).run()
    at = _click(at, "Merge into staging")
    assert at.error[0].value.startswith("Nothing was written, because the text for **Selected entities**")
    assert written == [] and not _is_resolved(at)

    at = at.text_area[0].set_value("['Peru']").run()
    at = _click(at, "Merge into staging")
    assert written[0][2]["selectedEntityNames"] == ["Peru"]


def test_an_empty_text_is_not_the_same_as_none(cr, written):
    """Without a subtitle, a chart shows its indicator's. With an empty one, it shows none."""
    at = _open(None, {"subtitle": ""}, {"subtitle": "C"})
    at = at.radio[0].set_value(cr.PRODUCTION).run()
    assert (at.text_area[0].value, at.text_area[0].placeholder) == ("", "Empty")
    _click(at, "Merge into staging")
    assert written.pop() == ("config", 42, {**COMMON, "subtitle": ""}, 13)

    at = _open(None, {}, {"subtitle": "C"})
    at = at.radio[0].set_value(cr.PRODUCTION).run()
    assert at.text_area[0].disabled and at.text_area[0].placeholder == "Not set"
    _click(at, "Merge into staging")
    assert written.pop() == ("config", 42, COMMON, 13)

    # Deleting the text removes the setting
    at = _open(None, {"subtitle": "B"}, {"subtitle": "C"})
    at = at.radio[0].set_value(cr.STAGING).run()
    at = at.text_area[0].set_value("").run()
    _click(at, "Merge into staging")
    assert written.pop() == ("config", 42, COMMON, 13)


def test_staging_can_stay_as_it_is(cr, written):
    before, production, staging = {"title": "A", "note": "A"}, {"title": "B", "note": "B"}, {"title": "C", "note": "A"}
    at = _click(_open(before, production, staging), "Keep staging as it is")
    assert _is_resolved(at)

    # The same, one by one
    at = _open(before, production, staging)
    at = at.radio[0].set_value(cr.STAGING).run()
    at = at.checkbox[0].uncheck().run()
    at = _click(at, "Merge into staging")
    assert _is_resolved(at)
    assert at.text[0].value == "**a-chart**: conflict resolved, staging stays as it is"

    # Production's edits didn't change anything that staging doesn't have
    at = _open({"title": "A"}, {"title": "A"}, {"title": "C"})
    assert "There is nothing to merge." in [markdown.value for markdown in at.markdown]
    assert _is_resolved(_click(at, "Mark as resolved"))
    assert written == []


@pytest.mark.parametrize(
    ("change", "reason"),
    [({"title": "Fail"}, "no such chart"), ({"maxTime": "latest"}, "'latest' is not of type 'number'")],
)
def test_a_failed_write_leaves_the_conflict_open(cr, written, change, reason):
    at = _click(_open({}, change, {}), "Merge into staging")
    assert at.error[0].value.startswith("The chart couldn't be updated on staging") and reason in at.error[0].value
    assert written == [] and not _is_resolved(at)


def test_what_is_not_in_the_config_has_its_own_calls(cr, written):
    from apps.wizard.app_pages.chart_diff.config_merge import PUBLISHED, TAGS, UNKNOWN, Difference

    tags = [{"id": 1, "name": "Health"}]
    others = [
        Difference(PUBLISHED, "Publication", UNKNOWN, True, False, None),
        Difference(TAGS, "Topic tags", [], tags, [], cr.PRODUCTION),
    ]
    data_page = {"forceDatapage": False}
    at = _open(data_page, {"forceDatapage": True}, data_page, others)
    # Revisions don't tell who changed whether it's published or has a data page
    assert [radio.label for radio in at.radio] == ["Version of Always has a data page", "Version of Publication"]
    at.radio[0].set_value(cr.PRODUCTION)
    at = at.radio[1].set_value(cr.PRODUCTION).run()
    # There's no text to edit
    assert len(at.text_area) == 0
    _click(at, "Merge into staging")
    assert written == [("settings", 42, True, True), ("tags", 42, tags)]


def test_indicators_that_staging_lacks_are_not_offered(cr, written):
    from apps.wizard.app_pages.chart_diff.config_merge import DIMENSIONS, Difference

    ours, theirs = COMMON["dimensions"], [{"property": "y", "variableId": -5}]
    indicators = Difference(
        DIMENSIONS, "Indicators", ours, theirs, ours, changed_in=cr.PRODUCTION, missing_indicators=("Deaths",)
    )
    at = _open({}, {}, {}, [indicators])
    assert len(at.checkbox) == 0 and at.radio[0].options == ["Use staging"]
    assert any("doesn't have the indicators that production uses: Deaths." in text.value for text in at.markdown)


def test_text_of_a_setting(cr):
    # The type of the value decides how its text is read
    assert cr.parse_field_text("note", "2024", "2023") == "2024"
    assert cr.parse_field_text("note", "null", "text") == "null"
    assert cr.parse_field_text("maxTime", "2024", 2023) == 2024
    assert cr.parse_field_text("selectedEntityNames", "['Chad', 'Peru']", ["Kenya"]) == ["Chad", "Peru"]

    # Without a change, the value stays exactly as it was
    value = ["Kenya", "Peru"]
    text = cr.as_text(value)
    assert cr.resolve_field_value("selectedEntityNames", text, text, value) is value
    assert cr.resolve_field_value("subtitle", " ", "A subtitle", "A subtitle") is None
