"""Tests for how the changes of a chart are shown."""

import pytest


@pytest.fixture
def wc():
    # Imported here for the reason given in `test_chart_diff.py`
    from apps.wizard.app_pages.chart_diff import what_changed

    return what_changed


def _values(wc, old, new, **kwargs) -> tuple[str, str]:
    from apps.wizard.app_pages.chart_diff.chart_changes import SettingChange

    change = SettingChange("Setting", "Setting", old, new)
    return wc.value_html(change, "old", **kwargs), wc.value_html(change, "new", **kwargs)


def test_differences_are_highlighted(wc):
    assert _values(wc, "Share of men", "Share of women") == (
        "Share of <del>men</del>",
        "Share of <ins>women</ins>",
    )
    assert _values(wc, ["France", "Spain"], ["Spain", "Italy"]) == (
        "<del>France</del>, Spain",
        "Spain, <ins>Italy</ins>",
    )
    assert _values(wc, True, False) == ("<del>Yes</del>", "<ins>No</ins>")
    assert _values(wc, {"a": 1}, {"a": 2}) == (
        "<pre>{\n  &quot;a&quot;: <del>1</del>\n}</pre>",
        "<pre>{\n  &quot;a&quot;: <ins>2</ins>\n}</pre>",
    )


def test_lists_of_objects_have_one_in_each_line(wc):
    old, new = _values(wc, None, [{"text": "War", "time": 1914}, {"text": "Peace", "time": 1918}])
    assert old == '<span class="muted">Not set</span>'
    assert new.count("\n") == 1


def test_missing_values(wc):
    assert _values(wc, None, 2000) == ('<span class="muted">Not set</span>', "<ins>2000</ins>")
    assert _values(wc, "", ["", ""]) == ('<span class="muted">Empty</span>',) * 2


def test_text_is_escaped(wc):
    assert _values(wc, "<script>", "a < b") == (
        "<del>&lt;script&gt;</del>",
        "<ins>a &lt; b</ins>",
    )


def test_colors_have_a_sample(wc):
    old, new = _values(wc, "#ff0000", "red;} body {")
    assert old == '<span class="swatch" style="background: #ff0000"></span><del>#ff0000</del>'
    assert "style" not in new


def test_long_texts_are_cut_to_what_changed(wc):
    text = " ".join(f"word{i}" for i in range(500))
    old, new = _values(wc, text, text.replace("word250 ", "word250 (new) "))
    assert "<ins>" in new and "<del>" not in old
    # The side where nothing was removed shows the same part of the text
    for side in (old, new):
        assert len(side) < 400
        assert "word249" in side and "word251" in side and "word10 " not in side


def test_only_paragraphs_that_changed_are_shown(wc):
    old, new = _values(wc, "- One\n- Two", "- One\n- Two\n- Three", is_metadata=True)
    assert old == '<span class="muted">No other differences</span>'
    assert new == "<ul><li><ins>Three</ins></li></ul>"


def test_same_metadata_change_in_several_indicators_is_listed_once(wc):
    from apps.wizard.app_pages.chart_diff.chart_changes import (
        ChartComparison,
        Indicator,
        IndicatorComparison,
        IndicatorPair,
        SettingChange,
    )

    source = SettingChange("Source", "Source", "UN (2022)", "UN (2024)")
    unit = SettingChange("Unit", "Unit", "people", "persons")
    pairs = [IndicatorPair("y", Indicator(i, f"Name {i}"), Indicator(i, f"Name {i}")) for i in (1, 2)]
    comparison = ChartComparison(
        [], [IndicatorComparison(pairs[0], None, [source]), IndicatorComparison(pairs[1], None, [source, unit])]
    )
    page = wc.what_changed_html(comparison, [])
    assert page.count("<td>Source") == 1 and "2 indicators" in page
    # What readers see most comes first
    assert page.index("<td>Unit") < page.index("<td>Source")


def test_only_the_indicators_that_changed_most_are_in_sight(wc):
    from apps.wizard.app_pages.chart_diff.chart_changes import (
        ChartComparison,
        Indicator,
        IndicatorComparison,
        IndicatorPair,
    )
    from apps.wizard.app_pages.chart_diff.data_changes import DataChange, Revision

    def _page(n: int) -> str:
        """The page of a chart with `n` indicators: the higher the number of one, the larger its revision."""
        comparisons = [
            IndicatorComparison(
                IndicatorPair("y", *[Indicator(i, f"Name {i}")] * 2),
                DataChange(
                    (2000, 2000),
                    (2000, 2000),
                    1,
                    1,
                    n_revised=1,
                    largest_revisions=[Revision("France", 2000, 1, 2, i / 10)],
                ),
            )
            for i in range(1, n + 1)
        ]
        return wc.what_changed_html(ChartComparison([], comparisons), [])

    assert "<details>" not in _page(wc.MAX_INDICATORS)
    page = _page(wc.MAX_INDICATORS + 2)
    in_sight, on_demand = page.split("<details><summary>2 more indicators</summary>")
    assert "Name 6" in in_sight and "Name 3" in in_sight
    assert "<b>Name 2" in on_demand and "<b>Name 1" in on_demand


def test_only_some_changes_of_the_same_setting_are_in_sight(wc):
    from apps.wizard.app_pages.chart_diff.chart_changes import ChartComparison, SettingChange

    names = [SettingChange("Name", "Name", "Old", f"New {i}", (f"Indicator {i}",)) for i in range(1, 6)]
    page = wc.what_changed_html(ChartComparison([*names, SettingChange("Unit", "Unit", "%", "people")], []), [])
    in_sight, on_demand = page.split("<details><summary>2 more changes in the same settings</summary>")
    assert "Indicator 3" in in_sight and "people" in in_sight
    assert "Indicator 4" in on_demand and "Indicator 5" in on_demand


def test_nothing_visible_changed(wc):
    from apps.wizard.app_pages.chart_diff.chart_changes import ChartComparison

    assert "Nothing that makes a difference" in wc.what_changed_html(ChartComparison([], []), [])
