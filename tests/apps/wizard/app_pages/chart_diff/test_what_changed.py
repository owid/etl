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


def test_words_that_changed_next_to_each_other_are_highlighted_together(wc):
    assert _values(wc, "a healthy weight or more", "or much more") == (
        "<del>a healthy weight </del>or more",
        "or <ins>much </ins>more",
    )
    assert _values(wc, "Share of men", "Number of all women") == (
        "<del>Share</del> of <del>men</del>",
        "<ins>Number</ins> of <ins>all women</ins>",
    )


@pytest.fixture
def make(wc):
    """Make comparisons of indicators, given what changed in them."""
    from types import SimpleNamespace

    from apps.wizard.app_pages.chart_diff import chart_changes as cc
    from apps.wizard.app_pages.chart_diff.data_changes import DataChange, Revision

    def _indicator(i: int, metadata=(), size: float = 0, **kwargs):
        revisions = [Revision("France", 2000, 1, 2, size)] if size else []
        data = DataChange((2000, 2000), (2000, 2000), 1, 1, n_revised=len(revisions), largest_revisions=revisions)
        pair = cc.IndicatorPair("y", *[cc.Indicator(i, f"Name {i}")] * 2, **kwargs)
        return cc.IndicatorComparison(pair, None if pair.is_unchanged else data, list(metadata))

    def _page(settings, indicators) -> str:
        return wc.what_changed_html(cc.ChartComparison(list(settings), list(indicators)), [])

    return SimpleNamespace(change=cc.SettingChange, indicator=_indicator, page=_page, display=cc.INDICATOR_DISPLAY)


def _rows(page: str) -> list[str]:
    """The indicators of a page, each with what's in it."""
    return page.split('<details class="indicator">')[1:]


def test_the_chart_comes_before_its_indicators(make):
    title = make.change("Title", "Title", "a", "b")
    page = make.page([title], [make.indicator(1, [make.change("Unit", "Unit", "people", "persons")])])
    assert page.index("<h6>Chart</h6>") < page.index("<td>Title") < page.index("<h6>Indicator</h6>")
    assert page.index("<b>Name 1</b>") < page.index("<td>Unit")
    # A single indicator doesn't have to be opened
    assert not _rows(page)


def test_changes_are_listed_with_their_indicator(make):
    source = make.change("Source", "Source", "UN (2022)", "UN (2024)")
    unit = make.change("Unit", "Unit", "people", "persons")
    unchanged = make.indicator(3, data_changed=False, metadata_changed=False)
    page = make.page([], [make.indicator(1, [source]), make.indicator(2, [source, unit]), unchanged])
    first, second, in_common = _rows(page)
    assert "<td>Unit" not in first and "<td>Unit" in second
    # Listed once, with how many of the indicators changed
    assert "The same in these 2 indicators" in in_common and page.count("<td>Source") == 1
    assert "2 of 3 changed" in page and "Name 3" not in page


def test_how_a_chart_shows_its_indicators_is_a_setting_of_the_chart(make):
    def color(old: str, *names: str):
        return make.change(make.display, f"{make.display} › Color", old, "blue", names)

    indicators = [make.indicator(i, data_changed=False, metadata_changed=False) for i in (1, 2)]
    page = make.page([color("red", "Name 1"), color("green", "Name 2")], indicators)
    # One row, with the color of each indicator
    assert page.count("<td>Indicator color") == 1 and not _rows(page) and "<h6>Indicators" not in page
    assert 'Name 1:</span> <del>red</del><br><span class="muted">Name 2:</span> <del>green</del>' in page
    # No names if it's the same in all of them
    assert "Name 1" not in make.page([color("red", "Name 1", "Name 2")], indicators)


def test_all_the_metadata_that_changed_is_listed(make):
    # The chart shows one of them, which isn't a setting of the chart
    decimals = make.change(make.display, f"{make.display} › Decimal places", 1, 0, from_metadata=True)
    fields = ["Update period days", "Display › Decimal places", "Unit"]
    page = make.page([decimals], [make.indicator(1, [make.change(name, name, 1, 0) for name in fields])])
    assert "<h6>Chart</h6>" not in page and page.count("ecimal places") == 1
    # What readers see comes first
    assert page.index("<td>Unit") < page.index("<td>Update period days") < page.index("<td>Display")


def _path(wc, old: str | None, new: str | None) -> str:
    from apps.wizard.app_pages.chart_diff.chart_changes import Indicator, IndicatorPair

    return wc._path_html(IndicatorPair("y", *(Indicator(1, "a", path) if path else None for path in (old, new))))


def test_paths_show_what_changed_in_them(wc):
    old, new = "grapher/un/2022-07-11/wpp/births#rate", "grapher/un/2024-07-12/wpp/births#rate"
    date = '<span class="date">{}</span>'.format
    version = f"<del>{date('2022-07-11')}</del> <ins>{date('2024-07-12')}</ins>"
    assert _path(wc, old, new) == f"<code>un/{version}/wpp/births#rate</code>"
    assert _path(wc, new, new) == _path(wc, None, new) == f"<code>un/{date('2024-07-12')}/wpp/births#rate</code>"
    # Another indicator altogether
    assert _path(wc, "grapher/a/latest/b/c#d", "grapher/un/latest/wpp/births#rate") == (
        "<code><del>a/latest/b/c#d</del> <ins>un/latest/wpp/births#rate</ins></code>"
    )
    assert _path(wc, None, None) == ""


def test_entities_with_smaller_revisions_are_on_demand(wc):
    from apps.wizard.app_pages.chart_diff.data_changes import DataChange, Revision

    def _table(n: int) -> str:
        revisions = [Revision(f"Entity {i}", 2000, 1, 2, 1 / (i + 1), n_revised=1000 + i) for i in range(n)]
        return wc._revisions_table(DataChange(None, None, n, n, largest_revisions=revisions))

    assert _table(0) == ""
    assert "<details" not in _table(wc.MAX_REVISIONS)
    in_sight, on_demand = _table(wc.MAX_REVISIONS + 2).split("Show 2 more")
    assert "<td>Entity 4</td><td>1,004</td><td>2000</td><td>1</td><td>2</td><td>+100%</td>" in in_sight
    assert "Entity 5" not in in_sight and "Entity 6" in on_demand


def test_only_the_indicators_that_changed_most_are_in_sight(wc, make):
    def _page(n: int) -> str:
        """The page of a chart with `n` indicators: the higher the number of one, the larger its revision."""
        return make.page([], [make.indicator(i, size=i / 100) for i in range(1, n + 1)])

    assert "more indicator" not in _page(wc.MAX_INDICATORS)
    n = wc.MAX_INDICATORS + 2
    in_sight, on_demand = _page(n).split("<summary>2 more indicators</summary>")
    assert [f"Name {i}<" in in_sight for i in (n, 3, 2, 1)] == [True, True, False, False]
    assert "<b>Name 2<" in on_demand and "<b>Name 1<" in on_demand
