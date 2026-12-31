"""Tests for the views of a chart that show what changed in it."""

import pytest

from apps.wizard.app_pages.chart_diff.data_changes import summarize_data_change

COUNTRIES = {1: "France", 2: "Norway", 3: "Tuvalu", 4: "Kosovo"}
CONFIG = {"selectedEntityNames": ["France"], "dimensions": [{"variableId": 7, "property": "y"}]}


@pytest.fixture
def views_of():
    # Imported here because it takes seconds (see the note in `test_chart_diff.py`)
    from apps.wizard.app_pages.chart_diff.chart_changes import (
        ChartComparison,
        Indicator,
        IndicatorComparison,
        IndicatorPair,
        SettingChange,
    )
    from apps.wizard.app_pages.chart_diff.suggested_views import suggested_views

    def _views_of(old, new, config=None, old_config=None, factors=(1, 1), changed_groups=(), others=()):
        """Name and settings of the views suggested for a chart whose indicator had `old` and now has `new` points.

        `others` are the old and new points of its other indicators, if it has any.
        """

        def _data(points):
            return {key: [p[i] for p in points] for i, key in enumerate(("entities", "years", "values"))}

        metadata = {"dimensions": {"entities": {"values": [{"id": i, "name": n} for i, n in COUNTRIES.items()]}}}
        comparisons = [
            IndicatorComparison(
                IndicatorPair("y", *[Indicator(id_, "Deaths", "grapher/a#a")] * 2),
                data=summarize_data_change(_data(old), metadata, _data(new), metadata),
                conversion_factors=factors,
            )
            for id_, (old, new) in enumerate([(old, new), *others], start=7)
        ]
        settings = [SettingChange(group, "Label", 1, 2) for group in changed_groups]
        config = {**CONFIG, **(config or {})}
        views = suggested_views(old_config or config, config, ChartComparison(settings, comparisons))
        return {view.name: view.settings for view in views}

    return _views_of


OLD = [(1, 2000, 100.0), (1, 2001, 100.0), (2, 2000, 50.0), (2, 2001, 50.0), (3, 2000, 0.5), (3, 2001, 0.5)]


def test_largest_changes_are_shown_with_others_of_a_similar_size(views_of):
    new = [(1, 2000, 90.0), (1, 2001, 100.0), (2, 2000, 50.0), (2, 2001, 80.0), (3, 2000, 0.5), (3, 2001, 0.6)]
    views = views_of(OLD, new)
    # Next to the others, Tuvalu would be a flat line at 0. Each view has the same axis in both versions.
    assert list(views) == ["Largest changes: Norway, France", "More changes: Tuvalu"]
    assert views["Largest changes: Norway, France"] == {
        "selectedEntityNames": ["Norway", "France"],
        "tab": "chart",
        "minTime": "earliest",
        "maxTime": "latest",
        "yAxis": {"max": 100.0},
    }
    assert views["More changes: Tuvalu"]["yAxis"] == {"max": 0.6}


def test_largest_change_in_any_of_the_indicators_counts(views_of):
    first = (OLD, [(1, 2000, 90.0), *OLD[1:]])
    # Norway has both the largest revision, in this one, and the smallest, in the next one
    second = (OLD, [*OLD[:2], (2, 2000, 25.0), *OLD[3:]])
    third = ([(2, 2000, 200.0), (2, 2001, 200.0)], [(2, 2000, 200.0), (2, 2001, 199.0)])
    views = views_of(*first, others=[second, third])
    assert list(views) == ["Largest changes: Norway, France"]
    # The axis has room for all the indicators
    assert views["Largest changes: Norway, France"]["yAxis"] == {"max": 200.0}


def test_fewer_entities_fit_in_a_chart_with_many_indicators(views_of):
    new = [(e, y, v * 2) for e, y, v in OLD[:4]]
    bars = {"chartTypes": ["DiscreteBar"], "dimensions": [{"variableId": i, "property": "y"} for i in range(7, 37)]}
    assert list(views_of(OLD[:4], new, bars)) == ["Largest changes: France", "More changes: Norway"]


def test_entities_of_a_scatter_plot_are_shown_together(views_of):
    new = [(1, 2000, 90.0), *OLD[1:4], (3, 2000, 0.4), OLD[5]]
    assert list(views_of(OLD, new)) == ["Largest changes: Tuvalu", "More changes: France"]
    assert list(views_of(OLD, new, {"chartTypes": ["ScatterPlot"]})) == ["Largest changes: Tuvalu, France"]


def test_no_view_of_tiny_changes(views_of):
    assert views_of(OLD, [(e, y, v * 1.001) for e, y, v in OLD]) == {}


def test_no_view_of_what_readers_cannot_see(views_of):
    new = [(1, 2000, 90.0), (1, 2001, 100.0), (2, 2000, 50.0), (2, 2001, 80.0)]
    assert list(views_of(OLD[:4], new, {"excludedEntityNames": ["Norway"]})) == ["Largest changes: France"]
    assert list(views_of(OLD[:4], new, {"includedEntityNames": ["Norway"]})) == ["Largest changes: Norway"]
    assert list(views_of(OLD[:4], new, {"timelineMinTime": 2001})) == ["Largest changes: Norway"]


def test_charts_of_a_single_year_open_in_the_year_of_the_change(views_of):
    new = [(1, 2000, 90.0), (1, 2001, 100.0)]
    views = views_of(OLD[:2], new, {"chartTypes": ["DiscreteBar"]})
    assert views["Largest changes: France"] == {
        "selectedEntityNames": ["France"],
        "tab": "chart",
        "minTime": 2000,
        "maxTime": 2000,
    }


def test_axis_is_in_the_units_of_the_chart(views_of):
    new = [(1, 2000, 90.0), (1, 2001, 100.0)]
    assert views_of(OLD[:2], new, factors=(10, 10))["Largest changes: France"]["yAxis"] == {"max": 1000.0}
    # The chart's own conversion takes the place of the indicator's
    config = {"dimensions": [{"variableId": 7, "property": "y", "display": {"conversionFactor": 0.01}}]}
    assert views_of(OLD[:2], new, config, factors=(10, 10))["Largest changes: France"]["yAxis"] == {"max": 1.0}
    # With different units, the same axis would make no sense
    assert "yAxis" not in views_of(OLD[:2], new, factors=(1, 10))["Largest changes: France"]


def test_axis_starts_below_zero_if_the_values_do(views_of):
    views = views_of([(1, 2000, -5.0), (1, 2001, 10.0)], [(1, 2000, -8.0), (1, 2001, 10.0)])
    assert views["Largest changes: France"]["yAxis"] == {"min": -8.0, "max": 10.0}


def test_new_years(views_of):
    # With the countries of the chart, if any of them has data in the new years
    views = views_of(OLD, [*OLD, (1, 2002, 100.0), (1, 2003, 100.0), (2, 2003, 50.0)])
    assert views == {"New years: 2002–2003": {"tab": "chart", "minTime": 1991, "maxTime": "latest"}}
    # Otherwise, with some that do
    views = views_of(OLD, [*OLD, (2, 2002, 50.0)])
    assert views["New year: 2002"]["selectedEntityNames"] == ["Norway"]
    # Before the first year that production has
    views = views_of(OLD, [(1, 1999, 100.0), *OLD])
    assert views == {"New year: 1999": {"tab": "chart", "minTime": "earliest", "maxTime": 2010}}


def test_new_and_removed_entities(views_of):
    new = [*OLD[:4], (4, 2000, 1.0)]
    views = views_of(OLD, new)
    assert list(views) == ["New entities: Kosovo", "Removed entities: Tuvalu"]
    assert views["New entities: Kosovo"]["selectedEntityNames"] == ["Kosovo"]


def test_map_is_suggested_if_its_settings_changed_and_it_is_not_what_opens(views_of):
    changed = {"changed_groups": ["Map settings"]}
    assert views_of(OLD, OLD, {"hasMapTab": True}, **changed) == {"Map": {"tab": "map"}}
    assert views_of(OLD, OLD, {"hasMapTab": True, "tab": "map"}, **changed) == {}
    assert views_of(OLD, OLD, {"hasMapTab": True}) == {}


def test_map_only_charts_have_no_view_of_entities(views_of):
    assert views_of(OLD, [(e, y, v * 2) for e, y, v in OLD], {"chartTypes": [], "hasMapTab": True}) == {}


def test_apply_keeps_the_other_settings():
    from apps.wizard.app_pages.chart_diff.suggested_views import SuggestedView

    config = {"title": "Deaths", "tab": "map", "yAxis": {"min": 0, "scaleType": "log"}}
    view = SuggestedView("Largest changes: France", {"tab": "chart", "yAxis": {"max": 10}})
    assert view.apply(config) == {
        "title": "Deaths",
        "tab": "chart",
        "yAxis": {"min": 0, "scaleType": "log", "max": 10},
    }
    assert config["tab"] == "map" and "max" not in config["yAxis"]
