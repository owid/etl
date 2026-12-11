"""Tests for etl.viz.chart.core.from_charts."""

import pytest

from etl.viz.chart.core.from_charts import view_from_chart
from etl.viz.chart.model.core import Chart


def _single_chart(**view) -> Chart:
    return Chart.from_dict(
        {
            "catalog_path": "un/latest/infant_mortality#infant_mortality",
            "dimensions": [],
            "views": [{"dimensions": {}, "indicators": {"y": [{"catalogPath": "igme#rate"}]}, **view}],
        }
    )


def test_view_from_chart_takes_indicators_and_config():
    chart = _single_chart(
        config={"title": "Infant mortality rate", "selectedEntityNames": ["India"], "variantName": "UN IGME"}
    )

    view = view_from_chart(chart, {"indicator": "infant_mortality", "source": "un_igme"})

    assert view.dimensions == {"indicator": "infant_mortality", "source": "un_igme"}
    assert view.indicators.y is not None
    assert [i.catalogPath for i in view.indicators.y] == ["igme#rate"]
    # The chart's own selection and admin label stay behind.
    assert view.config == {"title": "Infant mortality rate"}


def test_view_from_chart_does_not_share_state_with_the_chart():
    chart = _single_chart(config={"map": {"timeTolerance": 5}})

    view = view_from_chart(chart, {"indicator": "infant_mortality"})
    assert view.config is not None
    view.config["map"]["timeTolerance"] = 1

    assert chart.views[0].config == {"map": {"timeTolerance": 5}}


def test_view_from_chart_rejects_multidims():
    chart = Chart.from_dict(
        {
            "catalog_path": "un/latest/mortality#mortality",
            "dimensions": [{"slug": "sex", "name": "Sex", "choices": [{"slug": "f", "name": "Female"}]}],
            "views": [{"dimensions": {"sex": "f"}, "indicators": {"y": [{"catalogPath": "igme#rate"}]}}],
        }
    )

    with pytest.raises(ValueError, match="not a single chart"):
        view_from_chart(chart, {"indicator": "infant_mortality"})


def test_saved_single_chart_can_be_read_back(tmp_path):
    """Saving drops the empty `dimensions` of a single chart's view; loading restores it."""
    chart = _single_chart(config={"title": "Infant mortality rate"})
    path = tmp_path / "infant_mortality.config.json"
    chart.save_file(path)

    loaded = Chart.load(str(path))

    assert loaded.views[0].dimensions == {}
    assert view_from_chart(loaded, {"indicator": "infant_mortality"}).config == {"title": "Infant mortality rate"}


def test_view_keeps_empty_items_that_hold_a_position():
    # A map's custom colors are matched to bins by position: the fourth bin is the orange one.
    colors = {"map": {"colorScale": {"customNumericColors": [None, None, None, "#fca55a", None]}}}
    chart = _single_chart(config=colors)

    view = view_from_chart(chart, {"indicator": "malaria"})

    # Empty items at the end go; the ones before a value stay.
    assert view.to_dict()["config"]["map"]["colorScale"]["customNumericColors"] == [None, None, None, "#fca55a"]
