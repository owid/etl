"""Tests for mdim view dimensions that don't apply to a view (`None`).

In an mdim, a view can set a dimension to `None` when the dimension doesn't apply to it (e.g. a confidence
interval choice for an indicator without one). Grapher shows the dimension's control disabled with nothing
selected, and only accepts such a config if the dimensions to the left of a dimension decide whether it
applies. These tests check that ETL keeps `None` all the way to the upload, and that it rejects the configs
Grapher would reject, before uploading them.
"""

from unittest.mock import MagicMock, patch

import pytest

from etl.viz.chart.model.core import Chart, Definitions
from etl.viz.chart.model.dimension import Dimension, DimensionChoice, DimensionPresentation
from etl.viz.chart.model.view import View, ViewIndicators
from etl.viz.explorer.core import Explorer

METRIC = Dimension(
    slug="metric",
    name="Metric",
    choices=[DimensionChoice(slug="deaths", name="Deaths"), DimensionChoice(slug="wars", name="Wars")],
)
# Only deaths have a confidence interval.
ESTIMATE = Dimension(
    slug="estimate",
    name="Estimate",
    choices=[DimensionChoice(slug="best", name="Best"), DimensionChoice(slug="best_ci", name="With CI")],
    presentation=DimensionPresentation(
        type="toggle-buttons",
        not_applicable_description="Only deaths are estimated with a confidence interval.",
    ),
)
VIEW_DIMENSIONS = [
    {"metric": "deaths", "estimate": "best"},
    {"metric": "deaths", "estimate": "best_ci"},
    {"metric": "wars", "estimate": None},
]


def _chart(view_dimensions: list[dict], dimensions: list[Dimension] | None = None, cls: type[Chart] = Chart) -> Chart:
    return cls(
        catalog_path="war/latest/conflicts#conflicts",
        title={"title": "Conflicts"},
        default_selection=["World"],
        dimensions=[d.copy() for d in (dimensions or [METRIC, ESTIMATE])],
        views=[
            View(dimensions=dict(dims), indicators=ViewIndicators.from_dict({"y": f"table#ind{i}"}))
            for i, dims in enumerate(view_dimensions)
        ],
        _definitions=Definitions(),
    )


def test_from_dict_and_to_dict_keep_not_applicable_dimensions():
    """A YAML `estimate: null` survives the round trip; pruning empty values must not drop it."""
    chart = Chart.from_dict(_chart(VIEW_DIMENSIONS).to_dict())

    assert [view.dimensions for view in chart.views] == VIEW_DIMENSIONS
    assert [view["dimensions"] for view in chart.to_dict()["views"]] == VIEW_DIMENSIONS


def test_valid_when_dimensions_to_the_left_decide():
    # Should not raise: whether `estimate` applies is decided by `metric`, to its left.
    _chart(VIEW_DIMENSIONS).validate_views_with_dimensions()


def test_rejects_dimension_decided_by_a_dimension_to_its_right():
    """Readers could never reach the wars view: they pick an estimate first, and nothing picks "no estimate"."""
    chart = _chart(
        [{"estimate": d["estimate"], "metric": d["metric"]} for d in VIEW_DIMENSIONS],
        dimensions=[ESTIMATE, METRIC],
    )

    with pytest.raises(ValueError, match="Dimension 'estimate' is None in only some of the views with {}"):
        chart.validate_views_with_dimensions()


def test_rejects_dimension_that_applies_to_no_view():
    chart = _chart([{"metric": "deaths", "estimate": None}, {"metric": "wars", "estimate": None}])

    with pytest.raises(ValueError, match="Dimension 'estimate' is None in every view. Remove it instead."):
        chart.validate_views_with_dimensions()


def test_explorers_reject_not_applicable_dimensions():
    explorer = _chart(VIEW_DIMENSIONS, cls=Explorer)

    with pytest.raises(ValueError, match="Explorers don't support dimensions that don't apply"):
        explorer.validate_views_with_dimensions()


def test_snake_case_slugs_keeps_not_applicable_dimensions():
    chart = _chart([*VIEW_DIMENSIONS[:2], {"metric": "Wars-Ongoing", "estimate": None}])
    chart.dimensions[0].choices[1].slug = "Wars-Ongoing"

    chart.snake_case_slugs()

    assert chart.views[2].dimensions == {"metric": "wars_ongoing", "estimate": None}


def test_drop_views_and_matches_select_not_applicable_dimensions():
    chart = _chart(VIEW_DIMENSIONS)

    assert [view.matches(estimate=None) for view in chart.views] == [False, False, True]

    chart.drop_views({"estimate": None})
    assert [view.dimensions for view in chart.views] == VIEW_DIMENSIONS[:2]


def test_upsert_sends_null_dimensions_and_camel_cased_presentation():
    """Grapher reads `null` view dimensions and `presentation.notApplicableDescription`."""
    chart = _chart(VIEW_DIMENSIONS)
    chart.grapher_schema = "011"
    admin_api = MagicMock()
    admin_api.put_mdim_config.return_value = {"success": True, "id": 7}

    with (
        patch("etl.viz.chart.model.core.AdminAPI", return_value=admin_api),
        patch("etl.viz.chart.model.core.replace_catalog_paths_with_ids", side_effect=lambda config: config),
    ):
        chart.upsert_to_db(owid_env=MagicMock())

    config = admin_api.put_mdim_config.call_args.args[1]
    assert [view["dimensions"] for view in config["views"]] == VIEW_DIMENSIONS
    assert config["dimensions"][1]["presentation"] == {
        "type": "toggle-buttons",
        "notApplicableDescription": "Only deaths are estimated with a confidence interval.",
    }


def test_presentation_type_is_optional():
    """Grapher picks the control itself when an mdim dimension sets no type, e.g. only a description."""
    presentation = DimensionPresentation(not_applicable_description="Doesn't apply.")
    dimension = Dimension(slug="estimate", name="Estimate", choices=ESTIMATE.choices, presentation=presentation)

    assert presentation.to_dict() == {"not_applicable_description": "Doesn't apply."}
    assert dimension.ui_type == "dropdown"


def test_multidim_schema_accepts_null_dimensions_and_not_applicable_description():
    """The JSON schema accepts `null` in view/default/common_views dimensions and `not_applicable_description`."""
    import jsonschema

    from etl.docs import MULTIDIM_SCHEMA

    chart = _chart(VIEW_DIMENSIONS)
    # Also allow `presentation` with only `not_applicable_description` (no `type`).
    chart.dimensions[1].presentation = DimensionPresentation(
        not_applicable_description="Only deaths have a confidence interval."
    )
    config = {
        **chart.to_dict(),
        "grapher_schema": "011",
        "default_dimensions": {"metric": "wars", "estimate": None},
        "definitions": {
            "common_views": [
                {
                    "dimensions": {"estimate": None},
                    "config": {"hasMapTab": True},
                }
            ]
        },
    }

    jsonschema.validate(config, MULTIDIM_SCHEMA)
