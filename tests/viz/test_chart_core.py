"""Tests for etl.viz.chart.core.combine module.

This module tests the functionality of combining configuration dimensions,
which is used to merge automatically generated dimensions with YAML-configured
dimensions in ETL chart processing.
"""

from unittest.mock import patch

import pytest

from etl.viz.chart.core.combine import (
    _update_choice_slugs_in_views,
    combine_charts,
    combine_config_dimensions,
)
from etl.viz.chart.core.utils import create_chart_from_config


def _make_sub_explorer(
    view_type: str,
    catalog_path: str,
    *,
    extra_dimensions: list[dict] | None = None,
    extra_view_dimensions: dict[str, str] | None = None,
):
    """Build a minimal Explorer sub-chart for combine tests.

    Each sub-chart has one ``view_type`` dimension (with a single choice) and one
    view referencing a fake catalog path. Extra dimensions can be passed via
    ``extra_dimensions`` (e.g. a checkbox dim) — they're appended to the dimensions
    list, and ``extra_view_dimensions`` adds the corresponding choice to the view.
    """
    config = {
        "config": {
            "explorerTitle": "Test Explorer",
            "explorerSubtitle": "",
            "isPublished": False,
        },
        "title": {"title": f"Test {view_type}", "title_variant": ""},
        "default_selection": ["World"],
        "dimensions": [
            {
                "slug": "view_type",
                "name": "View type",
                "choices": [{"slug": view_type, "name": view_type}],
            },
            *(extra_dimensions or []),
        ],
        "views": [
            {
                "dimensions": {"view_type": view_type, **(extra_view_dimensions or {})},
                "indicators": {"y": [{"catalogPath": f"{catalog_path}#{view_type}"}]},
            },
        ],
    }
    # process_views attempts to expand catalog paths against table mappings — we use
    # already-complete fake paths, so the side trip to MySQL/the catalog is unnecessary.
    with patch("etl.viz.chart.core.utils.process_views"):
        return create_chart_from_config(
            config,
            dependencies=set(),
            catalog_path=f"{catalog_path}#test_explorer",
            explorer=True,
            validate_schema=False,
        )


CHECKBOX_DIM = {
    "slug": "by_stage",
    "name": "By stage of supply chain",
    "choices": [
        {"slug": "combined", "name": ""},
        {"slug": "stages", "name": "By stage of supply chain"},
    ],
    "presentation": {
        "type": "checkbox",
        "choice_slug_true": "stages",
    },
}


def test_combine_config_dimensions_overwrite_and_order():
    """Test that YAML config dimensions overwrite auto dimensions and maintain proper ordering.

    This test verifies that:
    1. When both auto and YAML configs have dimensions with the same slug, YAML takes precedence
    2. YAML dimensions are placed first in the combined result
    3. Auto dimensions not present in YAML are appended after YAML dimensions
    4. Names and choices from YAML config properly override auto config values
    """
    auto = [
        {"slug": "a", "name": "Auto A", "choices": [{"slug": "a1", "name": "A1"}]},
        {"slug": "b", "name": "Auto B", "choices": [{"slug": "b1", "name": "B1"}]},
    ]
    yaml_conf = [
        {"slug": "b", "name": "Yaml B", "choices": [{"slug": "b1", "name": "B1_yaml"}]},
        {"slug": "c", "name": "Yaml C", "choices": [{"slug": "c1", "name": "C1"}]},
    ]

    combined = combine_config_dimensions(auto, yaml_conf)
    slugs = [d["slug"] for d in combined]
    assert slugs == ["b", "c", "a"]
    assert combined[0]["name"] == "Yaml B"
    assert combined[0]["choices"][0]["name"] == "B1_yaml"
    assert combined[1]["slug"] == "c"


def test_combine_config_dimensions_choices_top():
    """Test the choices_top parameter behavior when combining dimension choices.

    This test verifies that:
    1. When choices_top=True: YAML choices are placed first, followed by auto choices
    2. When choices_top=False: auto choices are placed first, followed by YAML choices
    3. Choices with the same slug are merged, with YAML overriding auto properties
    4. The order of choices can be controlled via the choices_top parameter
    """
    auto = [
        {
            "slug": "dim",
            "name": "Dim",
            "choices": [
                {"slug": "a", "name": "A"},
                {"slug": "b", "name": "B"},
            ],
        }
    ]
    yaml_conf = [
        {
            "slug": "dim",
            "name": "DimY",
            "choices": [
                {"slug": "a", "name": "A_yaml"},
                {"slug": "c", "name": "C"},
            ],
        }
    ]

    res_top = combine_config_dimensions(auto, yaml_conf, choices_top=True)
    assert [c["slug"] for c in res_top[0]["choices"]] == ["a", "b", "c"]

    res_bottom = combine_config_dimensions(auto, yaml_conf, choices_top=False)
    assert [c["slug"] for c in res_bottom[0]["choices"]] == ["a", "c", "b"]


# ---------------------------------------------------------------------------
# combine_charts — multi-table workflow
# ---------------------------------------------------------------------------


def test_combine_charts_preserves_yaml_views():
    """Hand-listed YAML views passed through ``config["views"]`` must end up in the
    combined chart alongside the views accumulated from sub-charts.

    ``etl.viz.chart.core.create.create_chart`` strips YAML views from the configs
    handed to per-table sub-charts (so they don't get duplicated). Those views are
    then forwarded here via the ``config`` argument and must be merged into the final
    combined chart — otherwise users authoring a multi-table explorer have no way to
    declare a hand-listed view in YAML.
    """
    # Sub-charts both use by_stage=combined; the YAML view uses by_stage=stages so
    # it occupies a unique dimensional slot (this mirrors the actual food-footprints case
    # where the lifecycle-stage view is the only one with by_stage=stages).
    sub_a = _make_sub_explorer(
        "commodity",
        "poore_2018",
        extra_dimensions=[CHECKBOX_DIM],
        extra_view_dimensions={"by_stage": "combined"},
    )
    sub_b = _make_sub_explorer(
        "specific",
        "clark_2022",
        extra_dimensions=[CHECKBOX_DIM],
        extra_view_dimensions={"by_stage": "combined"},
    )

    yaml_view = {
        "dimensions": {"view_type": "commodity", "by_stage": "stages"},
        "indicators": {"y": [{"catalogPath": "lifecycle#stages"}]},
    }

    config = {
        "config": {
            "explorerTitle": "Combined",
            "explorerSubtitle": "",
            "isPublished": False,
        },
        "title": {"title": "Combined", "title_variant": ""},
        "default_selection": ["World"],
        "dimensions": [
            {
                "slug": "view_type",
                "name": "View type",
                "choices": [
                    {"slug": "commodity", "name": "commodity"},
                    {"slug": "specific", "name": "specific"},
                ],
            },
            CHECKBOX_DIM,
        ],
        "views": [yaml_view],
    }

    with patch("etl.viz.chart.core.utils.process_views"):
        combined = combine_charts(
            charts=[sub_a, sub_b],
            catalog_path="combined#combined",
            config=config,
            is_explorer=True,
        )

    catalog_paths = [v.indicators.y[0].catalogPath for v in combined.views if v.indicators.y]
    assert "poore_2018#commodity" in catalog_paths, "sub-chart A's view was lost"
    assert "clark_2022#specific" in catalog_paths, "sub-chart B's view was lost"
    assert "lifecycle#stages" in catalog_paths, "YAML hand-listed view was not preserved"


def test_combine_charts_preserves_optional_choice_metadata():
    """Combining charts must not turn missing descriptions or groups into literal 'nan'."""
    choices = [
        {"slug": "total", "name": "Total"},
        {"slug": "fossil", "name": "Fossil fuels", "description": "Coal, oil, and gas", "group": "Aggregates"},
        {"slug": "blank", "name": "Blank", "description": "", "group": ""},
        {"slug": "literal", "name": "Literal", "description": "nan", "group": "nan"},
    ]
    source = {"slug": "source", "name": "Source", "choices": choices}
    charts = [
        _make_sub_explorer(
            frequency,
            frequency,
            extra_dimensions=[source],
            extra_view_dimensions={"source": "total"},
        )
        for frequency in ["annual", "monthly"]
    ]

    with patch("etl.viz.chart.core.utils.process_views"):
        combined = combine_charts(charts, catalog_path="combined#combined")

    # Identical choices from both charts collapse, preserving text and intentional empty strings.
    assert [choice.to_dict() for choice in combined.get_dimension("source").choices] == choices
    # A dimension with no optional metadata must also stay clean when another dimension has it.
    assert [choice.to_dict() for choice in combined.get_dimension("view_type").choices] == [
        {"slug": "annual", "name": "annual"},
        {"slug": "monthly", "name": "monthly"},
    ]


def test_combine_charts_preserves_missing_metadata_when_resolving_conflicts():
    """A missing description and a populated one remain distinct choices with valid view references."""
    choices = [
        {"slug": "total", "name": "Total"},
        {"slug": "total", "name": "Total", "description": "All sources", "group": "Aggregates"},
    ]
    charts = [
        _make_sub_explorer(
            frequency,
            frequency,
            extra_dimensions=[{"slug": "source", "name": "Source", "choices": [choice]}],
            extra_view_dimensions={"source": "total"},
        )
        for frequency, choice in zip(["annual", "monthly"], choices)
    ]

    with patch("etl.viz.chart.core.utils.process_views"):
        combined = combine_charts(charts, catalog_path="combined#combined")

    assert [choice.to_dict() for choice in combined.get_dimension("source").choices] == [
        {**choice, "slug": f"total__{i}"} for i, choice in enumerate(choices)
    ]
    assert [view.dimensions["source"] for view in combined.views] == ["total__0", "total__1"]


def test_combine_charts_allows_identical_checkbox_dim():
    """When every sub-chart declares the same checkbox dimension (same slug, same
    choice slugs, same ``choice_slug_true``), the combine should succeed — the merge is
    structurally equivalent to a 2-choice radio.
    """
    sub_a = _make_sub_explorer(
        "commodity",
        "poore_2018",
        extra_dimensions=[CHECKBOX_DIM],
        extra_view_dimensions={"by_stage": "combined"},
    )
    sub_b = _make_sub_explorer(
        "specific",
        "clark_2022",
        extra_dimensions=[CHECKBOX_DIM],
        extra_view_dimensions={"by_stage": "combined"},
    )

    config = {
        "config": {
            "explorerTitle": "Combined",
            "explorerSubtitle": "",
            "isPublished": False,
        },
        "title": {"title": "Combined", "title_variant": ""},
        "default_selection": ["World"],
        "dimensions": [
            {
                "slug": "view_type",
                "name": "View type",
                "choices": [
                    {"slug": "commodity", "name": "commodity"},
                    {"slug": "specific", "name": "specific"},
                ],
            },
            CHECKBOX_DIM,
        ],
        "views": [],
    }

    with patch("etl.viz.chart.core.utils.process_views"):
        combined = combine_charts(
            charts=[sub_a, sub_b],
            catalog_path="combined#combined",
            config=config,
            is_explorer=True,
        )

    by_stage_dim = next(d for d in combined.dimensions if d.slug == "by_stage")
    assert by_stage_dim.ui_type == "checkbox", "checkbox presentation was lost during combine"
    assert sorted(c.slug for c in by_stage_dim.choices) == ["combined", "stages"]


def test_combine_charts_rejects_differing_checkbox_dim():
    """When sub-charts declare a checkbox dimension with different choice slugs, the
    combine logic can't safely merge them (the checkbox would silently turn into a 3+-choice
    widget). It should raise a ``NotImplementedError`` with a message pointing at the
    actual problem."""
    sub_a = _make_sub_explorer(
        "commodity",
        "poore_2018",
        extra_dimensions=[CHECKBOX_DIM],
        extra_view_dimensions={"by_stage": "combined"},
    )

    # Sub-B has a checkbox dim with the same name/presentation but a different "off"
    # choice slug. The pre-existing structural-equality check ignores choice slugs, so
    # only the new check (introduced to allow checkbox merging when safe) can detect this.
    different_checkbox = {
        "slug": "by_stage",
        "name": "By stage of supply chain",
        "choices": [
            {"slug": "off", "name": ""},
            {"slug": "stages", "name": "By stage of supply chain"},
        ],
        "presentation": {"type": "checkbox", "choice_slug_true": "stages"},
    }
    sub_b = _make_sub_explorer(
        "specific",
        "clark_2022",
        extra_dimensions=[different_checkbox],
        extra_view_dimensions={"by_stage": "off"},
    )

    config = {
        "config": {"explorerTitle": "Combined", "explorerSubtitle": "", "isPublished": False},
        "title": {"title": "Combined", "title_variant": ""},
        "default_selection": ["World"],
        "dimensions": [],
        "views": [],
    }

    with patch("etl.viz.chart.core.utils.process_views"):
        with pytest.raises(NotImplementedError, match="Checkbox dimension"):
            combine_charts(
                charts=[sub_a, sub_b],
                catalog_path="combined#combined",
                config=config,
                is_explorer=True,
            )


# ---------------------------------------------------------------------------
# _update_choice_slugs_in_views — defensive NaN handling
# ---------------------------------------------------------------------------


def test_update_choice_slugs_in_views_handles_nan_entries_from_unstack():
    """Regression: ``_extract_choice_slug_changes`` builds its renames dict via
    ``pd.DataFrame.unstack(...).to_dict()``, which leaves NaN placeholders for
    ``(chart, dimension)`` pairs where another chart had conflicts but
    this one didn't. ``_update_choice_slugs_in_views`` must drop those non-dict
    entries before calling ``pd.DataFrame.replace`` — pandas rejects a nested
    mapping unless every top-level value is also a mapping
    (``TypeError: If a nested mapping is passed, all values of the top level
    mapping must be mappings``).

    Mirrors ``test_handles_nan_entries_from_unstack`` in ``test_core_create.py``,
    which locks down the same NaN sanitization at the other consumer of
    ``_extract_choice_slug_changes`` (``_remap_choice_renames``).
    """
    nan = float("nan")

    # Two sub-charts, each with one view referencing its own view_type slug.
    sub_a = _make_sub_explorer("a", "src_a")
    sub_b = _make_sub_explorer("b", "src_b")
    charts_by_id = {"0": sub_a, "1": sub_b}

    # Shape produced by ``.unstack("chart_id").to_dict()`` when sub_a had a
    # conflict on ``view_type`` and sub_b on an unrelated ``other`` dim; each
    # chart sees a NaN for the other's conflicting dim.
    slug_changes = {
        "0": {"view_type": {"a": "a__0"}, "other": nan},
        "1": {"view_type": nan, "other": {"x": "x__1"}},
    }

    # Should not raise.
    result = _update_choice_slugs_in_views(slug_changes, charts_by_id)

    # sub_a's view dimension got the rename applied.
    assert result["0"].views[0].dimensions["view_type"] == "a__0"
    # sub_b's view dimension was left untouched — its NaN entry was filtered out
    # so ``view_type`` never reached ``.replace``.
    assert result["1"].views[0].dimensions["view_type"] == "b"


def _make_sub_chart(view_type: str, catalog_path: str):
    """Build a minimal (non-explorer) Chart sub-chart for combine tests."""
    config = {
        # Sub-charts are built from the same YAML as the combined one, so they carry its pin.
        "grapher_schema": "008",
        "title": {"title": f"Test {view_type}", "title_variant": ""},
        "default_selection": ["World"],
        "dimensions": [
            {
                "slug": "view_type",
                "name": "View type",
                "choices": [{"slug": view_type, "name": view_type}],
            },
        ],
        "views": [
            {
                "dimensions": {"view_type": view_type},
                "indicators": {"y": [{"catalogPath": f"{catalog_path}#{view_type}"}]},
            },
        ],
    }
    with patch("etl.viz.chart.core.utils.process_views"):
        return create_chart_from_config(
            config,
            dependencies=set(),
            catalog_path=f"{catalog_path}#test_chart",
            validate_schema=False,
        )


def test_combine_charts_preserves_grapher_schema():
    """The combined chart must keep the `grapher_schema` pin from the YAML config.

    Multi-table MDIMs build one sub-chart per table and then combine them, so the pin has to
    survive that round trip — otherwise those MDIMs would silently fall back to the default.
    """
    sub_a = _make_sub_chart("a", "src_a")
    sub_b = _make_sub_chart("b", "src_b")

    with patch("etl.viz.chart.core.utils.process_views"):
        combined = combine_charts(
            charts=[sub_a, sub_b],
            catalog_path="combined#combined",
            config={
                "grapher_schema": "008",
                "title": {"title": "Combined", "title_variant": ""},
                "default_selection": ["World"],
            },
        )

    assert combined.grapher_schema == "008"


def test_update_choice_slugs_in_views_keeps_not_applicable_dimensions():
    """A view whose dimension doesn't apply (`None`) keeps `None`; it used to become the string "None"."""
    chart = _make_sub_explorer("a", "src_a")
    chart.views[0].dimensions["source"] = None

    _update_choice_slugs_in_views({"0": {"view_type": {"a": "a__0"}}}, {"0": chart})

    assert chart.views[0].dimensions == {"view_type": "a__0", "source": None}
