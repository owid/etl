"""Tests for `etl.viz.chart.upsert._build_chart_config`.

`_build_chart_config` translates a zero-dimension chart's single `View`
(its `config` + `indicators`) into the grapher chart-config dict that gets
written to `chart_configs.etlConfig`. The only external dependency is
`map_indicator_path_to_id` (a DB lookup), which is mocked here so the tests
stay pure.
"""

from unittest.mock import MagicMock, patch

import pytest

from etl.config import DEFAULT_GRAPHER_SCHEMA
from etl.viz.chart.model.core import Chart, Definitions
from etl.viz.chart.model.dimension import Dimension, DimensionChoice
from etl.viz.chart.model.view import View, ViewIndicators
from etl.viz.chart.upsert import _build_chart_config, upsert_single_chart

# Catalog-path -> variable-id map used to stub the DB lookup.
_PATH_TO_ID = {
    "table#ind1": 111,
    "table#ind2": 222,
    "table#x": 333,
    "table#size": 444,
    "table#color": 555,
}


def _make_view(indicators: dict, config: dict | None = None) -> View:
    return View(
        dimensions={},
        indicators=ViewIndicators.from_dict(indicators),
        config=config,
    )


def _build(view: View, slug: str = "my-chart", grapher_schema: str = DEFAULT_GRAPHER_SCHEMA) -> dict:
    with patch(
        "etl.viz.chart.upsert.map_indicator_path_to_id",
        side_effect=lambda path: _PATH_TO_ID[path],
    ):
        return _build_chart_config(view, slug, grapher_schema)


def test_single_y_indicator():
    config = _build(_make_view({"y": "table#ind1"}))
    assert config["slug"] == "my-chart"
    assert config["$schema"] == DEFAULT_GRAPHER_SCHEMA
    assert config["dimensions"] == [{"property": "y", "variableId": 111}]


def test_chart_pin_becomes_the_config_schema():
    """The chart's `grapher_schema` is what a single chart stores as `$schema`.

    A chart config has no `grapherConfigSchema` indirection, so this is the only place the pin can
    land. It used to be ignored here in favour of `DEFAULT_GRAPHER_SCHEMA`, which silently told
    grapher every ETL-authored chart was written against the version of the day.
    """
    older = "https://files.ourworldindata.org/schemas/grapher-schema.008.json"
    config = _build(_make_view({"y": "table#ind1"}), grapher_schema=older)
    assert config["$schema"] == older


def test_multiple_y_indicators_preserve_order():
    config = _build(_make_view({"y": ["table#ind1", "table#ind2"]}))
    assert config["dimensions"] == [
        {"property": "y", "variableId": 111},
        {"property": "y", "variableId": 222},
    ]


def test_axis_order_is_y_x_size_color():
    # Indicators declared out of order; output must follow _AXIS_ORDER.
    view = _make_view(
        {
            "color": "table#color",
            "size": "table#size",
            "x": "table#x",
            "y": "table#ind1",
        }
    )
    config = _build(view)
    assert [(d["property"], d["variableId"]) for d in config["dimensions"]] == [
        ("y", 111),
        ("x", 333),
        ("size", 444),
        ("color", 555),
    ]


def test_indicator_display_is_attached():
    view = _make_view({"y": [{"catalogPath": "table#ind1", "display": {"name": "Label A"}}]})
    config = _build(view)
    assert config["dimensions"] == [{"property": "y", "variableId": 111, "display": {"name": "Label A"}}]


def test_sort_column_slug_rewritten_to_id_string():
    view = _make_view({"y": "table#ind1"}, config={"sortColumnSlug": "table#ind2"})
    config = _build(view)
    assert config["sortColumnSlug"] == "222"


def test_map_column_slug_rewritten_to_id_string():
    view = _make_view({"y": "table#ind1"}, config={"map": {"columnSlug": "table#ind2"}})
    config = _build(view)
    assert config["map"]["columnSlug"] == "222"


def test_existing_schema_is_preserved():
    custom_schema = "https://files.ourworldindata.org/schemas/grapher-schema.001.json"
    view = _make_view({"y": "table#ind1"}, config={"$schema": custom_schema})
    config = _build(view)
    assert config["$schema"] == custom_schema


def test_no_indicators_raises():
    view = _make_view({})
    with pytest.raises(ValueError, match="no indicators"):
        _build(view)


def test_chart_config_id_required_for_single_charts():
    chart = Chart(
        catalog_path="animal_welfare/latest/my_chart#my_chart",
        dimensions=[],
        views=[_make_view({"y": "table#ind1"})],
        _definitions=Definitions(),
    )
    with pytest.raises(ValueError, match="missing a top-level `chart_config_id`"):
        chart.validate_chart_config_id()


def _single_chart(chart_config_id) -> Chart:
    return Chart(
        catalog_path="animal_welfare/latest/my_chart#my_chart",
        dimensions=[],
        views=[_make_view({"y": "table#ind1"})],
        chart_config_id=chart_config_id,
        _definitions=Definitions(),
    )


def test_chart_config_id_must_be_a_uuid():
    with pytest.raises(ValueError, match="invalid `chart_config_id`"):
        _single_chart("7118").validate_chart_config_id()


def test_chart_config_id_must_be_a_string():
    # An unquoted numeric-looking value in the YAML would arrive as an int.
    with pytest.raises(ValueError, match="expected a UUID string, got int"):
        _single_chart(7118).validate_chart_config_id()  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "value",
    [
        # All of these parse as UUIDs but wouldn't match the CHAR(36) lookup key in grapher.
        "0191b6c7559570b28d30fa03fccd7add",
        "{0191b6c7-5595-70b2-8d30-fa03fccd7add}",
        "urn:uuid:0191b6c7-5595-70b2-8d30-fa03fccd7add",
        "0191B6C7-5595-70B2-8D30-FA03FCCD7ADD",
    ],
)
def test_chart_config_id_must_be_canonical(value):
    with pytest.raises(ValueError, match="non-canonical `chart_config_id`"):
        _single_chart(value).validate_chart_config_id()


def test_chart_config_id_warns_when_not_uuid7(capsys):
    # A canonical UUIDv4 is accepted but flagged — grapher only ever mints v7.
    _single_chart("6e8bc430-9c3a-41d9-a52e-b0a9b8b64f3d").validate_chart_config_id()
    assert "chart.chart_config_id.not_uuid7" in capsys.readouterr().out


def test_chart_config_id_accepted_for_single_charts():
    chart = Chart(
        catalog_path="animal_welfare/latest/my_chart#my_chart",
        dimensions=[],
        views=[_make_view({"y": "table#ind1"})],
        chart_config_id="0191b6c7-5595-70b2-8d30-fa03fccd7add",
        _definitions=Definitions(),
    )
    # Should not raise.
    chart.validate_chart_config_id()


def test_chart_config_id_rejected_on_mdims():
    chart = Chart(
        catalog_path="animal_welfare/latest/my_mdim#my_mdim",
        dimensions=[Dimension(slug="sex", name="Sex", choices=[DimensionChoice(slug="female", name="Female")])],
        views=[View(dimensions={"sex": "female"}, indicators=ViewIndicators.from_dict({"y": "table#ind1"}))],
        chart_config_id="0191b6c7-5595-70b2-8d30-fa03fccd7add",
        _definitions=Definitions(),
    )
    with pytest.raises(ValueError, match="declares `chart_config_id` but has dimensions"):
        chart.validate_chart_config_id()


def test_new_chart_config_id_is_valid_uuid7_and_time_ordered():
    import time
    import uuid as uuid_module

    from etl.viz.chart.upsert import new_chart_config_id

    before_ms = time.time_ns() // 1_000_000
    generated = uuid_module.UUID(new_chart_config_id())
    after_ms = time.time_ns() // 1_000_000

    assert generated.version == 7
    assert generated.variant == uuid_module.RFC_4122
    # The top 48 bits are the unix-ms timestamp.
    assert before_ms <= generated.int >> 80 <= after_ms


def _single_choice_mdim() -> Chart:
    # A genuine mdim whose only dimension has a single choice in use — after
    # `prune_dimensions()` its dimension list is empty, but it must NOT be
    # reclassified as a single chart (it declared no `chart_config_id`).
    return Chart(
        catalog_path="animal_welfare/latest/my_mdim#my_mdim",
        dimensions=[Dimension(slug="sex", name="Sex", choices=[DimensionChoice(slug="female", name="Female")])],
        views=[View(dimensions={"sex": "female"}, indicators=ViewIndicators.from_dict({"y": "table#ind1"}))],
        _definitions=Definitions(),
    )


def test_pruned_mdim_is_not_reclassified_as_chart():
    chart = _single_choice_mdim()
    chart.validate_chart_config_id()  # passes as an mdim
    chart.prune_dimensions()
    assert chart.dimensions == []
    with pytest.raises(ValueError, match="pass `prune_dimensions=False`"):
        chart.upsert_to_db(owid_env=object())  # type: ignore[arg-type]


def test_declared_single_chart_routes_to_chart_upsert():
    chart = _single_chart("0191b6c7-5595-70b2-8d30-fa03fccd7add")
    with patch("etl.viz.chart.upsert.upsert_single_chart") as mock_upsert:
        chart.upsert_to_db(owid_env=object())  # type: ignore[arg-type]
    mock_upsert.assert_called_once()


def _admin_api_mock(**returns) -> MagicMock:
    admin_api = MagicMock()
    for method, value in returns.items():
        getattr(admin_api, method).return_value = value
    return admin_api


def _upsert_single_chart(chart: Chart, admin_api: MagicMock) -> None:
    with (
        patch("etl.viz.chart.upsert.AdminAPI", return_value=admin_api),
        patch("etl.viz.chart.upsert.map_indicator_path_to_id", side_effect=lambda path: _PATH_TO_ID[path]),
    ):
        upsert_single_chart(chart, owid_env=MagicMock())


def test_single_chart_requires_slug():
    chart = _single_chart("0191b6c7-5595-70b2-8d30-fa03fccd7add")
    with pytest.raises(ValueError, match="missing a top-level `slug`"):
        chart.validate_slug()


def test_mdim_does_not_require_slug():
    # Should not raise.
    _single_choice_mdim().validate_slug()


def test_single_chart_sends_config_slug():
    chart = _single_chart("0191b6c7-5595-70b2-8d30-fa03fccd7add")
    chart.grapher_schema = "011"
    chart.slug = "short-slug"
    admin_api = _admin_api_mock(upsert_chart_etl_config={"chartId": 1, "created": True})
    _upsert_single_chart(chart, admin_api)
    assert admin_api.upsert_chart_etl_config.call_args.kwargs["grapher_config"]["slug"] == "short-slug"


def _mdim_with_slug(slug: str | None) -> Chart:
    chart = _single_choice_mdim()
    chart.grapher_schema = "011"
    chart.slug = slug
    return chart


def _upsert_mdim(chart: Chart, admin_api: MagicMock) -> None:
    with patch("etl.viz.chart.model.core.AdminAPI", return_value=admin_api):
        chart.upsert_to_db(owid_env=MagicMock())


def test_mdim_slug_is_set_when_missing():
    admin_api = _admin_api_mock(put_mdim_config={"success": True, "id": 7}, get_mdim={"slug": None})
    _upsert_mdim(_mdim_with_slug("my-mdim"), admin_api)
    admin_api.set_mdim_slug.assert_called_once_with(7, "my-mdim", user_id=None)
    # The slug lives on the mdim row, not in its config.
    assert "slug" not in admin_api.put_mdim_config.call_args.args[1]


def test_mdim_slug_is_never_changed_from_etl(capsys):
    admin_api = _admin_api_mock(put_mdim_config={"success": True, "id": 7}, get_mdim={"slug": "renamed-in-admin"})
    _upsert_mdim(_mdim_with_slug("my-mdim"), admin_api)
    admin_api.set_mdim_slug.assert_not_called()
    assert "chart.mdim.slug_not_applied" in capsys.readouterr().out


def test_mdim_without_slug_leaves_grapher_slug_alone():
    admin_api = _admin_api_mock(put_mdim_config={"success": True, "id": 7})
    _upsert_mdim(_mdim_with_slug(None), admin_api)
    admin_api.get_mdim.assert_not_called()
    admin_api.set_mdim_slug.assert_not_called()


def test_mdim_push_is_credited_to_the_person_behind_it():
    """The config and the slug the ETL sets are both pushed as the user `user_id_to_credit` picks."""
    admin_api = _admin_api_mock(put_mdim_config={"success": True, "id": 7}, get_mdim={"slug": None})
    with patch("etl.viz.chart.model.core.user_id_to_credit", return_value=62):
        _upsert_mdim(_mdim_with_slug("my-mdim"), admin_api)
    assert admin_api.put_mdim_config.call_args.kwargs["user_id"] == 62
    admin_api.set_mdim_slug.assert_called_once_with(7, "my-mdim", user_id=62)


def test_single_chart_push_is_credited_to_the_person_behind_it():
    """The config and, for a new chart, its topic tags are both pushed as the user `user_id_to_credit` picks."""
    chart = _single_chart("0191b6c7-5595-70b2-8d30-fa03fccd7add")
    chart.grapher_schema = "011"
    chart.slug = "my-chart"
    chart.topic_tags = ["Energy"]
    admin_api = _admin_api_mock(upsert_chart_etl_config={"chartId": 1, "created": True})
    energy = {"id": 3, "name": "Energy", "isApproved": True, "keyChartLevel": 0}
    with (
        patch("etl.viz.chart.upsert.user_id_to_credit", return_value=62),
        patch("etl.viz.chart.upsert._resolve_topic_tags", return_value=[energy]),
    ):
        _upsert_single_chart(chart, admin_api)
    assert admin_api.upsert_chart_etl_config.call_args.kwargs["user_id"] == 62
    admin_api.set_tags.assert_called_once_with(chart_id=1, tags=[energy], user_id=62)
