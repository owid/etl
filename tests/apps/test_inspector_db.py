"""Tests for the links the inspector gives to the views it reports on (no DB)."""

import json

import pandas as pd

from apps.inspector.db import aggregate_multidim_views, build_explorer_url, parse_dimensions


def _rows(view_id: str, chart_config_id: str, mdim_config: dict) -> pd.DataFrame:
    """A view as `fetch_multidim_data` returns it: one row per indicator, here two."""
    row = {
        "id": 1,
        "view_type": "multidim",
        "explorerSlug": "causes-of-death",
        "dimensions": view_id,
        "mdim_published": 1,
        "mdim_catalog_path": "ihme_gbd/latest/causes_of_death#causes_of_death",
        "chartConfigId": chart_config_id,
        "chart_config": "{}",
        "explorer_config": json.dumps(mdim_config),
    }
    return pd.DataFrame([{**row, "variable_name": name} for name in ("Deaths", "Death rate")])


def test_a_multidim_view_link_opens_that_view():
    """The choices come from the config: this viewId has `__` inside a choice, so it can't be split."""
    choices = {"cause": "maternal__neonatal", "metric": "number"}
    config = {
        "views": [
            {"fullConfigId": "other", "dimensions": {"cause": "all", "metric": "number"}},
            {"fullConfigId": "this", "dimensions": choices},
        ]
    }
    (view,) = aggregate_multidim_views(_rows("cause=maternal__neonatal__metric=number", "this", config)).to_dict(
        "records"
    )

    assert view["variable_name"] == ["Deaths", "Death rate"]
    url = build_explorer_url(view["explorerSlug"], parse_dimensions(view["dimensions"]), "multidim")
    assert url.endswith("/grapher/causes-of-death?cause=maternal__neonatal&metric=number")


def test_a_view_missing_from_the_config_links_to_the_default_view():
    (view,) = aggregate_multidim_views(_rows("metric=number", "gone", {"views": []})).to_dict("records")

    url = build_explorer_url(view["explorerSlug"], parse_dimensions(view["dimensions"]), "multidim")
    assert url.endswith("/grapher/causes-of-death")
