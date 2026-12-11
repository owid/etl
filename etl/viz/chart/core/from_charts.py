"""Build the views of a multidim from single charts authored in ETL.

A single chart (`dimensions: []`, one view) is a `viz://chart` step of its own. A multidim that shows
the same chart as one of its views takes that view from the chart step, so the chart's config is written
once and an edit to it reaches both.
"""

from copy import deepcopy

from etl.viz.chart.model.core import Chart
from etl.viz.chart.model.view import View

# Fields of a single chart's config that don't belong on a multidim view:
# - `selectedEntityNames`: the multidim keeps one selection across its views (`default_selection`).
# - `variantName`: an admin-only label that tells apart charts sharing a title.
DROP_CONFIG_FIELDS = ("selectedEntityNames", "variantName")


def view_from_chart(
    chart: Chart, dimensions: dict[str, str], drop_config_fields: tuple[str, ...] = DROP_CONFIG_FIELDS
) -> View:
    """Return the only view of a single chart, placed at `dimensions` of a multidim.

    Args:
        chart: A single chart, as read from its step with `paths.load_chartset(...).read(...)`.
        dimensions: Choice of each dimension of the multidim that this view answers to.
        drop_config_fields: Top-level config fields to leave behind.
    """
    if chart.dimensions or len(chart.views) != 1:
        raise ValueError(
            f"{chart.catalog_path} is not a single chart: it has {len(chart.dimensions)} dimension(s) and "
            f"{len(chart.views)} view(s)."
        )
    source = chart.views[0]
    config = {k: v for k, v in deepcopy(source.config or {}).items() if k not in drop_config_fields}
    return View(
        dimensions=dict(dimensions),
        indicators=deepcopy(source.indicators),
        config=config or None,
        metadata=deepcopy(source.metadata),
    )
