"""Global Health multidim, shown as a data explorer. It replaced the global-health explorer, which was built in the admin.

Every view is an existing chart. Those charts are authored in ETL as single-chart steps, and this step
takes its views from them, so a chart and its view here share one config.
"""

from etl.helpers import PathFinder
from etl.viz.chart import view_from_chart
from etl.viz.chart.explorer_text import add_explorer_text

paths = PathFinder(__file__)


def run() -> None:
    # Create the multidim from its config: page settings and dropdowns, no views yet.
    config = paths.load_config()
    chart_views = config.pop("chart_views")
    c = paths.create_chart(config=config)

    # Take each view from the single chart built upstream.
    for entry in chart_views:
        chart = paths.load_chartset(entry["chart"]).read(entry["chart"])
        view = view_from_chart(chart, entry["dimensions"])
        # Settings of this view that differ from the chart's: what the explorer overrode, and defaults that a
        # view (unlike the chart) would otherwise take from its indicator.
        if entry.get("config"):
            view.config = {**(view.config or {}), **entry["config"]}
        c.views.append(view)
        # The views read the charts' datasets, which this step doesn't list itself.
        c.dependencies |= chart.dependencies

    # The explorer shows a text on its data sources below the chart: add it to every view's key points
    # (global_health.explorer.md), until grapher can show multidim-level text.
    add_explorer_text(c, paths)

    # Keep every dropdown, also one left with a single choice, so the layout stays as in the explorer it replaced.
    c.save(prune_dimensions=False)
