"""Shared logic for the three scatter charts of notable AI models with their trend lines.

The garden step epoch_regressions adds each trend line to the data as two made-up "models" (its two ends), named after
the line's growth rate and period, e.g. "1.5x/year between 1950–2010" or "4.3x/year since 2010". The name changes
whenever the rate does, so each chart selects its lines here, from the data, instead of listing them in its config. It
selects only the lines, no models, and tells their periods apart by the date of their first end.
"""

import pandas as pd

from etl.helpers import PathFinder

# Same pattern as the names built in garden/artificial_intelligence/2025-03-12/epoch_regressions.py.
TREND_LINE_NAME = r"^\d+\.\d+x/year (between \d{4}–\d{4}|since \d{4})$"
# Dates are stored as days since this date (the "year" column of the grapher dataset).
ZERO_DAY = pd.Timestamp("1949-01-01")


def create_trend_line_chart(paths: PathFinder, metric: str, colors: dict[int, str]) -> None:
    """Create a chart that selects the trend lines of `metric`, colored by the start year of each line.

    `colors` maps the start year of each line the chart expects to its color. The chart's note describes those
    lines, so the step fails when the data has a different set, and the note has to be checked.
    """
    # Load configuration from adjacent yaml file.
    config = paths.load_config()

    # Load the grapher dataset with the models and their trend lines.
    ds = paths.load_dataset("epoch_regressions")
    tb = ds.read("epoch_regressions")

    # Find the trend lines of all metrics, and those of this one.
    names = tb["country"].astype(str)
    is_trend_line = names.str.match(TREND_LINE_NAME)
    assert is_trend_line.any(), "No trend lines found: has their name pattern changed in the garden step?"
    tb_lines = tb[is_trend_line & tb[metric].notna()].assign(country=lambda df: df["country"].astype(str))

    # Select only those lines, and color them by the period they cover, i.e. the year of their first end.
    first_days = tb_lines.groupby("country")["year"].min()
    start_years = {line: (ZERO_DAY + pd.Timedelta(days=int(day))).year for line, day in first_days.items()}
    lines = sorted(start_years)
    error = (
        f"Trend lines of {metric} start in {sorted(start_years.values())}, but the chart expects {sorted(colors)}. "
        "Update the colors in the step, and the chart's note, which describes its lines."
    )
    assert sorted(start_years.values()) == sorted(colors), error
    view_config = config["views"][0]["config"]
    view_config["selectedEntityNames"] = lines
    view_config["selectedEntityColors"] = {line: colors[year] for line, year in start_years.items()}
    paths.log.info(f"Trend lines selected for {metric}: {lines}")

    # Create and save the chart.
    chart = paths.create_chart(config=config)
    chart.save()
