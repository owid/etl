"""Scatter chart of the number of parameters of notable AI models, with its trend lines selected from the data."""

from epoch_trend_lines import create_trend_line_chart

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Color of each trend line, by the year it starts. Only since 2010: before that, no fit is close enough to draw a line.
COLORS = {2010: "#970046"}


def run() -> None:
    create_trend_line_chart(paths, metric="parameters", colors=COLORS)
