"""Scatter chart of the training computation of notable AI models, with its trend lines selected from the data."""

from epoch_trend_lines import create_trend_line_chart

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Color of each trend line, by the year it starts.
COLORS = {1950: "#e56e5a", 2010: "#38aaba"}


def run() -> None:
    create_trend_line_chart(paths, metric="training_computation_petaflop", colors=COLORS)
