"""Scatter chart of the training dataset size of notable AI models, with its trend lines selected from the data."""

from epoch_trend_lines import create_trend_line_chart

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Color of each trend line, by the year it starts. None for now: no fit is close enough to draw a line.
COLORS: dict[int, str] = {}


def run() -> None:
    create_trend_line_chart(paths, metric="training_dataset_size__total", colors=COLORS)
