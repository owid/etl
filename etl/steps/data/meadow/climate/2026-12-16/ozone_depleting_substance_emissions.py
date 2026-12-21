"""Load a snapshot and create a meadow dataset.

The producer publishes no data file for Figure Q0-1, only the figure itself. The PDF stores each point of its graph as a
drawn shape with exact coordinates, so we read the values from those coordinates.

"""

import pdfplumber

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Page of the snapshot PDF that holds Figure Q0-1.
FIGURE_PAGE = 3

# Position (in points from the left of the page) of the x-axis ticks for 1960 and 2020.
X_1960 = 102.501
X_2020 = 512.327
# Position (in points from the top of the page) of the lowest and highest y-axis ticks, for 0.1 and 1.7 megatonnes.
Y_01 = 668.295
Y_17 = 514.952

# Colors (in CMYK) of the points of the graph and of the line of natural emissions.
POINT_COLOR = (0.68, 0.641, 0.02, 0.0)
NATURAL_LINE_COLOR = (0.435, 0.339, 0.328, 0.007)
# The graph draws projections as points filled in white.
WHITE = (0.0, 0.0, 0.0, 0.0)

# Area of the legend (left, top, right, bottom), whose sample points are not data.
LEGEND_AREA = (343, 565, 349, 582)


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot.
    snap = paths.load_snapshot("ozone_depleting_substance_emissions.pdf")

    # Read the shapes and words drawn on the page of the figure.
    with pdfplumber.open(snap.path) as pdf:
        page = pdf.pages[FIGURE_PAGE - 1]
        curves = page.curves
        lines = page.lines
        words = page.extract_words()

    #
    # Process data.
    #
    sanity_check_inputs(lines=lines, words=words)

    # Read the value of natural emissions from the height of their line, which is drawn in two segments.
    natural_lines = [c for c in curves if c["stroking_color"] == NATURAL_LINE_COLOR and c["top"] == c["bottom"]]
    assert len(natural_lines) == 2, "Expected the line of natural emissions to be drawn in two segments."
    assert natural_lines[0]["top"] == natural_lines[1]["top"], (
        "Segments of the natural emissions line differ in height."
    )
    natural_emissions = y_to_megatonnes(natural_lines[0]["top"])

    # Find the points of the graph, which are small circles, leaving out the samples in the legend.
    points = [
        c
        for c in curves
        if 3 < c["x1"] - c["x0"] < 4
        and 3 < c["bottom"] - c["top"] < 4
        and POINT_COLOR in (c["stroking_color"], c["non_stroking_color"])
        and not (
            LEGEND_AREA[0] < c["x0"]
            and c["x1"] < LEGEND_AREA[2]
            and LEGEND_AREA[1] < c["top"]
            and c["bottom"] < LEGEND_AREA[3]
        )
    ]

    rows = []
    for point in points:
        position = x_to_year((point["x0"] + point["x1"]) / 2)
        # The graph draws each year's point at the middle of that year (for example, the point for 1960 is at 1960.5).
        assert 0.45 < position % 1 < 0.55, f"A point is at {position:.2f}, not at the middle of a year."
        assert point["non_stroking_color"] in (POINT_COLOR, WHITE), "A point is neither filled nor open."
        rows.append(
            {
                "year": int(position),
                "total_emissions": y_to_megatonnes((point["top"] + point["bottom"]) / 2),
                "natural_emissions": natural_emissions,
                "is_projection": point["non_stroking_color"] == WHITE,
            }
        )
    tb = snap.read_from_records(rows)

    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["year"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=[tb], default_metadata=snap.metadata)

    # Save meadow dataset.
    ds_meadow.save()


def x_to_year(x: float) -> float:
    return 1960 + (x - X_1960) * (2020 - 1960) / (X_2020 - X_1960)


def y_to_megatonnes(y: float) -> float:
    return 0.1 + (Y_01 - y) * (1.7 - 0.1) / (Y_01 - Y_17)


def sanity_check_inputs(lines, words) -> None:
    # Check that the ticks used to convert positions into values exist, and that the labeled ticks match their labels.
    x_ticks = [line["x0"] for line in lines if line["x0"] == line["x1"] and line["top"] > Y_01]
    y_ticks = [line["top"] for line in lines if line["top"] == line["bottom"] and line["x1"] < X_1960 + 1]
    for x in [X_1960, X_2020]:
        assert any(abs(tick - x) < 0.001 for tick in x_ticks), f"No x-axis tick at {x}."
    for y in [Y_01, Y_17]:
        assert any(abs(tick - y) < 0.001 for tick in y_ticks), f"No y-axis tick at {y}."
    for year in [1960, 1970, 1980, 1990, 2000, 2010, 2020]:
        labels = [w for w in words if w["text"] == str(year) and w["top"] > Y_01]
        assert len(labels) == 1, f"Expected one x-axis label for {year}."
        label_center = (labels[0]["x0"] + labels[0]["x1"]) / 2
        # The tick closest to the label must be at the label's year.
        tick = min(x_ticks, key=lambda x: abs(x - label_center))
        assert abs(x_to_year(tick) - year) < 0.01, f"The tick under the label {year} is at {x_to_year(tick):.3f}."
    for value in ["0.5", "1.0", "1.5"]:
        labels = [w for w in words if w["text"] == value and w["x1"] < X_1960]
        assert len(labels) == 1, f"Expected one y-axis label for {value}."
        label_center = (labels[0]["top"] + labels[0]["bottom"]) / 2
        tick = min(y_ticks, key=lambda y: abs(y - label_center))
        assert abs(y_to_megatonnes(tick) - float(value)) < 0.001, f"The tick next to the label {value} is at {tick}."


def sanity_check_outputs(tb) -> None:
    years = sorted(tb["year"])
    assert years == list(range(1960, years[-1] + 1)), "Expected one point per year, from 1960 onward, with no gaps."
    first_projection = tb[tb["is_projection"]]["year"].min()
    assert (tb[tb["year"] >= first_projection]["is_projection"]).all(), "Observed values appear after projections."
    assert (tb["total_emissions"] > tb["natural_emissions"]).all(), "Total emissions are not above natural emissions."
    assert tb["total_emissions"].max() < 1.7, "Total emissions above the top of the y-axis (1.7 megatonnes)."
    # The report states that total emissions peaked in 1987; a different peak year would mean the years are shifted.
    observed = tb[~tb["is_projection"]]
    assert observed.loc[observed["total_emissions"].idxmax(), "year"] == 1987, "Total emissions do not peak in 1987."
