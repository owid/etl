"""Infant death rates across the first year of life, in the United States.

Two stacked panels on one scale of age in days: the death rate on each day of life, on a logarithmic scale, and the
share of infants who have died by each day.

Replaces `daily-infant-mortality-usa-v5.png`, used on the child mortality topic page and in the article "How does the
risk of death change as we age". Same design, with two corrections to what that chart said:

- It was labeled 2017 to 2020, but its data was for 2020 only (CDC WONDER selects the latest year by default).
- In a single year, WONDER hides the days with fewer than 10 deaths. The old chart left out those 120 days, almost all of
  them in the second half of the year. So its total was too low, and it said that 80% of deaths had happened by the 70th
  day, when the 2020 total puts that two weeks later. Combining six years leaves no day hidden.

The lower rate on day 1 is an artifact of how the source counts age, which the Note explains: see the garden metadata.

Every number in the annotations is computed from the data. Colors, fonts and the logo are applied in Figma.

Layout: the desktop frame is 95px shorter than its template, because the two panels don't need the full height. The mobile
frame has the same panels, with shorter annotations and fewer age ticks, and no Note, because its template has no room for
one.

Figma
-----
File `Charts (2026)`, key `s6Sv60bakebRRW2TxsMQbF`, page `20261215 Infant death rates across the first year of life
(Pablo A)` (`33159:5`). From left to right: the published original, then each frame with this step's render beside it.

| Frame | Node | Template |
|---|---|---|
| `infant-death-rates-first-year` | `33159:616` | `Static Chart Template_Vertical` (`5332:93`), cut from 1095 to 1000px tall |
| `infant-death-rates-first-year-mobile` | `33159:2969` | `Static Chart Template_Mobile (example 2)` (`24590:32`, 540x824) |

https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33159-616
https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33159-2969

The frame names are the durable reference (they name the exported PNGs); node ids go stale.

To rebuild a frame, use `figma_step.py local-svg` from `/owid-staff:create-figma-chart`, one run per frame:

1. In the run's `state.json`, take ` [sketch]` off the page name. In `texts.json`, set `authors` to `["Saloni Dattani",
   "Pablo Arriagada"]` and, on mobile, the title to both of its lines. The texts are this step's own.
2. Pass two color families to `restyle_static_import.js`, each member at weight 0: base `#c44e52` as `Default
   Palette/Coral` (key `e9f3a0fed2eeeae607b6aaf75f79806830fcda78`) for `death-rate`; base `#937860` as `Default
   Palette/Copper` (key `62e7cd3fcbaf2bb3b60879679b4da5bde0b4d251`) for `cumulative-share`, `share-first-day`,
   `share-most` and `share-end`. These are the colors of the original chart.
3. On desktop, cut the frame to 1000px and move its footer up by 95px. Then import the SVG again with `inheritStyles:
   true`, which fits the chart to the shorter frame. Both charts should fit at scale 1, with gaps of 14px.
4. Replace each `annotation__arrow-*` group with a house arrow (`aim_house_arrow.js`), with the same tail, control point
   and tip. Set `parentId` to the frame, because the imported chart is a frame of its own, then move the arrows into
   `chart`.
5. Bind the chart's `#5b5b5b` texts to `Text/Gray 80` (key `5a7394f8beea1df86bd3ad44cd77182c6625f525`).
6. Set the opacity of each dot under `dot__death-rate`, which binding the color drops, to 80%.
7. Give `axes__y-grid-0.001` the stroke and dashes of `axes__y-grid-0.01`: the import takes it for an axis line and makes
   it solid, which looks like zero.

Once the frames have house arrows, later imports need `inheritStyles: false` and the families of step 2, because the
arrows bind the gray of the texts to another style.

Expected result of the checks: on desktop, `verify_page.js` fails only `text-floor` (the template's own 11px footer), and
`diff_against_template.js` reports the frame's height and the footer's position. On mobile, nothing fails, and the
template comparison reports only the bold names in the license. Some arrows share a similar curve, and some run 1 to 5px short of the library's shortest
one, which is accepted.
"""

import logging
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import seaborn as sns
from matplotlib.font_manager import FontProperties, findfont
from matplotlib.patches import FancyArrowPatch
from matplotlib.path import Path as MplPath
from matplotlib.textpath import TextPath
from owid.catalog import Table

from etl.helpers import PathFinder
from etl.viz.static import (
    AXIS_LINE_COLOR,
    AXIS_LINE_PT,
    PIXELS_PER_INCH,
    TEMPLATES,
    TICK_LABEL_COLOR,
    TICK_LENGTH_PT,
    apply_svg_rcparams,
    export_frame,
    source_citation,
)

# Figma-editable text and deterministic ids. Must run before any figure is created.
apply_svg_rcparams()

paths = PathFinder(__file__)

TITLE = "Infant death rates across the first year of life"
SUBTITLE = "National data from the United States between {first_year} and {last_year}."
NOTE = (
    "Note: The first day of life is the first 24 hours after birth. The day after it has a lower rate than the next one "
    "because it covers only about half a day."
)
AUTHORS = "Saloni Dattani and Pablo Arriagada"
TAGLINE = "OurWorldinData.org — Research and data to make progress against the world’s largest problems."
# Without "the authors", which would run into the tagline with two names.
LICENSE = f"Licensed under CC-BY by {AUTHORS}"

# The stack written to the SVG asks Figma for the template's typeface; the other is what this step measures with.
EMITTED_FONT_STACK = ["Lato", "Arial", "Helvetica", "sans-serif"]
MEASURED_FONT_STACK = ["Arial", "Helvetica", "DejaVu Sans", "Liberation Sans", "sans-serif"]
matplotlib.rcParams["font.family"] = "sans-serif"
matplotlib.rcParams["font.sans-serif"] = EMITTED_FONT_STACK

# Silence the warnings about faces listed as alternatives, but not the one about a whole stack failing.
_FACES = {*EMITTED_FONT_STACK, *MEASURED_FONT_STACK}
logging.getLogger("matplotlib.font_manager").addFilter(
    lambda record: (
        "Falling back" in record.getMessage()
        or not any(f"Font family '{face}' not found" in record.getMessage() for face in _FACES)
    )
)
_DRAWN = findfont(FontProperties(family=EMITTED_FONT_STACK))
_MEASURED = findfont(FontProperties(family=MEASURED_FONT_STACK))
assert _DRAWN == _MEASURED, f"Draws {Path(_DRAWN).name}, but measures {Path(_MEASURED).name}."

# End of the age axis: the first birthday, one day after the last day of data.
DAYS_IN_YEAR = 365

# A template pixel in points.
PT = 72 / PIXELS_PER_INCH

GRID_COLOR = "#dddddd"
# Diameter of the dots that the annotations of the second panel point at, in px.
LARGE_DOT = 8
# The dots of the first panel overlap, above all on mobile.
DOT_OPACITY = 0.8
GRID_DASHES = (0, (4, 4))
TITLE_COLOR = "#2d2e2d"
FOOTER_COLOR = "#858585"


# Template geometry, in template pixels from the top edge (TEMPLATES.md in /create-static-viz).
MARGIN = 16
TITLE_Y = 12
TITLE_LINE, SUBTITLE_LINE, NOTE_LINE = 29, 19, 14
TITLE_GAP = 4

# Heights inside each panel: its two-line heading, and the tick labels and axis label under it.
HEADING_HEIGHT = 48
BELOW_PLOT_HEIGHT = 44
PANEL_GAP = 22

# The annotations of each frame: their lines (with the numbers of `chart_facts`), where their first line starts (age in
# days, and the panel's own unit), where the arrow starts relative to that point (px right and up, or "right" for the end
# of the longest line), how much it bends, and how far from its dot it stops
# ("gap", 5px unless set).
# A block with "align": "right" ends at its position instead of starting there.
LAYOUTS = {
    "desktop": {
        "template": "vertical",
        "height": 1000,
        "title": [TITLE],
        "body": 14,
        "line": 17,
        "y_labels": 47,
        # Days between the ticks of the age axis.
        "age_step": 30,
        # Diameter of the daily dots, in px.
        "dot_size": 5,
        "rate_share": 0.58,
        # Space between the header or footer and the chart. The template asks for 14px, but the room reserved for the
        # headings and axis labels is slightly taller than their ink.
        "band_inset": 11,
        "slower_days": (120, 130),
        "highest": {
            "lines": ["The chances of dying are highest", "on the first day of life"],
            "at": (38, 1.75),
            "tail": (-6, 4),
            "bend": -0.25,
        },
        "drop": {
            "lines": ["In the following days and weeks,", "death rates drop sharply"],
            "at": (45, 0.18),
            "tail": (-6, 4),
            "bend": 0.22,
            # Further than the others, because the dots are steep here and the arrow would run into the ones beside it.
            "gap": 7,
        },
        "slower": {
            "lines": [
                "Death rates keep falling, more",
                "slowly, over the rest of the year",
            ],
            "at": (148, 0.055),
            "tail": (-6, 4),
            "bend": 0.25,
        },
        "first_day": {
            "lines": [
                "Just over {first_day_share:.1f}% of infants, or 1 in {first_day_one_in},",
                "died on their first day of life",
            ],
            "at": (44, 0.125),
            "tail": (-6, 4),
            "bend": -0.3,
        },
        "most": {
            "lines": ["80% of infants who died in the", "first year had died by day {day_80}"],
            "at": (112, 0.3),
            "tail": (-6, 4),
            "bend": -0.3,
        },
        "end": {
            "lines": [
                "By the end of the first year,",
                "over {end_share:.1f}% of infants, or",
                "1 in {end_one_in}, had died",
            ],
            "at": (365, 0.36),
            "align": "right",
            "tail": (-34, 17),
            "bend": 0.25,
        },
    },
    "mobile": {
        "template": "mobile",
        "height": TEMPLATES["mobile"].height_px,
        "title": ["Infant death rates across", "the first year of life"],
        "body": 15,
        "line": 18,
        "y_labels": 53,
        # At 30 days, "Birth" and "30" would run into each other.
        "age_step": 60,
        # Smaller than on desktop, because the days are closer together.
        "dot_size": 4,
        "rate_share": 0.53,
        "band_inset": 12.2,
        "slower_days": (120, 130),
        "highest": {
            "lines": [
                "Highest on the",
                "first day of life",
            ],
            "at": (46, 2.2),
            "tail": (-6, 4),
            "bend": -0.2,
        },
        "drop": {
            "lines": [
                "Sharp drop in the",
                "following weeks",
            ],
            "at": (62, 0.25),
            "tail": (-6, 4),
            "bend": 0.22,
            # Further than the others, because the dots are steep here and the arrow would run into the ones beside it.
            "gap": 7,
        },
        "slower": {
            "lines": [
                "Slower decline over",
                "the rest of the year",
            ],
            "at": (152, 0.052),
            "tail": (-6, 4),
            "bend": 0.25,
        },
        "first_day": {
            "lines": [
                "Over {first_day_share:.1f}% (1 in {first_day_one_in})",
                "died on the first day",
            ],
            "at": (54, 0.13),
            "tail": (-6, 4),
            "bend": -0.3,
        },
        "most": {
            "lines": [
                "80% of first-year",
                "deaths happened",
                "by day {day_80}",
            ],
            "at": (118, 0.322),
            "tail": (-6, 4),
            "bend": -0.3,
        },
        "end": {
            "lines": [
                "Over {end_share:.1f}% (1 in {end_one_in})",
                "died in the first year",
            ],
            "at": (365, 0.345),
            "align": "right",
            "tail": (-24, 17),
            "bend": 0.2,
        },
    },
}


def run() -> None:
    """Load data, render and save both frames."""
    tb = paths.load_dataset("infant_deaths_by_day_of_life").read("infant_deaths_by_day_of_life")
    facts = chart_facts(tb)
    paths.log.info(f"Numbers in the annotations: {facts}")
    source = f"{source_citation(tb['death_rate'])}, via CDC WONDER"

    for name, layout in LAYOUTS.items():
        fig = build(tb, layout, facts, source)
        stem = paths.short_name if name == "desktop" else f"{paths.short_name}_{name}"
        export_frame(paths, fig, stem, template=layout["template"], height_px=layout["height"])
        plt.close(fig)


def chart_facts(tb: Table) -> dict:
    """Compute the numbers the chart states, and check the claims it makes in words."""
    share = tb["cumulative_share_of_births"].astype(float).to_numpy()
    rate = tb["death_rate"].astype(float).to_numpy()
    days = tb["days_since_birth"].astype(int).to_numpy()
    first_year, last_year = str(tb["years"].iloc[0]).split("-")

    # "The chances of dying are highest on the first day of life".
    assert days[0] == 0 and rate.argmax() == 0, "The first day of life no longer has the highest death rate."
    # "Death rates drop sharply" in the following weeks, then fall "more slowly" over the rest of the year.
    weekly = [rate[start : start + 7].mean() for start in (1, 24, 354)]
    assert weekly[0] > 4 * weekly[1] > 4 * weekly[2], "Death rates no longer fall throughout the year."
    assert (weekly[0] / weekly[1]) ** (1 / 23) > (weekly[1] / weekly[2]) ** (1 / 330), "The fall no longer slows down."

    # The annotations round the shares down to one decimal and say "over" ("just over" for the first day).
    first_day_share, end_share = (np.floor(value * 10) / 10 for value in (share[0], share[-1]))
    assert 1 < share[0] / first_day_share < 1.1, (
        "The share who died on the first day is no longer just over a round number."
    )
    assert 1 < share[-1] / end_share < 1.15, (
        "The share who died in the first year is no longer close to a round number."
    )

    return {
        "first_year": int(first_year),
        "last_year": int(last_year),
        "first_day_share": first_day_share,
        "first_day_one_in": round(100 / first_day_share),
        "end_share": end_share,
        "end_one_in": round(100 / end_share),
        # First day by which 80% of the deaths in the first year have happened.
        "day_80": int(days[(tb["cumulative_share_of_infant_deaths"].astype(float) >= 80).to_numpy().argmax()]),
    }


def build(tb: Table, layout: dict, facts: dict, source: str) -> plt.Figure:
    """Draw one frame."""
    sns.set_style("ticks")
    sns.set_palette("deep")
    # seaborn replaces the font stack, so set it again.
    matplotlib.rcParams["font.sans-serif"] = EMITTED_FONT_STACK
    palette = sns.color_palette("deep")
    rate_color, share_color = palette[3], palette[5]

    width, height = TEMPLATES[layout["template"]].width_px, layout["height"]
    fig = plt.figure(figsize=(width / PIXELS_PER_INCH, height / PIXELS_PER_INCH))
    # Opaque for the PNG; the SVG is saved transparent.
    fig.patch.set_facecolor("white")

    # Draw the header and the footer, and get the band left for the chart.
    band_top = draw_header(fig, layout, SUBTITLE.format(**facts))
    band_bottom = draw_footer(fig, layout, source)

    # Split the band between the two panels.
    top = band_top + layout["band_inset"]
    plots_height = band_bottom - layout["band_inset"] - top - PANEL_GAP - 2 * (HEADING_HEIGHT + BELOW_PLOT_HEIGHT)
    rate_height = plots_height * layout["rate_share"]
    ax_rate = add_panel(
        fig,
        layout,
        top=top,
        plot_height=rate_height,
        heading=("Death rate per day", "Deaths per 1,000 live births, on a logarithmic scale"),
        name="rate",
    )
    ax_share = add_panel(
        fig,
        layout,
        top=top + HEADING_HEIGHT + rate_height + BELOW_PLOT_HEIGHT + PANEL_GAP,
        plot_height=plots_height - rate_height,
        heading=("Cumulative share of infants who have died", "Share of all live births"),
        name="share",
    )

    # Draw the death rate on each day.
    days = tb["days_since_birth"].astype(int).to_numpy()
    rate = tb["death_rate"].astype(float).to_numpy()
    ax_rate.set_yscale("log")
    # Label the powers of 10, as Grapher would over a range this wide. Grapher would start the axis at the lowest rate (just
    # above 0.001) and leave out that label. Do the same, but close the panel with a dashed line at 0.001. A solid line
    # would look like zero.
    ax_rate.set_ylim(0.001, 3)
    ax_rate.set_yticks([0.001, 0.01, 0.1, 1], ["", "0.01", "0.1", "1"])
    ax_rate.minorticks_off()
    ax_rate.spines["bottom"].set_visible(False)
    assert 0.001 <= rate.min() and rate.max() < 3, "Some death rates fall outside the axis."
    ax_rate.plot(
        days,
        rate,
        linestyle="none",
        marker="o",
        markersize=layout["dot_size"] * PT,
        markeredgewidth=0,
        color=rate_color,
        alpha=DOT_OPACITY,
        gid="dot__death-rate",
    )

    # Draw the cumulative share of infants who have died, with a dot on each point the annotations name.
    share = tb["cumulative_share_of_births"].astype(float).to_numpy()
    ax_share.set_ylim(0, 0.6)
    ax_share.set_yticks([0, 0.2, 0.4, 0.6], ["0%", "0.2%", "0.4%", "0.6%"])
    # The baseline already draws the line at zero.
    ax_share.yaxis.get_gridlines()[0].set_visible(False)
    assert share.max() < 0.6, "The cumulative share goes over the axis."
    ax_share.plot(
        days, share, color=share_color, linewidth=3 * PT, solid_capstyle="round", gid="line__cumulative-share"
    )
    for name, day in [("first-day", 0), ("most", facts["day_80"]), ("end", days[-1])]:
        ax_share.plot(
            [day],
            [share[day]],
            marker="o",
            markersize=LARGE_DOT * PT,
            markeredgewidth=0,
            color=share_color,
            gid=f"dot__share-{name}",
        )

    # Annotate both panels.
    # The arrow about the rest of the year points at the highest dot of a few days, so it doesn't run into the others.
    first, last = layout["slower_days"]
    slower_day = first + int(rate[first : last + 1].argmax())
    for name, day in {"highest": 0, "drop": 15, "slower": slower_day}.items():
        annotate(ax_rate, layout, name, facts, day, days, rate, mark_radius=layout["dot_size"] / 2)
    for name, day in {"first_day": 0, "most": facts["day_80"], "end": days[-1]}.items():
        annotate(ax_share, layout, name, facts, day, days, share, mark_radius=LARGE_DOT / 2)
    return fig


def draw_text(fig, x: float, y: float, text: str, size: float, gid: str, **kwargs) -> None:
    """Draw one line of text whose line box starts at `y`, in template pixels from the top-left corner."""
    width, height = fig.get_size_inches() * PIXELS_PER_INCH
    kwargs = {"color": TICK_LABEL_COLOR, "ha": "left", "va": "top", **kwargs}
    fig.text(x / width, 1 - y / height, text, fontsize=size * PT, gid=gid, **kwargs)


def text_width(text: str, size: float, weight: str = "normal") -> float:
    """Width of a line of text, in template pixels."""
    prop = FontProperties(family=MEASURED_FONT_STACK, size=size * PT, weight=weight)
    return TextPath((0, 0), text, prop=prop).get_extents().width / PT


def draw_header(fig, layout: dict, subtitle: str) -> float:
    """Draw the title and the subtitle in the template's slots, and return where the header ends."""
    width = TEMPLATES[layout["template"]].width_px
    for i, line in enumerate(layout["title"]):
        gid = "title" if i == 0 else f"title-line{i}"
        draw_text(fig, MARGIN, TITLE_Y + i * TITLE_LINE, line, 25, gid, color=TITLE_COLOR)
    subtitle_y = TITLE_Y + len(layout["title"]) * TITLE_LINE + TITLE_GAP
    # Under a one-line title, the template crops the subtitle to clear the logo, which starts 79px from the right edge.
    slot = width - 79 - 24 - MARGIN if len(layout["title"]) == 1 else width - 2 * MARGIN
    assert text_width(subtitle, 16) < slot, "The subtitle no longer fits on one line."
    draw_text(fig, MARGIN, subtitle_y, subtitle, 16, "subtitle")
    return subtitle_y + SUBTITLE_LINE


def draw_footer(fig, layout: dict, source: str) -> float:
    """Draw the footer in the template's slots, and return where it starts."""
    width, height = TEMPLATES[layout["template"]].width_px, layout["height"]
    source = f"Data source: {source}"
    if layout["template"] == "mobile":
        source_y = height - 54
        draw_text(fig, MARGIN, source_y, source, 14, "data-source", color=FOOTER_COLOR)
        draw_text(fig, MARGIN, height - 33, LICENSE, 14, "license", color=FOOTER_COLOR)
        assert text_width(source, 14) < width - 2 * MARGIN, "The data source no longer fits on one line."
        return source_y

    license_width = text_width(LICENSE, 11)
    assert text_width(TAGLINE, 11) + license_width + 10 < width - 2 * MARGIN, "The license runs into the tagline."
    footer_y = height - 29.2
    source_y = footer_y - 18
    note_y = source_y - 4 - NOTE_LINE
    draw_text(fig, MARGIN, note_y, NOTE, 12, "note", color=FOOTER_COLOR)
    draw_text(fig, MARGIN, source_y, source, 12, "data-source", color=FOOTER_COLOR)
    draw_text(fig, MARGIN, footer_y, TAGLINE, 11, "tagline", color=FOOTER_COLOR)
    draw_text(fig, width - MARGIN, footer_y, LICENSE, 11, "license", color=FOOTER_COLOR, ha="right")
    return note_y


def add_panel(fig, layout: dict, top: float, plot_height: float, heading: tuple[str, str], name: str):
    """Add a panel with its heading and its age axis, and return its axes."""
    width, height = TEMPLATES[layout["template"]].width_px, layout["height"]
    body = layout["body"]
    # The heading's first line is bold and one size up, and the second says what is measured.
    draw_text(fig, MARGIN, top, heading[0], body + 1, f"heading__{name}", fontweight="bold")
    draw_text(fig, MARGIN, top + layout["line"] + 2, heading[1], body, f"heading__{name}-unit")

    left = MARGIN + layout["y_labels"]
    bottom = top + HEADING_HEIGHT + plot_height
    # End the plot where the dot on the last day reaches the margin.
    plot_width = (width - MARGIN - left - LARGE_DOT / 2) / (1 - 1 / DAYS_IN_YEAR)
    ax = fig.add_axes((left / width, 1 - bottom / height, plot_width / width, plot_height / height))
    ax.patch.set_visible(False)
    for side, spine in ax.spines.items():
        spine.set_visible(side == "bottom")
    ax.spines["bottom"].set(color=AXIS_LINE_COLOR, linewidth=AXIS_LINE_PT, capstyle="butt")
    ax.set_axisbelow(True)
    ax.yaxis.grid(True, color=GRID_COLOR, linewidth=PT, linestyle=GRID_DASHES)
    ax.tick_params(axis="y", length=0, pad=9 * PT, labelsize=body * PT, labelcolor=TICK_LABEL_COLOR)

    # Close the axis at birth and at the end of the first year, which takes the place of the round tick before it (360).
    ax.set_xlim(0, DAYS_IN_YEAR)
    ticks = [*range(0, 360, layout["age_step"]), DAYS_IN_YEAR]
    ax.set_xticks(ticks, ["Birth", *(str(tick) for tick in ticks[1:])])
    ax.tick_params(
        axis="x",
        length=TICK_LENGTH_PT,
        width=AXIS_LINE_PT,
        color=AXIS_LINE_COLOR,
        labelsize=body * PT,
        labelcolor=TICK_LABEL_COLOR,
    )
    # Set the labels at both ends inside the axis.
    ax.xaxis.get_major_ticks()[0].label1.set_horizontalalignment("left")
    ax.xaxis.get_major_ticks()[-1].label1.set_horizontalalignment("right")
    ax.set_xlabel("Age in days", fontsize=body * PT, color=TICK_LABEL_COLOR, fontweight="bold", labelpad=3 * PT)
    return ax


def annotate(ax, layout: dict, name: str, facts: dict, day: int, days, values, mark_radius: float) -> None:
    """Write an annotation and draw an arrow from it to the data on `day`.

    Positions come from the layout. The text must not cover any data, which is checked here.
    """
    fig = ax.figure
    spec, body, pitch = layout[name], layout["body"], layout["line"]
    align = spec.get("align", "left")
    width, height = fig.get_size_inches() * PIXELS_PER_INCH
    px_per_unit = PIXELS_PER_INCH / fig.dpi

    def to_px(x: float, y: float) -> np.ndarray:
        """Data coordinates as template pixels from the bottom-left corner."""
        return ax.transData.transform((x, y)) * px_per_unit

    x, y = to_px(*spec["at"])
    gid = f"annotation__{name.replace('_', '-')}"
    marks = np.array([to_px(d, v) for d, v in zip(days, values)])
    for i, line in enumerate(line.format(**facts) for line in spec["lines"]):
        baseline = y - i * pitch
        # One call per line: matplotlib gives a multi-line text no anchor, so it would not survive the font change.
        fig.text(
            x / width,
            baseline / height,
            line,
            ha=align,
            va="baseline",
            fontsize=body * PT,
            color=TICK_LABEL_COLOR,
            gid=gid if i == 0 else f"{gid}-line{i}",
        )
        left = x if align == "left" else x - text_width(line, body)
        right = left + text_width(line, body)
        assert right < width - MARGIN + 1, f"The annotation {name!r} runs past the right margin."
        inside = (
            (marks[:, 0] > left - 5)
            & (marks[:, 0] < right + 5)
            & (marks[:, 1] > baseline - 8)
            & (marks[:, 1] < baseline + body + 4)
        )
        assert not inside.any(), f"The annotation {name!r} covers the data on days {days[inside]}."

    # Draw the arrow as a curve that aims at the center of its mark and stops a few px short of it.
    tail_x, tail_y = spec["tail"]
    if tail_x == "right":
        tail_x = max(text_width(line.format(**facts), body) for line in spec["lines"]) + 3
    tail = np.array([x + tail_x, y + tail_y])
    target = to_px(day, values[list(days).index(day)])
    across = target - tail
    control = (tail + target) / 2 + spec["bend"] * np.array([across[1], -across[0]])
    # The curve ends in the direction of its control point, so put the tip on the line from there to the mark.
    tip = target + (control - target) / np.linalg.norm(control - target) * (mark_radius + spec.get("gap", 5))
    fig.add_artist(
        FancyArrowPatch(
            path=MplPath(
                [tail / [width, height], control / [width, height], tip / [width, height]],
                [MplPath.MOVETO, MplPath.CURVE3, MplPath.CURVE3],
            ),
            transform=fig.transFigure,
            arrowstyle="-|>,head_length=3.5,head_width=1.8",
            linewidth=PT,
            color=TICK_LABEL_COLOR,
            mutation_scale=1.4,
            gid=f"annotation__arrow-{name.replace('_', '-')}",
        )
    )
