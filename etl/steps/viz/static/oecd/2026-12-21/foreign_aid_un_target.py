"""Foreign aid would almost double if governments met the UN's target of giving 0.7% of their GNI to aid.

Static chart (filename `foreign-aid-governments-un-target.png`) comparing, in one year, the foreign aid given by
governments, plus the additional aid they would give if every DAC member country below the UN's target of 0.7% of
gross national income (GNI) reached it, with the aid given by private philanthropic donors. Two bars on a shared
baseline: the governments bar stacks the aid given (solid) and the additional aid (hatched), the private-donors bar is
on its own.

A data update of the published 540 x 540 frame (white background, "CC BY", no author line). The design is
unchanged, so this step reproduces that frame: its slot positions, type sizes and colors are measured off the
published PNG (exported at 3x, so its pixel positions are divided by 3). Positions below are in frame px, y measured
from the top.

Data: table `official_development_assistance` of `garden/oecd/2026-12-18/official_development_assistance`, year YEAR,
in constant 2024 US$ (adjusted for inflation):
- Aid given by governments: net official development assistance (`i_oda_net_disbursements`) of "DAC countries" plus
  "Non-DAC countries" (donor-level rows, with no `donor` or `sector`), as in `foreign_aid_governments_vs_private_donors`.
- Additional aid: for each DAC member country (DAC_MEMBERS) whose ODA was below 0.7% of GNI, the OECD's official
  estimate of ODA as a share of GNI (`oda_official_estimate_share_gni`) is measured on ODA grant equivalents
  (`oda_grant_equivalents`) since 2018, so GNI = grant equivalents / share, and the additional aid is 0.7% of that GNI
  minus the grant equivalents. Countries at or above the target add nothing. The note has no room to say that this
  part is on grant equivalents, while the base is net ODA; the two differ by about 1% for DAC countries in 2023.
- Private donors: aid received by "All recipients" from donor "Private donors" (`oda_recipient`, from DAC2A).
Each label is rounded from its unrounded value, so the total's label need not equal the sum of the parts' labels.
YEAR is pinned to 2023, the year the published chart and the text around it describe; the expected values asserted
below are 2023's.

Layout rules, all derived from the data:
- Both bars stand on the baseline at BASELINE_Y; the governments bar's total (aid given plus additional aid) always
  reaches BARS_TOP, which sets the scale, and every segment uses the same scale.
- The total's label is centered above the governments bar, and each segment's label sits INSIDE_BELOW px (baseline)
  below the segment's top; the private-donors label sits VALUE_ABOVE px above its bar.
- The bold side labels are centered vertically on their segments, left-aligned at the margin; the bars (and the
  baseline) move right if the widest side label would come closer than SIDE_GAP to them.
- The title's "almost double" is asserted against the data (total over aid given between 1.7 and 2).

Departures from the published frame, on purpose: the Note's first line says "means philanthropic foundations that
report to the OECD" (the published "refers to philanthropic foundations that submit figures to the OECD" does not fit
its row in the frame's Lato), the Note takes a third row, with the year, the price base and what GNI stands for, the
baseline and category labels sit 3 px higher to make room for it, the value labels are 16 px (a rung of the
annotation ladder; the published 17 px is not), and the content keeps the 16 px margin (the published
Note and source started at 13 px).

This step's PNG is a preview in Arial, which sets wider than the frame's Lato (TEMPLATES.md). The fit checks use
Arial's widths, so whatever fits in the preview fits in the frame too.

Figma handoff
-------------
- File: Charts (2026), key s6Sv60bakebRRW2TxsMQbF
- Page:
  20261221 Foreign aid would almost double if governments met the UN’s target of giving 0.7% of their GNI to aid (Pablo A)
- Frame: foreign-aid-governments-un-target -> 33352:133, cloned from DI_Template 6799:1859, 540 x 540;
  the name is the exported PNG's filename
- Deep link: https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33352-133

Import: `/owid-staff:create-figma-chart`'s local-SVG route in build mode (`figma_step.py local-svg ... --mode build`;
after any change to this step, render it, then `figma_step.py reimport --frame <frame> --svg <this SVG>` and the gate).
The import drops this SVG's own copies of the template slots (gids `title`, `subtitle`, `note`, `data-source`,
`license`) and writes the same words into the DI template's slots: the title in "Instagram/Title" (Playfair Display
SemiBold 25/29), the Note and "Data source" rows in "Instagram/Source" (Lato 14), with a Note row added above the source
row and CC BY on the source row. The chart is restyled into Lato and fitted to the band the texts leave, edge to edge
across the content width. Left of the frame on the page: the published 2025 image ("original published image —
foreign-aid-governments-un-target.png (2025)"), then this step's PNG ("<frame> — step render (reference)").

Color styles: bars, hatching and the red labels "Default Palette/Maroon"; gray value labels "Data Insights/Annotations";
the side and category labels (#555555) and the white label on the bar are unbound. Set by hand after each import, since
the restyle drops italics: "double" in the title in Playfair Display SemiBold Italic, and "if" in the side label in Lato
Bold Italic, with one word space on each side.
"""

import logging
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
from matplotlib.collections import LineCollection
from matplotlib.font_manager import FontProperties, findfont
from matplotlib.lines import Line2D
from matplotlib.patches import Rectangle
from matplotlib.textpath import TextPath
from owid.catalog import Table

from etl.helpers import PathFinder
from etl.viz.static import apply_svg_rcparams, export_frame, source_citation

paths = PathFinder(__file__)
apply_svg_rcparams()

# Fonts: emit Lato (what the frame uses) and measure/draw with what is installed. See
# `.claude/skills/create-static-viz/reference/WRITING-THE-STEP.md`.
EMITTED_FONT_STACK = ["Lato", "Arial", "Helvetica", "Liberation Sans", "sans-serif"]
MEASURED_FONT_STACK = ["Arial", "Helvetica", "Liberation Sans", "DejaVu Sans", "sans-serif"]
matplotlib.rcParams["font.family"] = "sans-serif"
matplotlib.rcParams["font.sans-serif"] = EMITTED_FONT_STACK
_OPTIONAL_FACES = tuple({*EMITTED_FONT_STACK, *MEASURED_FONT_STACK})
logging.getLogger("matplotlib.font_manager").addFilter(
    lambda record: (
        "Falling back" in record.getMessage()
        or not any(f"Font family '{face}' not found" in record.getMessage() for face in _OPTIONAL_FACES)
    )
)
_DRAWN_FACE = findfont(FontProperties(family=EMITTED_FONT_STACK))
_MEASURED_FACE = findfont(FontProperties(family=MEASURED_FONT_STACK))
assert _DRAWN_FACE == _MEASURED_FACE, f"draws {Path(_DRAWN_FACE).name}, measures {Path(_MEASURED_FACE).name}"

YEAR = 2023
COLUMN_GOVERNMENTS = "i_oda_net_disbursements"
COLUMN_SHARE_GNI = "oda_official_estimate_share_gni"
COLUMN_GRANT_EQUIVALENTS = "oda_grant_equivalents"
COLUMN_PRIVATE = "oda_recipient"
GOVERNMENT_GROUPS = ["DAC countries", "Non-DAC countries"]
PRIVATE_DONORS, ALL_RECIPIENTS = "Private donors", "All recipients"
# The UN's target for ODA, in % of GNI.
UN_TARGET = 0.7
# The member countries of the OECD's Development Assistance Committee (DAC), the ones the UN target is applied to.
# NOTE: At every update, check the list against the OECD's (https://www.oecd.org/en/about/committees/dac.html).
DAC_MEMBERS = [
    "Australia",
    "Austria",
    "Belgium",
    "Canada",
    "Czechia",
    "Denmark",
    "Estonia",
    "Finland",
    "France",
    "Germany",
    "Greece",
    "Hungary",
    "Iceland",
    "Ireland",
    "Italy",
    "Japan",
    "South Korea",
    "Lithuania",
    "Luxembourg",
    "Netherlands",
    "New Zealand",
    "Norway",
    "Poland",
    "Portugal",
    "Slovakia",
    "Slovenia",
    "Spain",
    "Sweden",
    "Switzerland",
    "United Kingdom",
    "United States",
]
# The title says "almost double": the total over the aid given must fall in this range.
ALMOST_DOUBLE = (1.7, 2.0)
# Expected values in YEAR, in US$ billions, and the countries already at the target. A data revision fails here, so
# the chart's numbers are checked by a person before they change.
EXPECTED_GOVERNMENTS, EXPECTED_ADDITIONAL, EXPECTED_PRIVATE = 249.82, 209.5, 12.83
EXPECTED_AT_TARGET = {"Denmark", "Germany", "Luxembourg", "Norway", "Sweden"}

# Frame.
FRAME_W, FRAME_H = 540, 540
MARGIN = 16
PT_PER_PX = 0.72
CONTENT_W = FRAME_W - 2 * MARGIN
LICENSE_GAP = 8  # smallest gap between the source and the license on their shared row

# Header: title (three lines, no subtitle).
TITLE_BASELINES, TITLE_SIZE = [35, 64, 93], 25
# The title slot's width beside the logo (TEMPLATES.md), and Playfair Display SemiBold's width over Arial Regular's.
TITLE_SLOT_W, PLAYFAIR_WIDTH_RATIO = 428, 1.032

# Bars, on a shared baseline, as in the published frame (before any shift to clear the side labels), with the
# baseline and the category labels 3 px higher, to clear the Note's third row.
BARS = {"governments": (151, 277), "private-donors": (310, 437)}  # x from, x to
BARS_TOP, BASELINE_Y = 157, 399
BASELINE_X0, BASELINE_X1 = 109, 477
VALUE_SIZE, VALUE_ABOVE, INSIDE_BELOW = 16, 9, 25  # 16 px, a rung of the annotation ladder (the published 17 is not)
# Hatching of the additional aid: diagonal stripes, HATCH_PERIOD px apart along the x axis.
HATCH_PERIOD, HATCH_WIDTH, HATCH_ALPHA = 6, 1, 0.45
# Side labels, bold, left of the governments bar.
SIDE_SIZE, SIDE_LINE_PX, SIDE_GAP = 16, 18, 10
# Category labels below the baseline, two lines each.
CATEGORY_BASELINES, CATEGORY_SIZE = [422, 440], 16

# Footer: the Note's rows above the source row, which carries the license on its right.
SOURCE_TOP, FOOTER_LINE_PX, FOOTER_ROW_GAP, FOOTER_SIZE = 508, 16, 4, 14

# Colors, measured off the published frame.
TITLE_COLOR = "#2d2e2d"
TEXT_COLOR = "#5b5b5b"
LABEL_COLOR = "#555555"
GOVERNMENTS_COLOR = "#883039"
AXIS_COLOR = "#999999"
FOOTER_COLOR = "#858585"

# Texts: runs of (text, bold, italic).
TITLE_LINES = [
    [("Foreign aid would almost ", False, False), ("double ", False, True), ("if", False, False)],
    [("governments met the UN’s target", False, False)],
    [(f"of giving {UN_TARGET}% of their GNI to aid", False, False)],
]
SIDE_LABELS = {
    "additional": [
        [("Additional aid", True, False)],
        [("given ", True, False), ("if ", True, True), ("countries", True, False)],
        [("met the UN’s", True, False)],
        [(f"{UN_TARGET}% target", True, False)],
    ],
    "given": [[("Foreign aid", True, False)], [("given", True, False)]],
}
CATEGORY_LINES = {
    "governments": ["Foreign aid from", "governments"],
    "private-donors": ["Foreign aid from", "private donors"],
}
# The price base of the US$ values, as the indicators' unit gives it.
PRICE_BASE = "constant 2024 US$"
# The Note's lines, broken by hand at the clause boundary. The first follows the bold "Note: ".
NOTE_LINES = [
    "“Private donors” means philanthropic foundations that report to the OECD;",
    "it doesn’t include many individual charity donations, or private investment.",
    "Data for {year}, expressed in {price_base}. GNI is gross national income.",
]
LICENSE = "CC BY"


def run() -> None:
    #
    # Load inputs.
    #
    ds = paths.load_dataset("official_development_assistance")
    tb = ds.read("official_development_assistance")

    #
    # Process data.
    #
    tb = tb[tb["year"] == YEAR]
    values = {"governments": governments_aid(tb), "private-donors": private_aid(tb)}
    values["additional"], at_target = additional_aid(tb)
    values["total"] = values["governments"] + values["additional"]
    sanity_check_outputs(values, at_target)
    source = source_citation(
        tb[COLUMN_GOVERNMENTS], tb[COLUMN_SHARE_GNI], tb[COLUMN_GRANT_EQUIVALENTS], tb[COLUMN_PRIVATE]
    )
    assert source == "OECD (2026)", f"Unexpected source: {source!r}."
    # The Note states the price base, so it must match the indicators' unit.
    for column in [COLUMN_GOVERNMENTS, COLUMN_GRANT_EQUIVALENTS, COLUMN_PRIVATE]:
        assert tb[column].metadata.unit == PRICE_BASE, f"Unexpected unit of {column}: update PRICE_BASE."
    paths.log.info(
        f"{YEAR}: " + ", ".join(f"{k} {v:.2f}bn" for k, v in values.items()) + f"; at target: {sorted(at_target)}"
    )

    #
    # Save outputs.
    #
    fig = create_visualization(values, source)
    export_frame(paths, fig, paths.short_name, template="mobile-square")
    plt.close(fig)


def governments_aid(tb: Table) -> float:
    """Net ODA of DAC and non-DAC countries, in US$ billions."""
    groups = tb[tb["country"].isin(GOVERNMENT_GROUPS) & tb["donor"].isna() & tb["sector"].isna()]
    assert sorted(groups["country"]) == sorted(GOVERNMENT_GROUPS), f"Missing groups: {sorted(groups['country'])}."
    assert groups[COLUMN_GOVERNMENTS].notna().all(), "A group of governments has no net ODA."
    return float(groups[COLUMN_GOVERNMENTS].sum()) / 1e9


def private_aid(tb: Table) -> float:
    """Aid from private donors to all recipients, in US$ billions."""
    private = tb[(tb["donor"] == PRIVATE_DONORS) & (tb["country"] == ALL_RECIPIENTS) & tb["sector"].isna()]
    assert len(private) == 1 and private[COLUMN_PRIVATE].notna().all(), "No aid from private donors."
    return float(private[COLUMN_PRIVATE].iloc[0]) / 1e9


def additional_aid(tb: Table) -> tuple[float, set[str]]:
    """Aid the DAC member countries below the UN target would add by reaching it (US$ billions), and those at it."""
    members = tb[tb["country"].isin(DAC_MEMBERS) & tb["donor"].isna() & tb["sector"].isna()]
    assert sorted(members["country"]) == sorted(DAC_MEMBERS), (
        f"DAC members missing: {sorted(set(DAC_MEMBERS) - set(members['country']))}."
    )
    columns = [COLUMN_SHARE_GNI, COLUMN_GRANT_EQUIVALENTS]
    assert members[columns].notna().all().all(), f"DAC members without data in {YEAR}."
    assert (members[columns] > 0).all().all(), "Unexpected zero or negative ODA."
    share = members[COLUMN_SHARE_GNI].astype(float)
    grant_equivalents = members[COLUMN_GRANT_EQUIVALENTS].astype(float)
    gni = grant_equivalents / (share / 100)
    additional = (UN_TARGET / 100 * gni - grant_equivalents).where(share < UN_TARGET, 0.0)
    at_target = set(members.loc[share >= UN_TARGET, "country"])
    return float(additional.sum()) / 1e9, at_target


def sanity_check_outputs(values: dict[str, float], at_target: set[str]) -> None:
    """The amounts are the ones checked against the OECD's release, and the title's claim holds."""
    assert abs(values["governments"] - EXPECTED_GOVERNMENTS) < 0.05, f"Governments: {values['governments']:.3f}bn."
    assert abs(values["additional"] - EXPECTED_ADDITIONAL) < 0.1, f"Additional aid: {values['additional']:.3f}bn."
    assert abs(values["private-donors"] - EXPECTED_PRIVATE) < 0.01, f"Private donors: {values['private-donors']:.3f}bn."
    assert at_target == EXPECTED_AT_TARGET, f"Countries at the UN target: {sorted(at_target)}."
    ratio = values["total"] / values["governments"]
    assert ALMOST_DOUBLE[0] <= ratio < ALMOST_DOUBLE[1], f"Aid would grow {ratio:.2f}-fold, not 'almost double'."


# ---------------------------------------------------------------------------
# Drawing
# ---------------------------------------------------------------------------


def create_visualization(values: dict[str, float], source: str):
    fig = plt.figure(figsize=(FRAME_W / 100, FRAME_H / 100))
    fig.patch.set_facecolor("white")  # the PNG stays legible; the SVG is saved transparent

    # Header. The title is drawn in regular weight: the frame sets it in Playfair Display SemiBold, which runs about as
    # wide as Arial Regular (3.2% wider, TEMPLATES.md), so the preview breaks where the frame does.
    for i, (parts, baseline_y) in enumerate(zip(TITLE_LINES, TITLE_BASELINES)):
        width = runs_width(parts, TITLE_SIZE) * PLAYFAIR_WIDTH_RATIO
        assert width <= TITLE_SLOT_W, f"Title line {i} is wider than the title slot ({width:.0f} px)."
        runs(fig, MARGIN, baseline_y, TITLE_SIZE, parts, TITLE_COLOR, f"title-{i}")

    # Shift the bars right if the widest side label would come too close to them.
    widest = max(runs_width(parts, SIDE_SIZE) for lines in SIDE_LABELS.values() for parts in lines)
    shift = max(0.0, MARGIN + widest + SIDE_GAP - BARS["governments"][0])
    bars = {key: (x0 + shift, x1 + shift) for key, (x0, x1) in BARS.items()}
    assert BASELINE_X1 + shift <= FRAME_W - MARGIN, "The bars no longer fit the frame."

    # Scale: the governments bar's total reaches BARS_TOP.
    scale = (BASELINE_Y - BARS_TOP) / values["total"]
    given_top = BASELINE_Y - values["governments"] * scale
    private_top = BASELINE_Y - values["private-donors"] * scale
    x0, x1 = bars["governments"]
    center = (x0 + x1) / 2

    # Governments bar: aid given (solid) and additional aid (hatched), with their labels.
    rect(fig, x0, given_top, x1, BASELINE_Y, GOVERNMENTS_COLOR, "bar__governments-given")
    hatch(fig, x0, BARS_TOP, x1, given_top, "bar__governments-additional-hatch")
    text(
        fig,
        center,
        BARS_TOP - VALUE_ABOVE,
        VALUE_SIZE,
        billions_label(values["total"]),
        TEXT_COLOR,
        "label__total-value",
        ha="center",
    )
    text(
        fig,
        center,
        BARS_TOP + INSIDE_BELOW,
        VALUE_SIZE,
        billions_label(values["additional"]),
        GOVERNMENTS_COLOR,
        "label__additional-value",
        ha="center",
    )
    text(
        fig,
        center,
        given_top + INSIDE_BELOW,
        VALUE_SIZE,
        billions_label(values["governments"]),
        "#ffffff",
        "label__given-value",
        ha="center",
    )
    for key, (top, bottom) in {"additional": (BARS_TOP, given_top), "given": (given_top, BASELINE_Y)}.items():
        draw_side_label(fig, key, top, bottom)

    # Private-donors bar and its label.
    px0, px1 = bars["private-donors"]
    rect(fig, px0, private_top, px1, BASELINE_Y, GOVERNMENTS_COLOR, "bar__private-donors")
    text(
        fig,
        (px0 + px1) / 2,
        private_top - VALUE_ABOVE,
        VALUE_SIZE,
        billions_label(values["private-donors"]),
        TEXT_COLOR,
        "label__private-donors-value",
        ha="center",
    )

    # Category labels below the baseline, and the baseline.
    for key, (bx0, bx1) in bars.items():
        first, second = CATEGORY_LINES[key]
        for i, (line, color) in enumerate([(first, LABEL_COLOR), (second, GOVERNMENTS_COLOR)]):
            gid = f"label__{key}-category" if i == 0 else f"label__{key}-category-line1"
            text(fig, (bx0 + bx1) / 2, CATEGORY_BASELINES[i], CATEGORY_SIZE, line, color, gid, ha="center")
    fig.add_artist(
        Line2D(
            [fx(BASELINE_X0 + shift), fx(BASELINE_X1 + shift)],
            [fy(BASELINE_Y), fy(BASELINE_Y)],
            color=AXIS_COLOR,
            linewidth=PT_PER_PX,
            solid_capstyle="butt",
            gid="axis__baseline",
        )
    )

    note_top = draw_footer(fig, [line.format(year=YEAR, price_base=PRICE_BASE) for line in NOTE_LINES], source)
    note_ink_top = baseline(note_top, FOOTER_LINE_PX, FOOTER_SIZE) - cap_height(FOOTER_SIZE)
    category_bottom = CATEGORY_BASELINES[-1] + 0.25 * CATEGORY_SIZE  # descenders
    assert note_ink_top - category_bottom >= 12, "The category labels run into the Note."
    return fig


def draw_side_label(fig, key: str, top: float, bottom: float) -> None:
    """A bold side label, left-aligned at the margin, its ink centered vertically on its segment."""
    lines = SIDE_LABELS[key]
    block = (len(lines) - 1) * SIDE_LINE_PX + cap_height(SIDE_SIZE)  # first cap top to last baseline
    first_baseline = (top + bottom) / 2 - block / 2 + cap_height(SIDE_SIZE)
    assert first_baseline - cap_height(SIDE_SIZE) >= top and first_baseline + block <= bottom + 4, (
        f"The side label {key!r} is taller than its segment."
    )
    for i, parts in enumerate(lines):
        gid = f"label__{key}-side" if i == 0 else f"label__{key}-side-line{i}"
        runs(fig, MARGIN, first_baseline + i * SIDE_LINE_PX, SIDE_SIZE, parts, LABEL_COLOR, gid)


def hatch(fig, x0: float, top: float, x1: float, bottom: float, gid: str) -> None:
    """Diagonal stripes (down to the right) filling a rectangle, cut to it, as one group of segments."""
    segments = []
    # Each stripe is the line y - x = c; c steps by HATCH_PERIOD across every value that crosses the rectangle.
    c = top - x1
    while c < bottom - x0:
        xa, xb = max(x0, top - c), min(x1, bottom - c)
        if xb > xa:
            segments.append([(fx(xa), fy(xa + c)), (fx(xb), fy(xb + c))])
        c += HATCH_PERIOD
    fig.add_artist(
        LineCollection(
            segments,
            colors=[GOVERNMENTS_COLOR],
            alpha=HATCH_ALPHA,
            linewidths=HATCH_WIDTH * PT_PER_PX,
            capstyle="butt",
            transform=fig.transFigure,
            gid=gid,
        )
    )


def draw_footer(fig, note_lines: list[str], source: str) -> float:
    """Note rows, then the source row with the license right-aligned on it. Returns the top of the Note's first row."""
    for i, line in enumerate(note_lines):
        width = (advance("Note: ", FOOTER_SIZE, True) if i == 0 else 0) + text_width(line, FOOTER_SIZE)
        assert width <= CONTENT_W, f"Note line {i} is too long ({width:.0f} px of {CONTENT_W}): {line!r}"
    note_top = SOURCE_TOP - FOOTER_ROW_GAP - len(note_lines) * FOOTER_LINE_PX
    for i, line in enumerate(note_lines):
        parts = [("Note: ", True, False), (line, False, False)] if i == 0 else [(line, False, False)]
        top = note_top + i * FOOTER_LINE_PX
        runs(
            fig,
            MARGIN,
            baseline(top, FOOTER_LINE_PX, FOOTER_SIZE),
            FOOTER_SIZE,
            parts,
            FOOTER_COLOR,
            f"note-{i}",
        )
    source_baseline = baseline(SOURCE_TOP, FOOTER_LINE_PX, FOOTER_SIZE)
    parts = [("Data source: ", True, False), (source, False, False)]
    runs(fig, MARGIN, source_baseline, FOOTER_SIZE, parts, FOOTER_COLOR, "data-source")
    text(fig, FRAME_W - MARGIN, source_baseline, FOOTER_SIZE, LICENSE, FOOTER_COLOR, "license", ha="right")
    limit = CONTENT_W - text_width(LICENSE, FOOTER_SIZE) - LICENSE_GAP
    assert runs_width(parts, FOOTER_SIZE) <= limit, "The source row no longer fits one line."
    return note_top


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def billions_label(billions: float) -> str:
    """An amount in US$ billions to two significant digits: "$13 billion", "$250 billion"."""
    return f"${float(f'{billions:.2g}'):g} billion"


def fx(x_px: float) -> float:
    return x_px / FRAME_W


def fy(y_px: float) -> float:
    return 1 - y_px / FRAME_H


def prop(size_px: float, bold: bool = False, italic: bool = False) -> FontProperties:
    return FontProperties(
        family=MEASURED_FONT_STACK,
        size=size_px * PT_PER_PX,
        weight="bold" if bold else "normal",
        style="italic" if italic else "normal",
    )


def text_width(s: str, size_px: float, bold: bool = False, italic: bool = False) -> float:
    """Ink width of `s` in frame px."""
    return TextPath((0, 0), s, prop=prop(size_px, bold, italic)).get_extents().width / PT_PER_PX


def advance(s: str, size_px: float, bold: bool = False, italic: bool = False) -> float:
    """Advance of a run, trailing spaces included (a sentinel glyph keeps them from being trimmed)."""
    return text_width(s + "|", size_px, bold, italic) - text_width("|", size_px, bold, italic)


def cap_height(size_px: float) -> float:
    return TextPath((0, 0), "0", prop=prop(size_px)).get_extents().ymax / PT_PER_PX


def baseline(top: float, line_px: float, size_px: float) -> float:
    """Baseline of a line whose box starts at `top`, with the cap height centered in the line box."""
    return top + line_px / 2 + cap_height(size_px) / 2


def text(
    fig,
    x: float,
    baseline_y: float,
    size: float,
    s: str,
    color: str,
    gid: str,
    bold: bool = False,
    italic: bool = False,
    ha: str = "left",
) -> None:
    """One line of text on an explicit baseline."""
    fig.text(
        fx(x),
        fy(baseline_y),
        s,
        fontsize=size * PT_PER_PX,
        color=color,
        fontweight="bold" if bold else "normal",
        fontstyle="italic" if italic else "normal",
        ha=ha,
        va="baseline",
        gid=gid,
    )


def runs_width(parts: list[tuple[str, bool, bool]], size: float) -> float:
    """Ink width of a row of runs: the advances of all but the last, plus the last's ink."""
    *head, (last, bold, italic) = parts
    return sum(advance(s, size, b, i) for s, b, i in head) + text_width(last.rstrip(), size, bold, italic)


def runs(
    fig, x: float, baseline_y: float, size: float, parts: list[tuple[str, bool, bool]], color: str, gid: str
) -> None:
    """A row of runs (text, bold, italic) in one color, laid out by advance. No run may start with a space."""
    for i, (s, bold, italic) in enumerate(parts):
        assert not s.startswith(" "), f"run {s!r} starts with a space"
        text(fig, x, baseline_y, size, s.rstrip(), color, f"{gid}-{i}", bold=bold, italic=italic)
        x += advance(s, size, bold, italic)


def rect(fig, x0: float, top: float, x1: float, bottom: float, color: str, gid: str) -> None:
    fig.add_artist(
        Rectangle(
            (fx(x0), fy(bottom)),
            (x1 - x0) / FRAME_W,
            (bottom - top) / FRAME_H,
            facecolor=color,
            edgecolor="none",
            gid=gid,
        )
    )
