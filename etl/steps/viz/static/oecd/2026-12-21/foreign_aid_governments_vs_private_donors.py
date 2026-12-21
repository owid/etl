"""More than 95% of foreign aid comes from governments, rather than private donors.

Static chart (filename `foreign-aid-governments-private-di.png`) comparing, in one year, the foreign aid given by
governments with the aid given by private philanthropic donors, as two bars on a shared baseline, with an annotation
and a curved arrow pointing at the small private-donors bar.

A data update of the published 540 x 540 frame (white background, "CC BY", no author line). The design is
unchanged, so this step reproduces that frame: its slot positions, type sizes and colors are measured off the
published PNG (exported at 3x, so its pixel positions are divided by 3). Positions below are in frame px, y measured
from the top.

Data: table `official_development_assistance` of `garden/oecd/2026-12-18/official_development_assistance`, year YEAR,
in constant 2024 US$ (adjusted for inflation):
- Governments: net official development assistance (`i_oda_net_disbursements`) of "DAC countries" plus "Non-DAC
  countries" (donor-level rows, with no `donor` or `sector`). EU institutions and other multilateral organizations
  are left out, since their money comes from governments already counted.
- Private donors: aid received by "All recipients" from donor "Private donors" (`oda_recipient`, from DAC2A), the
  philanthropic foundations that report to the OECD.
The share in the annotation is private donors' aid over the sum of both. YEAR is pinned to 2023, the year the
published chart and the text around it describe; the expected values asserted below are 2023's.

Layout rules, all derived from the data:
- Both bars stand on the baseline at BASELINE_Y; the governments bar (the taller) always reaches BARS_TOP, which sets
  the scale, and the private-donors bar uses the same scale.
- Each bar's value label is centered above it, its baseline VALUE_ABOVE px above the bar's top.
- The annotation is centered on the private-donors bar. The arrow is one quadratic curve from below the annotation to
  ARROW_GAP px above the cap height of the private-donors value label, arriving vertically.
- The title's "More than 95%" is asserted against the data.

Departures from the published frame, on purpose: the baseline spans the content width and the bars sit further
apart, so the chart fills the frame's band edge to edge (the 2026 template sets the title at 25 px over three lines,
which leaves a wider, shorter band); the category labels' lines are 20 px apart, not 18, so their boxes do not overlap;
text in the private donors' color takes the library's darker Camel (#996d39), which reaches 4.5:1 on white; and the
Note defines "private donors" as in the UN-target frame and gives the price base.

This step's PNG is a preview in Arial, which sets wider than the frame's Lato (TEMPLATES.md). The fit checks use
Arial's widths, so whatever fits in the preview fits in the frame too.

Figma handoff
-------------
- File: Charts (2026), key s6Sv60bakebRRW2TxsMQbF
- Page: 20261221 More than 95% of foreign aid comes from governments, rather than private donors (Pablo A)
- Frame: foreign-aid-governments-private-di -> 33350:22, cloned from DI_Template 6799:1859, 540 x 540;
  the name is the exported PNG's filename
- Deep link: https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33350-22

Import: `/owid-staff:create-figma-chart`'s local-SVG route in build mode (`figma_step.py local-svg ... --mode build`;
after any change to this step, render it, then `figma_step.py reimport --frame <frame> --svg <this SVG>` and the gate).
The import drops this SVG's own copies of the template slots (gids `title`, `subtitle`, `note`, `data-source`,
`license`) and writes the same words into the DI template's slots: the title in "Instagram/Title" (Playfair Display
SemiBold 25/29), the subtitle in "Instagram/Subtitle" (Lato 16), the Note and "Data source" rows in "Instagram/Source"
(Lato 14), with a Note row added above the source row and CC BY on the source row. The chart is restyled into Lato and
fitted to the band the texts leave, edge to edge across the content width. Left of the frame on the page: the published
2025 image ("original published image — foreign-aid-governments-private-di.png (2025)"), then this step's PNG ("<frame>
— step render (reference)").

Color styles: the governments bar "Default Palette/Maroon", the private-donors bar "Default Palette/Camel", the
"private donors" category label and title words "Line and Slope Charts/Camel" (#996d39), "governments" in the title
"Default Palette/Maroon", value labels and annotation "Data Insights/Annotations". The category labels' first line
(#555555) is unbound. The step's arrow becomes the house arrow along `annotation__arrow-private-donors`, and the space
after the bold "4.9%" is closed to one word space by hand after each import.
"""

import logging
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
from matplotlib.font_manager import FontProperties, findfont
from matplotlib.lines import Line2D
from matplotlib.patches import FancyArrowPatch, Rectangle
from matplotlib.path import Path as MplPath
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
COLUMN_PRIVATE = "oda_recipient"
GOVERNMENT_GROUPS = ["DAC countries", "Non-DAC countries"]
PRIVATE_DONORS, ALL_RECIPIENTS = "Private donors", "All recipients"
# The title's claim: governments give more than this share of foreign aid.
TITLE_SHARE = 95
# Expected values in YEAR, in US$ billions. A data revision fails here, so the chart's numbers are checked by a person
# before they change.
EXPECTED_GOVERNMENTS, EXPECTED_PRIVATE = 249.82, 12.83

# Frame.
FRAME_W, FRAME_H = 540, 540
MARGIN = 16
PT_PER_PX = 0.72
CONTENT_W = FRAME_W - 2 * MARGIN
LICENSE_GAP = 8  # smallest gap between the source and the license on their shared row

# Header: title (two lines) and subtitle (two lines).
# The published frame sets this title at 22 px (not the usual 25), so its longer lines fit beside the logo.
TITLE_BASELINES, TITLE_SIZE = [34, 60], 22
# The title slot's width beside the logo (TEMPLATES.md), and Playfair Display SemiBold's width over Arial Regular's.
TITLE_SLOT_W, PLAYFAIR_WIDTH_RATIO = 428, 1.032
SUBTITLE_BASELINES, SUBTITLE_SIZE = [83, 101], 15

# Bars, on a shared baseline that spans the content width, so the chart fills the frame's band edge to edge. The
# chart (value labels to category labels) is drawn at about 508 x 306 px, the band the frame's texts leave.
BARS = {"governments": (64.5, 202.5), "private-donors": (338.5, 476.5)}  # x from, x to
BARS_TOP, BASELINE_Y = 155, 393
BASELINE_X0, BASELINE_X1 = MARGIN, FRAME_W - MARGIN
VALUE_SIZE, VALUE_ABOVE = 16, 9
# Category labels below the baseline, two lines each, far enough apart that their boxes do not overlap.
CATEGORY_BASELINES, CATEGORY_SIZE = [417, 437], 16
# Annotation above the private-donors bar, three lines, and its arrow.
ANNOTATION_BASELINES, ANNOTATION_SIZE = [252, 270, 288], 16
ARROW_TAIL_DX, ARROW_TAIL_Y = 14.5, 297  # tail: right of the bar's center, below the annotation's last line
ARROW_TIP_DX, ARROW_GAP = -9.5, 5  # tip: left of the bar's center, above the value label's cap height
ARROW_BEND = 0.55  # the control point's height, as a share of the way from tail to tip

# Footer: the Note row above the source row, which carries the license on its right.
SOURCE_TOP, FOOTER_LINE_PX, FOOTER_ROW_GAP, FOOTER_SIZE = 508, 16, 4, 14

# Colors, measured off the published frame.
TITLE_COLOR = "#2d2e2d"
TEXT_COLOR = "#5b5b5b"
LABEL_COLOR = "#555555"
GOVERNMENTS_COLOR = "#883039"
PRIVATE_COLOR = "#bc8e5a"
# Text in the private donors' color takes the library's darker variant (Camel*), which reaches 4.5:1 on white.
PRIVATE_TEXT_COLOR = "#996d39"
AXIS_COLOR = "#999999"
FOOTER_COLOR = "#858585"

# Texts.
TITLE_LINES = [
    [(f"More than {TITLE_SHARE}% of foreign aid comes from", TITLE_COLOR)],
    [("governments", GOVERNMENTS_COLOR), (", rather than ", TITLE_COLOR), ("private donors", PRIVATE_TEXT_COLOR)],
]
SUBTITLE_LINES = [
    "Aid from governments is in the form of net official development assistance.",
    "From private donors, it’s in the form of grants.",
]
CATEGORY_LINES = {
    "governments": ["Foreign aid from", "governments"],
    "private-donors": ["Foreign aid from", "private donors"],
}
# The price base of the US$ values, as the indicators' unit gives it.
PRICE_BASE = "constant 2024 US$"
# The Note's lines, broken by hand at the clause boundary. Two rows at most: a third runs into the category labels.
NOTE_LINES = [
    "“Private donors” means philanthropic foundations that report to the OECD;",
    "it doesn’t include many individual charity donations. Data in {price_base}.",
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
    values = select_values(tb)
    share_private = values["private-donors"] / (values["governments"] + values["private-donors"]) * 100
    sanity_check_outputs(values, share_private)
    source = source_citation(tb[COLUMN_GOVERNMENTS], tb[COLUMN_PRIVATE])
    assert source == "OECD (2026)", f"Unexpected source: {source!r}."
    # The Note states the price base, so it must match the indicators' unit.
    for column in [COLUMN_GOVERNMENTS, COLUMN_PRIVATE]:
        assert tb[column].metadata.unit == PRICE_BASE, f"Unexpected unit of {column}: update PRICE_BASE."
    paths.log.info(
        f"{YEAR}: governments {values['governments']:.2f}bn, private donors {values['private-donors']:.2f}bn, "
        f"private share {share_private:.2f}%"
    )

    #
    # Save outputs.
    #
    fig = create_visualization(values, share_private, source)
    export_frame(paths, fig, paths.short_name, template="mobile-square")
    plt.close(fig)


def select_values(tb: Table) -> dict[str, float]:
    """Net ODA of all governments and aid from private donors in YEAR, in US$ billions."""
    tb = tb[tb["year"] == YEAR]
    groups = tb[tb["country"].isin(GOVERNMENT_GROUPS) & tb["donor"].isna() & tb["sector"].isna()]
    assert sorted(groups["country"]) == sorted(GOVERNMENT_GROUPS), f"Missing groups: {sorted(groups['country'])}."
    assert groups[COLUMN_GOVERNMENTS].notna().all(), "A group of governments has no net ODA."
    private = tb[(tb["donor"] == PRIVATE_DONORS) & (tb["country"] == ALL_RECIPIENTS) & tb["sector"].isna()]
    assert len(private) == 1 and private[COLUMN_PRIVATE].notna().all(), "No aid from private donors."
    return {
        "governments": float(groups[COLUMN_GOVERNMENTS].sum()) / 1e9,
        "private-donors": float(private[COLUMN_PRIVATE].iloc[0]) / 1e9,
    }


def sanity_check_outputs(values: dict[str, float], share_private: float) -> None:
    """The amounts are the ones checked against the OECD's release, and the title's claim holds."""
    assert abs(values["governments"] - EXPECTED_GOVERNMENTS) < 0.05, f"Governments: {values['governments']:.3f}bn."
    assert abs(values["private-donors"] - EXPECTED_PRIVATE) < 0.01, f"Private donors: {values['private-donors']:.3f}bn."
    assert 100 - share_private > TITLE_SHARE, (
        f"Governments give {100 - share_private:.1f}%, not more than {TITLE_SHARE}%."
    )


# ---------------------------------------------------------------------------
# Drawing
# ---------------------------------------------------------------------------


def create_visualization(values: dict[str, float], share_private: float, source: str):
    fig = plt.figure(figsize=(FRAME_W / 100, FRAME_H / 100))
    fig.patch.set_facecolor("white")  # the PNG stays legible; the SVG is saved transparent

    # Header.
    # The title is drawn in regular weight: the frame sets it in Playfair Display SemiBold, which runs about as wide as
    # Arial Regular (3.2% wider, TEMPLATES.md), so the preview breaks where the frame does.
    for i, (line, baseline_y) in enumerate(zip(TITLE_LINES, TITLE_BASELINES)):
        parts = [(s, c, False, False) for s, c in line]
        width = runs_width(parts, TITLE_SIZE) * PLAYFAIR_WIDTH_RATIO
        assert width <= TITLE_SLOT_W, f"Title line {i} is wider than the title slot ({width:.0f} px)."
        runs(fig, MARGIN, baseline_y, TITLE_SIZE, parts, f"title-{i}")
    for i, (line, baseline_y) in enumerate(zip(SUBTITLE_LINES, SUBTITLE_BASELINES)):
        assert text_width(line, SUBTITLE_SIZE) <= CONTENT_W, f"Subtitle line too long: {line!r}"
        gid = "subtitle" if i == 0 else f"subtitle-line{i}"
        text(fig, MARGIN, baseline_y, SUBTITLE_SIZE, line, TEXT_COLOR, gid)

    # Bars, with their value labels above and their category labels below.
    scale = (BASELINE_Y - BARS_TOP) / values["governments"]
    assert values["private-donors"] < values["governments"], "The governments bar must be the taller one."
    colors = {"governments": GOVERNMENTS_COLOR, "private-donors": PRIVATE_COLOR}
    tops = {}
    for key, (x0, x1) in BARS.items():
        top = BASELINE_Y - values[key] * scale
        tops[key] = top
        center = (x0 + x1) / 2
        rect(fig, x0, top, x1, BASELINE_Y, colors[key], f"bar__{key}")
        text(
            fig,
            center,
            top - VALUE_ABOVE,
            VALUE_SIZE,
            billions_label(values[key]),
            TEXT_COLOR,
            f"label__{key}-value",
            ha="center",
        )
        first, second = CATEGORY_LINES[key]
        text(
            fig,
            center,
            CATEGORY_BASELINES[0],
            CATEGORY_SIZE,
            first,
            LABEL_COLOR,
            f"label__{key}-category",
            True,
            ha="center",
        )
        text(
            fig,
            center,
            CATEGORY_BASELINES[1],
            CATEGORY_SIZE,
            second,
            {"governments": GOVERNMENTS_COLOR, "private-donors": PRIVATE_TEXT_COLOR}[key],
            f"label__{key}-category-line1",
            True,
            ha="center",
        )
    fig.add_artist(
        Line2D(
            [fx(BASELINE_X0), fx(BASELINE_X1)],
            [fy(BASELINE_Y), fy(BASELINE_Y)],
            color=AXIS_COLOR,
            linewidth=PT_PER_PX,
            solid_capstyle="butt",
            gid="axis__baseline",
        )
    )

    # Annotation, centered on the private-donors bar.
    x0, x1 = BARS["private-donors"]
    center = (x0 + x1) / 2
    lines = [
        [(f"{share_private:.2g}% ", LABEL_COLOR, True, False), ("of foreign aid came from", LABEL_COLOR, False, False)],
        [("private philanthropic donors", LABEL_COLOR, True, False)],
        [(f"in {YEAR}", LABEL_COLOR, False, False)],
    ]
    for i, (parts, baseline_y) in enumerate(zip(lines, ANNOTATION_BASELINES)):
        width = runs_width(parts, ANNOTATION_SIZE)
        assert center + width / 2 <= FRAME_W - MARGIN, f"Annotation line {i} runs past the right margin."
        gid = "annotation__private-share" if i == 0 else f"annotation__private-share-line{i}"
        runs(fig, center - width / 2, baseline_y, ANNOTATION_SIZE, parts, gid)

    # Arrow from the annotation to the private-donors value label, arriving vertically.
    label_cap_top = tops["private-donors"] - VALUE_ABOVE - cap_height(VALUE_SIZE)
    tail = (center + ARROW_TAIL_DX, ARROW_TAIL_Y)
    tip = (center + ARROW_TIP_DX, label_cap_top - ARROW_GAP)
    assert ARROW_TAIL_Y > ANNOTATION_BASELINES[-1] + 4, "The arrow starts inside the annotation."
    assert tip[1] - tail[1] > 30, f"The arrow is too short ({tip[1] - tail[1]:.0f} px)."
    control = (tip[0], tail[1] + ARROW_BEND * (tip[1] - tail[1]))
    fig.add_artist(
        FancyArrowPatch(
            path=MplPath(
                [(fx(x), fy(y)) for x, y in [tail, control, tip]], [MplPath.MOVETO, MplPath.CURVE3, MplPath.CURVE3]
            ),
            transform=fig.transFigure,
            arrowstyle="-|>,head_length=3.5,head_width=1.8",
            linewidth=PT_PER_PX,
            color=TEXT_COLOR,
            mutation_scale=1.4,
            gid="annotation__arrow-private-donors",
        )
    )

    draw_footer(fig, [line.format(price_base=PRICE_BASE) for line in NOTE_LINES], source)
    return fig


def draw_footer(fig, note_lines: list[str], source: str) -> None:
    """Note rows, then the source row with the license right-aligned on it."""
    for i, line in enumerate(note_lines):
        width = (advance("Note: ", FOOTER_SIZE, True) if i == 0 else 0) + text_width(line, FOOTER_SIZE)
        assert width <= CONTENT_W, f"Note line {i} is too long ({width:.0f} px of {CONTENT_W}): {line!r}"
    note_top = SOURCE_TOP - FOOTER_ROW_GAP - len(note_lines) * FOOTER_LINE_PX
    for i, line in enumerate(note_lines):
        parts = [("Note: ", FOOTER_COLOR, True, False), (line, FOOTER_COLOR, False, False)]
        parts = parts if i == 0 else parts[1:]
        top = note_top + i * FOOTER_LINE_PX
        runs(fig, MARGIN, baseline(top, FOOTER_LINE_PX, FOOTER_SIZE), FOOTER_SIZE, parts, f"note-{i}")
    source_baseline = baseline(SOURCE_TOP, FOOTER_LINE_PX, FOOTER_SIZE)
    parts = [("Data source: ", FOOTER_COLOR, True, False), (source, FOOTER_COLOR, False, False)]
    runs(fig, MARGIN, source_baseline, FOOTER_SIZE, parts, "data-source")
    text(fig, FRAME_W - MARGIN, source_baseline, FOOTER_SIZE, LICENSE, FOOTER_COLOR, "license", ha="right")
    limit = CONTENT_W - text_width(LICENSE, FOOTER_SIZE) - LICENSE_GAP
    assert runs_width(parts, FOOTER_SIZE) <= limit, "The source row no longer fits one line."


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


def runs_width(parts: list[tuple[str, str, bool, bool]], size: float) -> float:
    """Ink width of a row of runs: the advances of all but the last, plus the last's ink."""
    *head, (last, _, bold, italic) = parts
    return sum(advance(s, size, b, i) for s, _, b, i in head) + text_width(last.rstrip(), size, bold, italic)


def runs(fig, x: float, baseline_y: float, size: float, parts: list[tuple[str, str, bool, bool]], gid: str) -> None:
    """A row of runs (text, color, bold, italic), laid out by advance. No run may start with a space."""
    for i, (s, color, bold, italic) in enumerate(parts):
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
