"""How much do the largest ten donors give in foreign aid?

Static chart (filename `top-ten-aid-donors.png`) showing the ten donor countries that gave the most net official
development assistance (ODA) in one year, as a pair of bar charts back to back: the share of their gross national
income (GNI) they gave, growing left from a central column of country names, and the amount they gave in US$, growing
right from it.

A data update of the published 540 x 540 frame (white background, "CC BY", no author line). The design is
unchanged, so this step reproduces that frame: its slot positions, type sizes and colors are measured off the
published PNG (exported at 3x, so its pixel positions are divided by 3). Positions below are in frame px, y measured
from the top.

Data: table `official_development_assistance` of `garden/oecd/2026-12-18/official_development_assistance`, rows of
donors as a whole (no `donor` or `sector`), year YEAR:
- `i_oda_net_disbursements`: net ODA, in constant 2024 US$ (adjusted for inflation). It ranks the donors and sets the
  right-hand bars.
- `oda_official_estimate_share_gni`: the OECD's official estimate of ODA as a share of GNI (on grant equivalents since
  2018), for the left-hand bars.
Only countries are ranked: the groups of donors in the table (DAC countries, G7 countries, ...) are left out by name,
and the multilateral organizations, funds and foundations have no share of GNI. YEAR is pinned to 2023, the year the
published chart and the text around it describe; the expected values asserted below are 2023's.

Layout rules, all derived from the data:
- The bars of row i start at y = ROWS_TOP + i x row pitch, BAR_H tall, with the pitch chosen so the last bar ends
  BAND_INSET above the Note's first line (which moves up a row when the Note takes two).
- Both scales are set by the largest value: its bar runs out until its value label reaches the content edge (the
  left margin for shares, less SHARE_LABEL_SLACK, the right margin for dollars), with LABEL_GAP between bar and label.
- Country names are centered on the column between the two sets of bars; the widest must fit with NAME_GAP on each
  side. The column is 8 px wider than the published one (SHARE_RIGHT, AID_LEFT), so it holds "United Kingdom" in Arial.
- Values are rounded to two significant digits ("0.24%", "$66 billion", "$9.2 billion").

Departures from the published frame, on purpose: the Note now takes two rows and sits above the "Data source" row,
which carries the license, as in the other foreign-aid frames (the published frame had the source first and the
license on the Note row); the bars are a little thinner (BAR_H 24, not 25) to make room for the second row; the aid
heading takes the library's darker Camel (#996d39), which reaches 4.5:1 on white; and the title is drawn in regular
weight in the preview (see `create_visualization`).

This step's PNG is a preview in Arial, which sets wider than the frame's Lato (TEMPLATES.md). The fit checks use
Arial's widths, so whatever fits in the preview fits in the frame too, with a few px to spare. The one exception is the
share heading, which only fits the margin in Lato Bold, so in the preview it starts 8 px left of the margin.

Figma handoff
-------------
- File: Charts (2026), key s6Sv60bakebRRW2TxsMQbF
- Page: 20261221 How much do the largest ten donors give in foreign aid? (Pablo A)
- Frame: top-ten-aid-donors -> 33352:11, cloned from DI_Template 6799:1859, 540 x 540;
  the name is the exported PNG's filename
- Deep link: https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33352-11

Import: `/owid-staff:create-figma-chart`'s local-SVG route in build mode (`figma_step.py local-svg ... --mode build`;
after any change to this step, render it, then `figma_step.py reimport --frame <frame> --svg <this SVG>` and the gate).
The import drops this SVG's own copies of the template slots (gids `title`, `subtitle`, `note`, `data-source`,
`license`) and writes the same words into the DI template's slots: the title in "Instagram/Title" (Playfair Display
SemiBold 25/29), the Note and "Data source" rows in "Instagram/Source" (Lato 14), with a Note row added above the source
row and CC BY on the source row. The chart is restyled into Lato and fitted to the band the texts leave, edge to edge
across the content width. Left of the frame on the page: the published 2025 image ("original published image —
top-ten-aid-donors.png (2025)"), then this step's PNG ("<frame> — step render (reference)").

Color styles: value labels and country names "Data Insights/Annotations"; the aid heading "Line and Slope Charts/Camel"
(#996d39). The bar colors (#a36ebc, #cc9f80), the share heading (#8c4aab) and the label grays (#555555, #707070) are the
published frame's and match no library style, so they stay unbound.
"""

import logging
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
from matplotlib.font_manager import FontProperties, findfont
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
N_DONORS = 10
COLUMN_AID = "i_oda_net_disbursements"
COLUMN_SHARE = "oda_official_estimate_share_gni"
# Groups of donors in the table that have a share of GNI, so they would otherwise rank among the countries.
# NOTE: At every update, check that no new group has appeared (the expected ranking below fails if one does).
DONOR_GROUPS = ["DAC countries", "DAC EU countries", "G7 countries", "Non-DAC countries"]
# Expected ranking in YEAR: (country, net ODA in US$ billions, share of GNI in %). A data revision fails here, so the
# chart's numbers are checked by a person before they change.
EXPECTED = [
    ("United States", 66.06, 0.24),
    ("Germany", 42.54, 0.82),
    ("United Kingdom", 19.83, 0.58),
    ("Japan", 17.85, 0.44),
    ("France", 16.20, 0.49),
    ("Canada", 9.20, 0.38),
    ("Turkey", 7.90, 0.62),
    ("Netherlands", 7.69, 0.66),
    ("Italy", 6.14, 0.27),
    ("Sweden", 5.67, 0.93),
]

# Frame.
FRAME_W, FRAME_H = 540, 540
MARGIN = 16
PT_PER_PX = 0.72
CONTENT_W = FRAME_W - 2 * MARGIN
# Lato Bold's width as a share of Arial Bold's (TEMPLATES.md).
LATO_BOLD_RATIO = 0.934
# Smallest gap between the source and the license on their shared row.
LICENSE_GAP = 8

# Header: title (two lines) and the two column headings.
TITLE_BASELINES, TITLE_SIZE = [35, 61], 25
# The title slot's width beside the logo (TEMPLATES.md), and Playfair Display SemiBold's width over Arial Regular's.
TITLE_SLOT_W, PLAYFAIR_WIDTH_RATIO = 428, 1.032
HEADING_BASELINES, HEADING_SIZE = [94, 110], 16

# Bars: the share bars end at SHARE_RIGHT and grow left; the dollar bars start at AID_LEFT and grow right.
# Both 4 px further out than in the published frame, so the widest name clears the bars in Arial too.
SHARE_RIGHT, AID_LEFT = 190, 321
ROWS_TOP, BAR_H = 120, 24
NAME_SIZE, VALUE_SIZE = 16, 14
LABEL_GAP = 5  # between a bar's end and its value label
# Room left of the widest share label: its digits set wider in the frame's Lato than in the preview's Arial.
SHARE_LABEL_SLACK = 2
NAME_GAP = 4  # smallest gap between a country name and the bars on either side
BAND_INSET = 14  # between the last bar and the Note's first line

# Footer: the Note's rows above the source row, which carries the license on its right.
SOURCE_TOP, FOOTER_LINE_PX, FOOTER_ROW_GAP, FOOTER_SIZE = 508, 16, 4, 14
NOTE_MAX_LINES = 2

# Colors, measured off the published frame.
TITLE_COLOR = "#2d2e2d"
NAME_COLOR = "#555555"
SHARE_COLOR, SHARE_HEADING_COLOR, SHARE_VALUE_COLOR = "#a36ebc", "#8c4aab", "#707070"
# The aid heading takes the library's darker tan (Line and Slope Charts/Camel), which reaches 4.5:1 on white.
AID_COLOR, AID_HEADING_COLOR, AID_VALUE_COLOR = "#cc9f80", "#996d39", "#5b5b5b"
FOOTER_COLOR = "#858585"

# Texts.
TITLE_LINES = ["How much do the largest ten donors", "give in foreign aid?"]
SHARE_HEADING = ["Share of Gross National", "Income (GNI)"]
AID_HEADING = "Foreign aid given in US$"
# The price base of the US$ values, as the indicators' unit gives it.
PRICE_BASE = "constant 2024 US$"
# The Note's lines, broken by hand at the sentence boundary. The first follows the bold "Note: ".
NOTE_LINES = [
    "Net official development assistance (ODA) in {year}, in {price_base}.",
    "The share of GNI is the OECD’s official estimate.",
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
    donors = select_top_donors(tb)
    sanity_check_outputs(donors)
    source = source_citation(tb[COLUMN_AID], tb[COLUMN_SHARE])
    assert source == "OECD (2026)", f"Unexpected source: {source!r}."
    # The Note states the price base, so it must match the indicators' unit.
    for column in [COLUMN_AID]:
        assert tb[column].metadata.unit == PRICE_BASE, f"Unexpected unit of {column}: update PRICE_BASE."
    paths.log.info(
        f"Top {N_DONORS} donors in {YEAR}: "
        + ", ".join(f"{r.country} {r.aid:.2f}bn ({r.share:.3f}%)" for r in donors.itertuples())
    )

    #
    # Save outputs.
    #
    fig = create_visualization(donors, source)
    export_frame(paths, fig, paths.short_name, template="mobile-square")
    plt.close(fig)


def select_top_donors(tb: Table) -> Table:
    """The donor countries that gave the most net ODA in YEAR, with their net ODA (US$ billions) and share of GNI."""
    tb = tb[tb["donor"].isna() & tb["sector"].isna() & (tb["year"] == YEAR)]
    missing = set(DONOR_GROUPS) - set(tb["country"])
    assert not missing, f"Groups of donors not found (renamed?): {sorted(missing)}."
    # Countries are the donors with a share of GNI that are not groups (multilaterals and funds have no GNI).
    tb = tb[~tb["country"].isin(DONOR_GROUPS) & tb[COLUMN_SHARE].notna() & tb[COLUMN_AID].notna()]
    tb = tb.sort_values(COLUMN_AID, ascending=False).head(N_DONORS)
    tb["aid"] = tb[COLUMN_AID] / 1e9
    tb["share"] = tb[COLUMN_SHARE]
    return tb[["country", "aid", "share"]].reset_index(drop=True)


def sanity_check_outputs(donors: Table) -> None:
    """The ranking, the amounts and the shares are the ones checked against the OECD's release."""
    got = [(r.country, r.aid, r.share) for r in donors.itertuples()]
    assert [g[0] for g in got] == [e[0] for e in EXPECTED], f"Unexpected ranking: {[g[0] for g in got]}."
    for (country, aid, share), (_, aid_expected, share_expected) in zip(got, EXPECTED):
        assert abs(aid - aid_expected) < 0.01, f"{country}: net ODA {aid:.3f}bn, expected {aid_expected}bn."
        assert abs(share - share_expected) < 0.006, f"{country}: share of GNI {share:.3f}%, expected {share_expected}%."


# ---------------------------------------------------------------------------
# Drawing
# ---------------------------------------------------------------------------


def create_visualization(donors: Table, source: str):
    fig = plt.figure(figsize=(FRAME_W / 100, FRAME_H / 100))
    fig.patch.set_facecolor("white")  # the PNG stays legible; the SVG is saved transparent

    # Header.
    # The title is drawn in regular weight: the frame sets it in Playfair Display SemiBold, which runs about as wide as
    # Arial Regular (3.2% wider, TEMPLATES.md), so the preview breaks where the frame does.
    for i, (line, baseline_y) in enumerate(zip(TITLE_LINES, TITLE_BASELINES)):
        width = text_width(line, TITLE_SIZE) * PLAYFAIR_WIDTH_RATIO
        assert width <= TITLE_SLOT_W, f"Title line {i} is wider than the title slot ({width:.0f} px): {line!r}"
        text(fig, MARGIN, baseline_y, TITLE_SIZE, line, TITLE_COLOR, f"title-{i}")
    for i, (line, baseline_y) in enumerate(zip(SHARE_HEADING, HEADING_BASELINES)):
        gid = "heading__share" if i == 0 else f"heading__share-line{i}"
        text(fig, SHARE_RIGHT, baseline_y, HEADING_SIZE, line, SHARE_HEADING_COLOR, gid, bold=True, ha="right")
    text(fig, AID_LEFT, HEADING_BASELINES[-1], HEADING_SIZE, AID_HEADING, AID_HEADING_COLOR, "heading__aid", bold=True)
    # The one check in Lato's widths: Arial Bold sets the share heading wider than the frame's Lato Bold (by about
    # 6.6%, TEMPLATES.md), so in the preview it starts a few px left of the margin, while in the frame it clears it.
    for line in SHARE_HEADING:
        left = SHARE_RIGHT - text_width(line, HEADING_SIZE, bold=True) * LATO_BOLD_RATIO
        assert left >= MARGIN, f"The share heading {line!r} runs past the left margin in the frame."
    assert AID_LEFT + text_width(AID_HEADING, HEADING_SIZE, bold=True) <= FRAME_W - MARGIN, (
        "The aid heading is too long."
    )

    # Footer, first: the Note's height decides where the bars must end.
    note_lines = [line.format(year=YEAR, price_base=PRICE_BASE) for line in NOTE_LINES]
    note_top = draw_footer(fig, note_lines, source)

    # Rows: the last bar ends BAND_INSET above the Note's first line of ink.
    note_ink_top = baseline(note_top, FOOTER_LINE_PX, FOOTER_SIZE) - cap_height(FOOTER_SIZE)
    bars_bottom = note_ink_top - BAND_INSET
    pitch = (bars_bottom - BAR_H - ROWS_TOP) / (N_DONORS - 1)
    assert pitch > BAR_H + 6, f"Rows are too tight ({pitch:.1f} px apart for {BAR_H} px bars)."

    # Names: centered on the column between the bars.
    names_center = (SHARE_RIGHT + AID_LEFT) / 2
    widest = max(text_width(c, NAME_SIZE, bold=True) for c in donors["country"])
    assert widest + 2 * NAME_GAP <= AID_LEFT - SHARE_RIGHT, f"A country name ({widest:.0f} px) runs into the bars."

    # Scales: the largest value's label reaches the content edge.
    share_labels = [share_label(v) for v in donors["share"]]
    aid_labels = [aid_label(v) for v in donors["aid"]]
    i_share, i_aid = donors["share"].idxmax(), donors["aid"].idxmax()
    share_max_px = SHARE_RIGHT - MARGIN - SHARE_LABEL_SLACK - LABEL_GAP - text_width(share_labels[i_share], VALUE_SIZE)
    aid_max_px = FRAME_W - MARGIN - LABEL_GAP - text_width(aid_labels[i_aid], VALUE_SIZE) - AID_LEFT
    share_scale = share_max_px / donors["share"].max()
    aid_scale = aid_max_px / donors["aid"].max()

    for i, row in donors.iterrows():
        top = ROWS_TOP + i * pitch
        middle = baseline(top, BAR_H, VALUE_SIZE)
        key = row["country"].replace(" ", "-")
        share_w, aid_w = row["share"] * share_scale, row["aid"] * aid_scale
        rect(fig, SHARE_RIGHT - share_w, top, SHARE_RIGHT, top + BAR_H, SHARE_COLOR, f"bar__{key}-share")
        rect(fig, AID_LEFT, top, AID_LEFT + aid_w, top + BAR_H, AID_COLOR, f"bar__{key}-aid")
        text(
            fig,
            names_center,
            baseline(top, BAR_H, NAME_SIZE),
            NAME_SIZE,
            row["country"],
            NAME_COLOR,
            f"label__{key}-name",
            bold=True,
            ha="center",
        )
        share_x = SHARE_RIGHT - share_w - LABEL_GAP
        text(
            fig,
            share_x,
            middle,
            VALUE_SIZE,
            share_labels[i],
            SHARE_VALUE_COLOR,
            f"label__{key}-share-value",
            ha="right",
        )
        assert share_x - text_width(share_labels[i], VALUE_SIZE) >= MARGIN - 0.01, f"{key}: share label off the frame."
        aid_x = AID_LEFT + aid_w + LABEL_GAP
        text(fig, aid_x, middle, VALUE_SIZE, aid_labels[i], AID_VALUE_COLOR, f"label__{key}-aid-value")
        assert aid_x + text_width(aid_labels[i], VALUE_SIZE) <= FRAME_W - MARGIN + 0.01, (
            f"{key}: aid label off the frame."
        )

    return fig


def draw_footer(fig, note_lines: list[str], source: str) -> float:
    """Note rows, then the source row with the license right-aligned on it. Returns the top of the Note's first row."""
    assert len(note_lines) <= NOTE_MAX_LINES, f"The Note takes {len(note_lines)} lines; shorten it."
    # Each line must fit the content width in the step's own (wider) face, so the preview is clean too.
    for i, line in enumerate(note_lines):
        width = (advance("Note: ", FOOTER_SIZE, True) if i == 0 else 0) + text_width(line, FOOTER_SIZE)
        assert width <= CONTENT_W, f"Note line {i} is too long ({width:.0f} px of {CONTENT_W}): {line!r}"
    note_top = SOURCE_TOP - FOOTER_ROW_GAP - len(note_lines) * FOOTER_LINE_PX
    for i, line in enumerate(note_lines):
        top = note_top + i * FOOTER_LINE_PX
        parts = [("Note: ", True), (line, False)] if i == 0 else [(line, False)]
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
    runs(
        fig,
        MARGIN,
        source_baseline,
        FOOTER_SIZE,
        [("Data source: ", True), (source, False)],
        FOOTER_COLOR,
        "data-source",
    )
    text(fig, FRAME_W - MARGIN, source_baseline, FOOTER_SIZE, LICENSE, FOOTER_COLOR, "license", ha="right")
    width = advance("Data source: ", FOOTER_SIZE, True) + text_width(source, FOOTER_SIZE)
    limit = CONTENT_W - text_width(LICENSE, FOOTER_SIZE) - LICENSE_GAP
    assert width <= limit, f"The source row no longer fits one line ({width:.0f} px of {limit:.0f})."
    return note_top


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def share_label(share: float) -> str:
    """A share of GNI to two significant digits: "0.24%", "0.5%", "1.1%"."""
    return f"{share:.2g}%"


def aid_label(billions: float) -> str:
    """An amount in US$ billions to two significant digits: "$66 billion", "$9.2 billion", "$250 billion"."""
    return f"${float(f'{billions:.2g}'):g} billion"


def fx(x_px: float) -> float:
    return x_px / FRAME_W


def fy(y_px: float) -> float:
    return 1 - y_px / FRAME_H


def prop(size_px: float, bold: bool = False) -> FontProperties:
    return FontProperties(family=MEASURED_FONT_STACK, size=size_px * PT_PER_PX, weight="bold" if bold else "normal")


def text_width(s: str, size_px: float, bold: bool = False) -> float:
    """Ink width of `s` in frame px."""
    return TextPath((0, 0), s, prop=prop(size_px, bold)).get_extents().width / PT_PER_PX


def advance(s: str, size_px: float, bold: bool = False) -> float:
    """Advance of a run, trailing spaces included (a sentinel glyph keeps them from being trimmed)."""
    return text_width(s + "|", size_px, bold) - text_width("|", size_px, bold)


def cap_height(size_px: float) -> float:
    return TextPath((0, 0), "0", prop=prop(size_px)).get_extents().ymax / PT_PER_PX


def baseline(top: float, line_px: float, size_px: float) -> float:
    """Baseline of a line whose box starts at `top`, with the cap height centered in the line box."""
    return top + line_px / 2 + cap_height(size_px) / 2


def text(
    fig, x: float, baseline_y: float, size: float, s: str, color: str, gid: str, bold: bool = False, ha: str = "left"
) -> None:
    """One line of text on an explicit baseline."""
    fig.text(
        fx(x),
        fy(baseline_y),
        s,
        fontsize=size * PT_PER_PX,
        color=color,
        fontweight="bold" if bold else "normal",
        ha=ha,
        va="baseline",
        gid=gid,
    )


def runs(fig, x: float, baseline_y: float, size: float, parts: list[tuple[str, bool]], color: str, gid: str) -> None:
    """A row of runs in different weights, laid out by advance. No run may start with a space."""
    for i, (s, bold) in enumerate(parts):
        assert not s.startswith(" "), f"run {s!r} starts with a space"
        text(fig, x, baseline_y, size, s.rstrip(), color, f"{gid}-{i}", bold=bold)
        x += advance(s, size, bold)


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
