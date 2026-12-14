"""Recreate the 'long-run history of child mortality' chart.

Three layers on one time axis: an average across hunter-gatherer societies, which carries no date and
so sits off to the left of the axis; 21 dated pre-modern societies, each labelled with its own rate,
with a rule through their average; and the global rate since 1950, dropping to the bottom right.

Replaces the hand-drawn `Youth-mortality-rates-over-last-two-millennia-updated-to-2022.png` used on
the child-mortality topic page and the 'Mortality in the past' article.

Every figure comes from `garden/papers/2026-08-18/child_mortality_in_the_past`, which is also where
the selection of societies and the splice in the global series live. Nothing here is typed.

Design choices carried over from the published chart, deliberately rather than by inheritance:

- **No y-axis tick labels.** Every mark carries its own value, which is the direct labelling our
  chart guidance prefers to a legend or an axis lookup. The gridlines stay, so heights can still be
  compared against one another. Adding labels would be cheap and is worth asking design about.
- **Each society sits at the middle of the period it covers**, and the average rule spans the first
  to the last of those midpoints.
- **The year axis runs from the data's first year to its last**: 400 BCE, where the earliest
  dated periods begin, to the global series' last year, with grapher's 1px `#999` line, 5px marks,
  14px labels and the end labels inset. The plot is wider than the axis on both sides, for the undated
  hunter-gatherer average on the left and the label margin on the right; see `style_dated_axis` for
  why the axis carries the `axes__x-axis-calendar` name.
- **The hunter-gatherer average is drawn as a short rule, left of the first tick.** It has no date,
  so putting it on the time axis would date it; keeping it inside the same frame is what lets a
  reader compare it with the dated points.

- **The turn of the era is marked** by a dashed rule across the plot between 1 BCE and 1 CE,
  labelled "← BCE | CE →" right above the axis. It runs beneath everything: it breaks wherever a
  label or a mark sits on it. See `draw_era_boundary` and `draw_era_rule`.
- **A bridge from the historical average down to the 1950 global rate**, as the published chart drew
  one (from Sweden's 18th-century point there). No data supports it - UN WPP and UN IGME begin in 1950
  and 1990 - so it is drawn as plainly not data: dotted, fully transparent for its first 45% (which is
  where it runs through the 1800s labels), and fading in only to half strength at 1950. See
  `draw_bridge`.
- **The spread across countries in the latest year**, as the published chart drew it: a faint
  vertical bar at the last year from the lowest country's rate to the highest's, in the period bars'
  style, beside the global series. The lowest-rate label sits left of its dot, in the empty corner
  under the series, so the right-hand margin holds only the narrower labels and the dated axis gets
  that width back.
- **Four annotations are bold** (`BOLD_LABELS`): the two averages and the global rate in 1950 and in
  the latest year, the figures the chart's story runs on. The rest stay regular so those read first.

**Mobile**: a second frame from the same code, `child_mortality_long_run_mobile`, on the tall mobile
template (540x824), drawn rather than shrunk from the desktop one. Its layout (`MOBILE`) differs only
where the narrower frame forces it:

- **The 1600-1900 cluster shares one label.** At 508px its 13 dots sit inside about 30px, and two of
  them had no clear slot at all, so they keep their dots and period bars under a bracket labelled
  "13 societies, 1600–1900: 40% to 55%", and the eight earlier societies keep their own labels.
- **No Note**, as the mobile template has no Note row: the step between the two global sources is
  under 2px at this size, and the source row names both.
- **The BCE/CE labels sit at the top of the plot**, since the one-line lowest-rate label ("Lowest:
  Slovenia, Estonia, Finland, and others, 0.3%") takes the space above the axis.
- **One year tick between the ends** (1000), since 15px labels at 500 and 1500 run into their
  neighbours; and the label search runs looser distances and a dearer crossing (see `MOBILE`).

Colors, fonts and the logo are deliberately not set here; those are applied in Figma. What this step
fixes is the data, the structure, the proportions and the axis conventions.

Template geometry
-----------------
Laid out against `Static Chart Template_Vertical` (`5332:93`), as `TEMPLATES.md` in `/create-static-viz`
records it after the design team re-spaced the templates (re-measured 2026-11-11): the header starts at
y=12, with a 4px gap between title and subtitle. Three things about it are not obvious and all are
load-bearing:

- **Almost none of the template's y values are constants.** Header and footer are auto-layout blocks
  that hug their text, so the title's line count moves everything below it. `derive_header` implements
  the rhythm and `assert_header_rhythm` checks it against both positions measured off the frame - the
  two-line placeholder the template ships (band at 112) and the one-line case (64).
- **The logo is the header's SIBLING, not its child**, so it contributes nothing to the header's height
  and the band moves with the text alone. That changed under this step: until the design team flattened
  the header, the logo sat inside the title row and set it whenever the title was shorter than 41.26px,
  which cost this chart's one-line title 12.5px of dead space above the subtitle. What keeps the title
  clear of the logo now is the width of the template's own title node - 737.84px against an 818px
  content box - which is what `assert_title_clears_logo` measures against.
- **Under a one-line title the subtitle is cropped clear of the logo too**, to 731px rather than 818,
  because it starts level with the logo's bottom edge. `wrap_subtitle` wraps it there, starts each
  sentence on its own line where that costs no extra line, and lifts a last line shorter than 40% of
  the slot.

The step's own title, subtitle, note and footer are drawn at the template's measured sizes (25, 16, 12
and 11 template px) rather than at sizes that merely look right, so the PNG previews the frame's
spacing instead of showing a hole the frame does not have.

The license line drops the words `the author`: with two names the template's own phrasing overruns the
263 px slot and prints on top of the tagline it shares a row with. `assert_license_clears_tagline`
measures the string that is actually drawn.

Label placement
---------------
21 labelled points, 11 of them between 1600 and 1900, do not fit beside their marks by luck. The
placement is a deterministic search (`place_labels`). Each label is offered candidate slots, either side
of its mark at growing vertical offsets, and a slot is only one when its *measured* text box clears the
average rules and their labels, the global series, the plot's edges and every other label. Each slot
costs its drift from the mark, growing faster than linearly, plus a price for needing a leader and a
higher one for each crossing (a leader through a label, a mark or an average, or two leaders across
each other). A greedy pass places the labels, repair passes re-place each against the rest until
nothing moves, and the cheapest of four greedy orders is kept. Widths come from `TextPath`, never from
a character count.

That is deliberately not a table of hand-tuned offsets. The historical half of this chart never
changes, but the global series gains a year annually, and a search re-solves around it where fixed
offsets would silently start colliding. The ladder of offsets is derived from each label's own height
too: rungs finer than the block is tall only offer the search slots that cannot clear.

Two defects in that search are worth not reintroducing, because neither shows up as an error - the
search simply returns a worse answer:

- **A label was blocked by its own mark.** The gap a label sits at is smaller than the clearance the
  mark reserves, so the slot level with the mark - the one the ladder tries first, and the only one
  needing no leader - was rejected for all 21. Every label is now tested against every box except its
  own mark's.
- **A stale reserve fenced off the empty band.** The global series' label column was reserved to the
  *left* of the series, from before those labels moved to its right. It protected space nothing
  occupies and blocked the band between the pre-modern cluster and the modern line, which is the room
  the lowest labels need.

With both fixed, the cost search in place, the period bars drawn and only the four repeated societies
carrying their period, all 21 place at a median 1.0 percentage points from their marks and a worst
case of 5.3, with 8 leaders and 1 crossing; on mobile the eight labelled societies place at a median
3.5 and a worst case of 10.1, with 6 leaders and no crossing. A label sits at either end of its bar, or beside the dot
just above or below the bar. Three rules keep a label from being read as a neighbour's: a leader
always points at the dot, never at a bar end, since bars meet and overlap in the 1600-1900 cluster
(France 1600-1700 and Imperial China are both 45%); a leader keeps the layout's leader clearance clear of
every other society's dot, except one already that close to its own (China and Italy share a point); and
a label may not start beside another society's dot or bar end, nor sit on one row with another label
without a clear gap. The step logs the numbers on each run. Stacking the period onto a second line
was tried and needed 19.1 at worst, stranding four labels in the empty band.

Figma
-----
Written here rather than handed over in chat, because a link given once is gone by the next session
and "where in Figma is this?" then means searching a ~200-page file by eye.

**Where.** File `Charts (2026)`, key `s6Sv60bakebRRW2TxsMQbF`. Page
`20260827 The long-run history of child mortality (Pablo A)` (`26888:5`), first placed 2026-08-27 and
dated by that. The frame was rebuilt on 2026-12-11 from a clone of `Static Chart Template_Vertical`
(`5332:93`, 850x1095), after the design team re-spaced the templates.

| Frame | Node | What |
|---|---|---|
| `original published image — Youth-mortality-rates-over-last-two-millennia-updated-to-2022.png (2024)` | `28794:553` | the image readers see today, leftmost |
| `long-run-history-child-mortality — step render (reference)` | `33065:283` | this step's PNG |
| `long-run-history-child-mortality` | `33065:290` | the frame: https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33065-290 |
| `long-run-history-child-mortality-mobile — step render (reference)` | `33130:240` | the mobile PNG |
| `long-run-history-child-mortality-mobile` | `33131:14` | the mobile frame, from `Static Chart Template_Mobile (example 2)` (`24590:32`, 540x824): https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=33131-14 |

**The node ids are a convenience and go stale; the frame name is the durable join.** It is the same
kebab-case slug the website exports the PNG by, so it is the one string shared by the layer panel, the
exported filename and this file.

**How to rebuild it**, with `/owid-staff:create-figma-chart`'s driver (`figma_step.py`, in a run
directory under `ai/`):

1. `figma_step.py local-svg --run <dir> --svg <this step's SVG> --png <its PNG> --format "static
   vertical" --slug long-run-history-child-mortality --page-name "<the page name>"`. The stage is a
   sketch's, so it adds ` [sketch]` to the page name and `--sketch` to the frame: set `pageName` in the
   run's `state.json` back to the page name above, so `build_page.js` builds on the existing page
   rather than making one. In `texts.json`, give `authors` as `["Max Roser", "Pablo Arriagada"]` (the template's phrasing,
   `by the authors`, fits the slot beside the tagline).
2. `upload_assets` with the count the stage names and `currentPageId` `26888:5`, then
   `local-svg --run <dir> --uploads-file <the URLs> --config restyle_static_import.js:families='<F>'`,
   and send the call it prints. `<F>` is one family: base `#c44e52` (this step's accent), style
   `Default Palette/Coral` (key `e9f3a0fed2eeeae607b6aaf75f79806830fcda78`), members at weight 0:
   `World`, `World-start`, `World-end`, `historical-societies`, `mean_rule`, `hunter-gatherer-mean`,
   `highest-country`, `lowest-country`, `countries-latest`, `hunter-gatherer-mean-1`,
   `hunter-gatherer-mean-2`, `hunter-gatherer-mean-3`, `historical-mean-1`, `historical-mean-2`,
   `World-start-1`, `World-start-2`, `World-end-1`, `World-end-2`. Every other text takes the house body style,
   `Text/Gray 80` (key `5a7394f8beea1df86bd3ad44cd77182c6625f525`), without being named.
3. A later re-import (`reimport --frame <name> --svg <the SVG>`) sets `inheritStyles: true`, which
   refuses this chart: `#c44e52` is a stroke on both the average rule and the dots, bound two ways. Send
   its call with `inheritStyles` set to `false`, so the families above style the import from scratch.
4. **After every import, close each repeated society's run gap.** The two runs of a label are laid
   out in matplotlib's face, so in Lato the gap between them comes back anywhere from -4px to +10px.
   For each `label__<slug>-1` / `-2` pair, put the period one Lato space (3px at 13px) right of the
   name and rate when the label is left-aligned, or the name and rate one space left of the period when
   it is right-aligned, so the edge against the mark stays put. While there, set each `-2` run's fill
   to `#707070`, the lighter gray the step draws the period in, in case the restyle moved it.
5. **After every import, redraw the bridge's dots as Figma ellipses.** The import brings them in with
   their opacity in the paint and no style. Replace the `annotation__connector-historical-to-global`
   group with one of the same name holding 3px ellipses 6px apart along the same span, each filled
   with `Default Palette/Coral` (bound) and its node opacity rising linearly to 0.5 at the 1950 end. A
   single vector with a gradient stroke and a `[0, 6]` round-capped dash pattern was tried and does
   not work: Figma draws it as dashes, not dots.
6. **After every import, fade the period bars and the latest year's country range.** The family above
   matches `range__historical-societies` and `range__countries-latest` by their suffixes and paints
   them Coral at full strength. Keep the binding and set each bar vector's node opacity to 0.3, as the
   step draws them.
7. The gate: `finalize --frame <name>`, `finalize --record '<its record>'`,
   `gate --format <name> --render`, then `finalize --rename` for the bare slug.
8. **The mobile frame** is a second run directory, built the same way from `<short_name>_mobile.svg`
   with `--format "static mobile 2"` and `--slug long-run-history-child-mortality-mobile`; set its
   `state.json` `pageName` and frame name back to the bare ones as in step 1. Two things differ after
   its import, besides steps 4-6: the one-line lowest-rate label (`annotation__lowest-country`, no
   line suffix) shares its suffix with the lowest country's dot, so the accent family paints it Coral -
   rebind its fill to `Text/Gray 80`; and the reference PNG lands at the page's origin, on the desktop
   one - move it left of the mobile frame. Keep the script carriers on the page (send the build call
   with its cleanup list emptied); they serve both frames.

**Expected gate result**, so the next run can tell a regression from the known state:
`diff_against_template.js` reports the frame matches `5332:93` (the subtitle's logo crop and the
license's bold runs accepted), and the header's bottom is **64** (`12 + 29 + 4 + 19`).
`verify_page.js` fails two rows, both accepted:

- `text-floor`: the tagline and license at 11px. That is the template's own footer size, untouched.
- `annotation-overlap`: a leader flagged against a dot. Leaders point at their own dot and the step
  keeps them 10px clear of any other, so check the flag by measuring: the last rebuild flagged Nasca's
  leader, which starts 3.2px clear of its own dot (LEADER_START_PX) with the next dot 22px from it, a
  false positive of the row's box sampling. China and Italy 1700–1800 also share one mark (1750, 40%),
  so either one's leader necessarily starts on the other's dot.

And reviews three: the page census, the gray text left unbound, and the Coral labels at 4.38:1 on the
cream background, which is the palette's own colour.

On the mobile frame, `diff_against_template.js` reports the same license bold runs (under `footer[1]`,
which the desktop declaration does not name), and `verify_page.js` fails `annotation-overlap` (Nasca,
as above) and `series-named`: the global line is labelled "Global rate in ...", which the row does not
read as naming `World`. The desktop frame passes that row only because its tagline contains "World".

**One thing that does not apply here but is worth not re-deriving.** Figma fits a whole number of dash
repetitions into each *segment* of a path, so a dashed line's rendered dash follows its vertex spacing
rather than the pattern asked for. This chart's gridlines are two-vertex spans of 589pt - one segment
each, far above the ~50px where it starts to matter - so they render as specified and need no
resampling. A dashed line that followed a *curve* here would.
"""

import math

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import seaborn as sns
from matplotlib.collections import LineCollection
from matplotlib.font_manager import FontProperties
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

paths = PathFinder(__file__)

# The Figma handoff contract - editable text, deterministic ids - lives in etl.viz.static rather than
# being restated here. Called at import, because svg.hashsalt is read when a figure is built.
apply_svg_rcparams()

TITLE = "The long-run history of child mortality"

# One line, so the header has the template's shape under a one-line title. Volk and Atkinson define the
# rate at approximate sexual maturity, age 15, for every human society they pool, so the age is
# approximate but does not vary between the plotted studies.
SUBTITLE = "Share of children who died before the end of puberty, at around age 15."

# Credited as the author of the visualization on the license line. The data is updated and the design
# broadly preserved, so the original author is credited alongside whoever refreshed it.
AUTHOR = "Max Roser and Pablo Arriagada"

TAGLINE = "OurWorldinData.org — Research and data to make progress against the world’s largest problems."

# Source abbreviations written out for the footer, as the citation renders them (name, space, bracket).
# Only the ones a reader of the chart would not recognise: "UN WPP" and "UN IGME" stay as they are.
SOURCE_NAME_EXPANSIONS = {"HMD (": "Human Mortality Database ("}

# Axis treatment copied from grapher so the static chart reads like our interactive ones. The axis
# line, tick marks and tick-label colour come from etl.viz.static, which every static viz shares; the
# gridlines are GRID_LINE_DASH_PATTERN and TICK_COLOR in
# packages/@ourworldindata/grapher/src/axis/AxisViews.tsx.
GRID_COLOR = "#ddd"
GRID_DASHES = (0, (4, 4))
GRID_LINEWIDTH = 1.0
TEXT_COLOR = TICK_LABEL_COLOR
MUTED_COLOR = "#777777"

# Gridline spacing on the value axis, in percentage points. The limits are snapped out to whole steps
# of this so the outermost gridlines land on the plot's edges, as grapher's domain does.
RATE_STEP = 10

# Where the undated hunter-gatherer average sits, in years before the earliest dated society. A layout
# choice: far enough left of the dated points to read as separate from them, close enough that the two
# levels can still be compared. How much axis is left beyond it is derived from its label's width.
HUNTER_GATHERER_LEAD_YEARS = 700

# Half-width of the two average rules, in years, so each reads as a level rather than a point.
HUNTER_GATHERER_RULE_HALF_WIDTH = 110

# The round ticks between the axis' two ends. The ends themselves come from the data, as grapher adds
# them: the axis opens on the first year any dated society's period starts (400 BCE, where the
# Mallorca and Nasca periods begin) and closes on the global series' last year. The x range still runs
# past both ends, which grapher's never does: the plot carries the undated hunter-gatherer average to
# the left of the axis, and to the right a margin for the labels of the 1600-1900 cluster and the
# global series. Neither is part of the time axis, so its line stops at the end ticks.
#
# **There is no tick at 0, because there is no year 0** - the calendar runs 1 BCE straight into 1 CE,
# so 0 on this scale is the boundary between them rather than a year to label. The published chart
# labelled it "0".
YEAR_TICKS = [500, 1000, 1500]
# At 540 wide, 15px tick labels at 500 and 1500 run into their neighbours, so mobile keeps one.
MOBILE_YEAR_TICKS = [1000]

# The two frames, desktop and mobile, drawn by the same code: each layout carries everything that
# differs between them. `run()` activates one at a time (see `_activate`), and every helper reads the
# active one through LAYOUT, so the drawing code never branches on which frame it is in except where a
# layout key says so.
DESKTOP = {
    "name": "desktop",
    # Which static-chart template this is laid out against. `export_frame` validates the figure against
    # it on the way out, so a figsize typo cannot ship.
    "template": "vertical",
    # "Static Chart Template_Vertical", node 5332:93, re-read from the file on 2026-08-18 and matching
    # TEMPLATES.md exactly. Everything is in template pixels, y measured from the top edge as Figma
    # reports it.
    #
    # The header and footer are auto-layout blocks, so almost none of the template's own y values are
    # constants: the header grows down from the title and the footer up from the frame's bottom margin.
    # What is fixed is the rhythm - see `derive_header` - and these are its inputs.
    # From etl.viz.static rather than repeated here, so the frame this is laid out against and the one
    # `export_frame` validates against cannot drift apart.
    "size": (TEMPLATES["vertical"].width_px, TEMPLATES["vertical"].height_px),
    "margin": 16,
    # The header block's own top edge. It carries no inner padding, so the title's ink starts here.
    # Re-measured after the design team re-spaced the templates (TEMPLATES.md, 2026-11-11): the header
    # moved up from 16 to 12 and the title-subtitle gap closed from 6 to 4.
    "origin_y": 12.0,
    # The header is a flat auto-layout of [title, subtitle] and the logo is its SIBLING, so the logo
    # contributes nothing to the header's height and the band moves with the text alone. It was not
    # always so: until the design team flattened it (between 2026-08-18 and 2026-08-20) the logo sat
    # inside the title row and, below its own 41.26px height, set that row - which cost a one-line
    # title 12.5px of dead space above the subtitle. Verified against the live frame on 2026-08-27
    # via `create-figma-chart/scripts/verify_templates.js`, which returned no drift on any template.
    "title_line_px": 29.0,
    "subtitle_line_px": 19.0,
    "note_line_px": 14.0,
    "title_subtitle_gap_px": 4.0,
    # Under a one-line title the subtitle starts level with the logo's bottom edge, so the frame crops
    # its box to end 24px left of the logo (x=771): 731px rather than the 818px content width. The
    # subtitle is wrapped there, or it can come out a line shorter here than in the frame.
    "logo_x": 771.0,
    # The width the template gives its title node, narrower than the 818px content box: that is what
    # keeps the title clear of the logo beside it, so the title is wrapped and measured against it.
    "title_node_width_px": 737.84,
    "subtitle_logo_clearance_px": 24.0,
    # The Note's ink bottom. The footer's rows are pinned to the frame's bottom margin, so the source
    # and tagline rows do not move when the Note reflows - only the Note's own top edge does, upwards,
    # eating the chart's height.
    "note_ink_bottom_y": 1043.81,
    "source_y": 1047.81,
    "footer_y": 1065.81,
    # Font sizes as template pixels, measured off the live templates on 2026-08-17. Drawn at the
    # template's own sizes rather than at sizes that merely look right: the band is derived for the
    # frame, so a step whose subtitle is a size smaller ends higher than the frame's and shows a hole
    # the frame does not have.
    "title_font_px": 25,
    "subtitle_font_px": 16,
    "note_font_px": 12,
    "source_font_px": 12,
    "tagline_font_px": 11,
    # In-plot type: the tick labels, the axis label and the four labels beside the global series.
    # 14px, grapher's own download size for tick labels on an 850-wide frame, and the M rung of the
    # annotation ladder below - `verify_static_viz.py` fails any other tick-label size.
    "body_fontsize": 14 * 0.72,
    # Each society's label is two ranked lines: who and how many, then when, a step smaller. Sizes are
    # template pixels on the annotation ladder (XL 16 / L 15 / M 14 / S 13 / XS 12), and the smaller of
    # the two sits on the 12px floor rather than under it - the single-line label this replaced ran at
    # 11.1px, below the floor for in-plot text.
    "label_font_px": 13,
    "label_period_font_px": 12,
    # Reserved below the plot for the tick marks, the tick labels and the bold axis label.
    "x_label_space": 46,
    # The footer: the Note row, then the source row, then the tagline and license sharing one row.
    "footer": "shared-row",
    "note": True,
    "year_ticks": YEAR_TICKS,
    # Every society carries its own label.
    "group_from_year": None,
    # The BCE/CE labels sit right above the axis.
    "era_labels_at": "bottom",
    # How many of the countries tied at the lowest rate the label names, and on how many lines.
    "lowest_named": 4,
    "lowest_one_line": False,
    # The label search's distances, in template px, and what a crossing costs: how close a leader may
    # pass another society's dot, and how close a label's start may come to another society's dot or
    # bar end before a reader could take it for that society's label.
    "leader_dot_clearance_px": 10,
    "misread_distance_px": 16,
    # A crossing - a leader through another label, or two leaders across each other - is what makes a
    # dense cluster read as a tangle, so one costs more than a leader does.
    "crossing_cost": 12.0,
}

MOBILE = {
    **DESKTOP,
    # "Static Chart Template_Mobile (example 2)", node 24590:32, 540x824: the tall mobile, since the
    # chart is a tall one on desktop too (TEMPLATES.md). Same header rhythm as desktop.
    "name": "mobile",
    "template": "mobile",
    "size": (TEMPLATES["mobile"].width_px, TEMPLATES["mobile"].height_px),
    "logo_x": 460.0,
    "title_node_width_px": 428.0,
    # Grapher's own download size for tick labels on a 540-wide frame is 15px, and the labels beside the
    # global series share it.
    "body_fontsize": 15 * 0.72,
    "year_ticks": MOBILE_YEAR_TICKS,
    # The mobile footer has no Note row and no tagline: the source and the license stack, each on its
    # own full-width row at 14px, pinned to the frame's bottom margin. Rows are 21px apart for one line
    # each, which is a 17px line and a 4px gap.
    "footer": "stacked",
    "source_font_px": 14,
    "license_y": 791.0,
    "footer_line_px": 17.0,
    "footer_gap_px": 4.0,
    # The Note says where the global series changes source, and the step between the two at 1990 is
    # under 2px at this size, so it has nothing left to explain here. The source row still names both.
    "note": False,
    # At 508px the 1600-1900 cluster is about 30px wide, with 13 dots in it: too dense for one label
    # each, so they share one, with a bracket, and every earlier society keeps its own.
    "group_from_year": 1600,
    # Under the global series is where the one-line lowest-rate label has to go, so the BCE/CE labels
    # move to the top of the plot, which is empty at the turn of the era.
    "era_labels_at": "top",
    # One line: two would reach up to the global series above the mark. Three names fit on it.
    "lowest_named": 3,
    "lowest_one_line": True,
    # The eight labelled societies sit within 15 percentage points of each other, four of them on or
    # next to the average rule: looser distances let their labels stay above and beside their dots, and
    # a dearer crossing keeps every leader out of every other label, at the price of one long leader
    # (Teotihuacan 300-550 CE, which takes the free space above Teotihuacan 550-700 CE).
    "leader_dot_clearance_px": 8,
    "misread_distance_px": 10,
    "crossing_cost": 60.0,
}

LAYOUTS = (DESKTOP, MOBILE)

# The active layout. Set by `_activate`, read by every helper.
LAYOUT = DESKTOP

# Inset at each end of the band between the subtitle's ink and the footer's. The design team asks for
# 12-16 px; 14 is the middle. Both edges are ink, not frame - insetting from the footer frame's own y
# would inset twice and leave a visibly loose bottom.
BAND_INSET = 14

# The two calibration points for the header rhythm on this frame, as
# (title_lines, subtitle_lines) -> band_top. The first is the template's own placeholder, measured at
# headerBottom 112; the second is what a one-line title and subtitle reflow it to.
HEADER_CALIBRATION = {(2, 2): 112.0, (1, 1): 64.0}

# A subtitle whose last line is shorter than this share of the slot reads as a widow, so words move
# down from the lines above until it is not.
SUBTITLE_MIN_LAST_LINE = 0.4

# A template pixel in points: the figure is 100 template px per inch and there are 72 points to the
# inch. Used to convert the template's geometry for text measurement, which matplotlib does in points.
POINTS_PER_PIXEL = 0.72


# How far a label sits from the mark it names, in template pixels, and the clearance kept between two
# labels. Small, because adjacency is what removes the need for a leader line.
LABEL_GAP_PX = 4
LABEL_PADDING_PX = 1.5

# Clearance kept around each data mark, in template pixels, so a label placed beside its own mark does
# not run over a neighbour's.
MARKER_CLEARANCE_PX = 3

# Line spacing for in-plot text, as a multiple of the font size. Used both to space the lines of a
# multi-line label and to give a single-line label's reservation box its height.
LINE_SPACING = 1.3

# The bridge from the historical average to the 1950 global rate: its opacity where it meets the
# modern series; the share of its length that stays fully transparent before it fades in; its dots'
# diameter and spacing, and how far it stops short of the 1950 dot, in template px. And what a label pays, in percentage points of drift, for sitting on it:
# a price rather than a ban, since a faded line behind a label is legal where a data mark is not.
BRIDGE_OPACITY = 0.5
BRIDGE_FADE_START = 0.45
BRIDGE_VISIBLE_OPACITY = 0.1
BRIDGE_DOT_PX = 3
BRIDGE_DOT_SPACING_PX = 6
BRIDGE_CLEARANCE_PX = 6
FADED_CROSSING_COST = 12.0
# How far past its usual slot a label may start to clear a faded line, in template px.
MAX_SHIFT_PAST_FADED_PX = 32

# Each society's period, drawn as a bar at its rate: its weight in template px and its opacity.
PERIOD_BAR_PX = 2
PERIOD_BAR_OPACITY = 0.3
# The gray of the period a repeated society's label adds: the bar shows the span, so the years are
# secondary. #707070 is as light as the gray goes and still clears 4.5:1 on the template's cream.
PERIOD_COLOR = "#707070"

# How far from its dot's centre a leader starts, in template px: the dot's radius (1.8px) plus a clear
# gap, so the leader never touches the dot it points at, at any angle.
LEADER_START_PX = 5

# How much wider the template's title face sets this title than the face the step measures in: 441px
# in the frame against 410px here. The step wraps against the title node's width divided by this, so it
# breaks the title where the frame will.
TITLE_FACE_WIDTH_RATIO = 1.08

# The least gap between two labels on one row, in template px.
LABEL_ROW_GAP_PX = 16

# The group label for the societies at and after LAYOUT["group_from_year"]: a bracket this far right of
# their last mark or bar, with ticks this long pointing back at them, in template px.
GROUP_BRACKET_GAP_PX = 6
GROUP_TICK_PX = 4

# The four annotations that carry the chart's story, set in bold: the two averages and the global rate
# at both ends of its series. Everything else stays regular, so the bold ones read first.
BOLD_LABELS = {
    "annotation__hunter-gatherer-mean",
    "annotation__historical-mean",
    "label__World-start",
    "label__World-end",
}

# How far the lowest-rate label keeps below the global series it sits under, and above the year axis
# it sits on, in template px. The axis gap is the Figma gate's label-axis clearance, with room for
# Lato's taller line box.
LOWEST_LABEL_CLEARANCE_PX = 6
LOWEST_LABEL_AXIS_CLEARANCE_PX = 8
LOWEST_GID = "annotation__lowest-country"

# How far the BCE/CE rule stops short of a label or a mark it would cross, in template px.
ERA_RULE_CLEARANCE_PX = 3

# How far an average's label sits below its rule, in percentage points.
AVERAGE_LABEL_DROP = 1.4

# How far a label may sit from its mark, in percentage points, before it gets a hairline joining the
# two. Set just above the smallest candidate offset, so a label nudged one slot is still read by
# adjacency and only a genuinely displaced one is drawn a line.
LEADER_THRESHOLD = 1.4

# Candidate vertical offsets for a label, as multiples of its own height: level with its mark first,
# then alternating above and below. Derived rather than listed, because the useful step is a property
# of the label. A quarter of a block per rung lets the search hold a label as close to its mark as its
# neighbours allow, which is what keeps the labels tight; forty rungs, ten blocks either way, is room
# enough for the 1600-1900 cluster, eleven marks inside 16 percentage points.
LABEL_OFFSET_STEP = 0.25
LABEL_OFFSET_RUNGS = 40

# What the label search pays, in percentage points of drift, for a label that needs a leader at all,
# and for setting a label to the left of its mark rather than reading on from it. A leader costs more
# than a few points of drift, so the search prefers nudging a label a little over drawing a line.
LEADER_COST = 3.0
SIDE_COST = 0.2
# The drift, in percentage points, at which a label's distance from its mark costs twice its length.
DRIFT_SCALE = 4.0

# How many times the search re-places every label against the others before settling.
REPAIR_PASSES = 6


def run() -> None:
    """Load data, render and save the chart."""
    ds = paths.load_dataset("child_mortality_in_the_past")
    tb_historical = ds.read("historical_societies")
    tb_hunter_gatherer = ds.read("hunter_gatherer_societies")
    tb_global = ds.read("global_child_mortality")
    tb_extremes = ds.read("country_extremes")
    tb_summary = ds.read("summary")

    paths.log.info(
        f"{len(tb_historical)} historical societies averaging "
        f"{float(tb_summary['historical_mean'].iloc[0]):.2f}%, "
        f"{int(tb_summary['hunter_gatherer_societies'].iloc[0])} hunter-gatherer societies averaging "
        f"{float(tb_summary['hunter_gatherer_mean_published'].iloc[0]):.1f}% as published, "
        f"global series {int(tb_global['year'].min())}-{int(tb_global['year'].max())}"
    )

    # Keyed on attribution_short rather than producer: UN IGME's under-fifteen series combines two of
    # its own releases whose producer strings differ, and grouping by producer cites them as two
    # separate sources. The short forms also keep a five-source footer to one line.
    citation = expand_opaque_source_names(
        source_citation(
            tb_historical["share_dying_before_15"], tb_global["share_dying_before_15"], key="attribution_short"
        )
    )
    paths.log.info(f"Source citation: {citation}")

    # The desktop frame and its mobile pair, from the same data and the same drawing code.
    for layout in LAYOUTS:
        _activate(layout)
        fig = create_visualization(tb_historical, tb_hunter_gatherer, tb_global, tb_extremes, tb_summary, citation)
        # export_frame owns the save discipline: the clip sweep, the opaque PNG, the transparent SVG,
        # and the check that the figure still matches the template it was laid out against.
        stem = paths.short_name if layout is DESKTOP else f"{paths.short_name}_{layout['name']}"
        export_frame(paths, fig, stem, template=layout["template"])
        plt.close(fig)


def _activate(layout: dict) -> None:
    """Make `layout` the one every helper reads.

    A module global rather than a parameter, because the layout reaches some forty call sites, most of
    them several helpers deep; threading it through every signature would bury the drawing code.
    """
    global LAYOUT
    LAYOUT = layout


def expand_opaque_source_names(citation: str) -> str:
    """Write out the source abbreviations a reader would not recognise.

    Keying the citation on `attribution_short` is what collapses UN IGME's two releases into one entry,
    and it gives the right short form for the UN products - but for the Human Mortality Database it
    gives an acronym that means nothing to a reader of the finished chart, where the producer's own
    name is both readable and short. The trailing bracket is part of the match so it can only hit a
    citation entry, never an acronym inside some other name.
    """
    for short, full in SOURCE_NAME_EXPANSIONS.items():
        # A replace that matches nothing returns the string unchanged and reports success, which would
        # ship the acronym while this function looked like it had run.
        assert short in citation, (
            f"Expected {short!r} in the citation so it could be written out, but got: {citation!r}. "
            "Either the origin's attribution_short changed or this expansion is no longer needed."
        )
        citation = citation.replace(short, full)
    return citation


def build_note(tb_global: Table) -> str:
    """Compose the Note row: where the global series changes source.

    The source row lists both, so the Note says which years each covers. The two disagree by about
    0.2 percentage points in 1990, the year both estimate (garden's `global_splice_difference`), which
    is a step too small to see on the chart, so the Note does not quote it.
    """
    spans = {
        str(name): (int(group["year"].min()), int(group["year"].max()))
        for name, group in tb_global.groupby("data_source", observed=True)
    }
    # Named with the years each covers. The Note is one line, so no range can wrap at its dash.
    assert len(spans) == 2, f"Expected the global series to join two sources, found {sorted(spans)}"
    (earlier, (earlier_start, earlier_end)), (later, (later_start, later_end)) = sorted(
        spans.items(), key=lambda item: item[1]
    )
    return (
        f"Note: The global series joins {earlier} ({earlier_start}–{earlier_end}) "
        f"with {later} ({later_start}–{later_end})."
    )


def create_visualization(
    tb_historical: Table,
    tb_hunter_gatherer: Table,
    tb_global: Table,
    tb_extremes: Table,
    tb_summary: Table,
    source_citation: str,
) -> plt.Figure:
    """Build the chart."""
    sns.set_style("ticks")
    sns.set_palette("deep")
    palette = sns.color_palette("deep")
    # Position 3 is the palette's red. Referenced by position rather than as a hex so the chart moves
    # with the shared palette.
    accent = palette[3]

    width_px, height_px = LAYOUT["size"]
    margin_px = LAYOUT["margin"]
    label_fontsize = _points(LAYOUT["label_font_px"])

    def fx(x_px: float) -> float:
        """Template x, in pixels from the left edge, as a figure fraction."""
        return x_px / width_px

    def fy(y_px: float) -> float:
        """Template y, in pixels from the *top* edge as Figma reports it, as a figure fraction."""
        return 1 - y_px / height_px

    fig, ax = plt.subplots(figsize=(width_px / PIXELS_PER_INCH, height_px / PIXELS_PER_INCH))
    # Opaque for the PNG a human reviews; dropped at save time for the SVG (see run()).
    fig.patch.set_facecolor("white")

    # --- header and footer: the template's own slots, at the template's own sizes ---
    assert_header_rhythm()

    # The title wraps at its own node's width, not the content width, and allowing for the template's
    # wider serif: on mobile that is what takes it to two lines, as the frame does.
    title = "\n".join(
        _balanced_wrap(TITLE, LAYOUT["title_node_width_px"] / TITLE_FACE_WIDTH_RATIO, _points(LAYOUT["title_font_px"]))
    )
    subtitle = wrap_subtitle(SUBTITLE, subtitle_slot_px(_lines(title)), _points(LAYOUT["subtitle_font_px"]))
    assert_title_clears_logo(title)

    subtitle_y, band_top_px = derive_header(_lines(title), _lines(subtitle))

    fig.text(
        fx(margin_px),
        fy(LAYOUT["origin_y"]),
        title,
        ha="left",
        va="top",
        fontsize=_points(LAYOUT["title_font_px"]),
        color="#111111",
        gid="title",
    )
    fig.text(
        fx(margin_px),
        fy(subtitle_y),
        subtitle,
        ha="left",
        va="top",
        fontsize=_points(LAYOUT["subtitle_font_px"]),
        color="#555555",
        gid="subtitle",
    )
    footer_top_px = draw_footer(fig, fx, fy, tb_global, source_citation)

    # --- plot band: inset at both ends from ink, not from the footer frame's edge ---
    chart_top_px = band_top_px + BAND_INSET
    chart_bottom_px = footer_top_px - BAND_INSET

    fig.subplots_adjust(
        left=fx(margin_px),
        right=fx(width_px - margin_px),
        top=fy(chart_top_px),
        bottom=fy(chart_bottom_px - LAYOUT["x_label_space"]),
    )

    # --- axis limits and ticks ---
    latest_year = int(tb_global["year"].max())
    earliest_mid = float(tb_historical["period_mid"].min())
    hunter_gatherer_x = earliest_mid - HUNTER_GATHERER_LEAD_YEARS

    # The hunter-gatherer label is centred under its marker, so the axis has to start far enough left
    # to hold half of it. Measured, because the label carries a count from the data and a wording
    # change would silently push it off the frame.
    hunter_gatherer_label = uniform_lines(build_hunter_gatherer_label(tb_summary), label_fontsize)
    hunter_gatherer_half_px = block_width_px(hunter_gatherer_label, _weight("annotation__hunter-gatherer-mean")) / 2

    highest_rate = float(
        max(tb_historical["share_dying_before_15"].max(), tb_hunter_gatherer["share_dying_before_15"].max())
    )
    rate_ticks = np.arange(0, np.ceil(highest_rate / RATE_STEP) * RATE_STEP + 1, RATE_STEP)

    # Margins in pixels at both ends of the axis: on the left, half the hunter-gatherer label; on the
    # right, the widest of the labels that hang off the global series on its right. The lowest-rate
    # label sits left of its mark, under the series, so it costs the margin nothing. The society labels
    # are not counted: the placement search only takes slots inside the plot, so the 1600-1900 cluster's
    # labels go left of their marks when the margin is too narrow for them, and the dated axis keeps
    # the width.
    plot_width_px = width_px - 2 * margin_px
    lead_px = hunter_gatherer_half_px + LABEL_GAP_PX
    trail_px = (
        max(
            *(
                _measure_px(line, LAYOUT["body_fontsize"], _weight(gid))
                for gid, _, text, _ in build_modern_labels(tb_global, tb_extremes, tb_summary, accent)
                if gid != LOWEST_GID
                for line in text.split("\n")
            ),
            # The group label, where the layout groups the late societies, hangs in the same margin. Its
            # bracket stands left of the last year, so its width alone is a safe bound.
            *(
                _measure_px(line, label_fontsize)
                for line in (group_label(tb_historical).split("\n") if LAYOUT["group_from_year"] else [])
            ),
        )
        + 2 * LABEL_GAP_PX
    )
    # Both margins are in pixels but cost years, and how many years a pixel is worth depends on the
    # range the margins are part of. Solving the two together: the span from the hunter-gatherer marker
    # to the last year has to fit in whatever width the margins leave.
    content_px = plot_width_px - lead_px - trail_px
    assert content_px > plot_width_px / 2, (
        f"Labels want {lead_px:.0f}px on the left and {trail_px:.0f}px on the right of a {plot_width_px:.0f}px plot, "
        f"leaving only {content_px:.0f}px for the data itself. Shorten the longest labels or drop the label size."
    )
    years_per_px = (latest_year - hunter_gatherer_x) / content_px

    ax.set_xlim(hunter_gatherer_x - lead_px * years_per_px, latest_year + trail_px * years_per_px)
    ax.set_ylim(rate_ticks[0], rate_ticks[-1])
    ax.set_yticks(rate_ticks)
    ax.set_axisbelow(True)
    ax.yaxis.grid(True, color=GRID_COLOR, linewidth=GRID_LINEWIDTH, linestyle=GRID_DASHES)
    ax.xaxis.grid(False)

    # The baseline already draws a solid line at the lowest tick, so its gridline would be a dashed
    # lighter stroke laid over the top of it.
    ax.yaxis.get_gridlines()[0].set_visible(False)
    # The value axis carries no labels; every mark is labelled with its own rate instead.
    ax.tick_params(axis="y", length=0, labelleft=False)
    first_year = int(tb_historical["period_start"].min())
    ticks = LAYOUT["year_ticks"]
    assert first_year < ticks[0], f"The data now starts in {first_year}, after the first round tick"
    style_dated_axis(ax, [first_year, *ticks, latest_year])
    ax.set_xlabel("Year", fontsize=LAYOUT["body_fontsize"], color=TEXT_COLOR, fontweight="bold", labelpad=8)
    era_box = draw_era_boundary(ax)

    # --- the global series ---
    draw_global_series(ax, tb_global, tb_extremes, tb_summary, accent, LAYOUT["body_fontsize"])
    assert_modern_labels_fit(ax, tb_global, tb_extremes, tb_summary, accent)

    # --- the two averages ---
    historical_mean = float(tb_summary["historical_mean"].iloc[0])
    hunter_gatherer_mean = float(tb_summary["hunter_gatherer_mean_published"].iloc[0])
    rule_span = (float(tb_historical["period_mid"].min()), float(tb_historical["period_mid"].max()))

    ax.plot(
        rule_span,
        [historical_mean, historical_mean],
        color=accent,
        linewidth=2.0,
        solid_capstyle="butt",
        zorder=4,
        gid="historical__mean_rule",
    )
    ax.plot(
        [hunter_gatherer_x - HUNTER_GATHERER_RULE_HALF_WIDTH, hunter_gatherer_x + HUNTER_GATHERER_RULE_HALF_WIDTH],
        [hunter_gatherer_mean, hunter_gatherer_mean],
        color=accent,
        linewidth=2.0,
        solid_capstyle="butt",
        zorder=4,
        gid="hunter_gatherer__mean_rule",
    )
    ax.plot(
        [hunter_gatherer_x],
        [hunter_gatherer_mean],
        marker="o",
        markersize=4,
        color=accent,
        zorder=5,
        gid="dot__hunter-gatherer-mean",
    )

    # --- the 21 dated societies, their periods, and their labels ---
    bars = draw_period_ranges(ax, tb_historical, accent)
    ax.plot(
        tb_historical["period_mid"].to_numpy(),
        tb_historical["share_dying_before_15"].to_numpy(),
        linestyle="none",
        marker="o",
        markersize=2.6,
        color=accent,
        zorder=6,
        gid="dot__historical-societies",
    )

    # --- the bridge from the historical average down to the first global estimate ---
    bridge = draw_bridge(ax, tb_global, rule_span, historical_mean, accent)

    reserved, own_marks, text_boxes = reserve_drawn_areas(
        ax,
        tb_historical,
        tb_global,
        rule_span,
        historical_mean,
        hunter_gatherer_x,
        hunter_gatherer_mean,
        hunter_gatherer_label,
    )
    reserved.append(era_box)
    text_boxes.append(era_box)
    # Where the layout groups the late societies, only the earlier ones are labelled one by one; the
    # group's own label is kept clear of them.
    grouped = LAYOUT["group_from_year"] is not None
    if grouped:
        group = tb_historical[tb_historical["period_mid"] >= LAYOUT["group_from_year"]]
        reserved.append(group_label_box(ax, group))
        text_boxes.append(reserved[-1])
        labelled = tb_historical[tb_historical["period_mid"] < LAYOUT["group_from_year"]]
    else:
        labelled = tb_historical
    placements, unplaced = place_labels(
        ax, labelled, reserved, own_marks, segments=[bridge], bars=bars, text_boxes=text_boxes
    )
    assert not unplaced, (
        "No clear slot was found for these labels, so they would sit on top of something: "
        f"{unplaced}. Widen the plot, shrink the label size, or add rungs to LABEL_OFFSET_RUNGS."
    )
    placements = drop_repeated_qualifiers(ax, placements)
    for (society, period), (runs, x, y, horizontal_alignment, mark_x, mark_y) in placements.items():
        slug = _slug(f"{society} {period}")
        # A label pushed clear of its neighbours can end up a few percentage points from the mark it
        # names, and with 21 marks in one band the reader then cannot tell which is which. Where that
        # happens, a hairline joins the two; where the label sits level with its mark, adjacency does
        # the work and no line is drawn.
        if abs(y - mark_y) > LEADER_THRESHOLD:
            # The leader starts just off the mark rather than at its centre, so it never draws over the dot.
            start_x, start_y = _step_toward(ax, (mark_x, mark_y), (x, y), LEADER_START_PX)
            ax.plot(
                [start_x, x],
                [start_y, y],
                color=GRID_COLOR,
                linewidth=0.6,
                solid_capstyle="butt",
                zorder=3,
                gid=f"annotation__leader-{slug}",
            )
        draw_run_line(
            ax,
            x,
            y,
            runs,
            align=horizontal_alignment,
            color=[TEXT_COLOR, PERIOD_COLOR],
            gid=f"label__{slug}",
        )

    if grouped:
        draw_group(ax, group)

    # --- the two average labels ---
    draw_text_block(
        ax,
        hunter_gatherer_x,
        hunter_gatherer_mean - AVERAGE_LABEL_DROP,
        hunter_gatherer_label,
        ha="center",
        va="top",
        color=accent,
        gid="annotation__hunter-gatherer-mean",
    )
    draw_text_block(
        ax,
        (rule_span[0] + rule_span[1]) / 2,
        historical_mean - AVERAGE_LABEL_DROP,
        uniform_lines(historical_mean_label(historical_mean, len(tb_historical)), label_fontsize),
        ha="center",
        va="top",
        color=accent,
        gid="annotation__historical-mean",
    )

    # --- the era rule, last, so it can stop short of everything drawn across its path ---
    draw_era_rule(ax)

    # Drop clipping everywhere so labels that sit outside the axes survive into the SVG and Figma
    # receives whole shapes rather than cropped ones.
    for artist in fig.findobj():
        artist.set_clip_on(False)

    return fig


def draw_era_boundary(ax) -> tuple[float, float, float, float]:
    """Label the turn of the era: "← BCE | CE →" either side of the boundary, right above the axis.

    There is no year 0, so the boundary is a line between 1 BCE and 1 CE rather than a tick; the line
    itself is drawn last, by `draw_era_rule`. The undated hunter-gatherer average, left of the axis,
    is outside both eras, which is why the era is marked by a line and not by shading. Returns the
    labels' box, which no society label may take.
    """
    y_low, y_high = ax.get_ylim()
    font_px = LAYOUT["label_period_font_px"]
    gap = _px_to_data_x(ax, LABEL_GAP_PX)
    inset = _px_to_data_y(ax, LINE_SPACING * font_px / 2 + LABEL_GAP_PX)
    y = y_high - inset if LAYOUT["era_labels_at"] == "top" else y_low + inset
    labels = (("← BCE", -gap, "right", "bce"), ("CE →", gap, "left", "ce"))
    for text, x, ha, era in labels:
        ax.text(
            x,
            y,
            text,
            fontsize=_points(font_px),
            color=TEXT_COLOR,
            ha=ha,
            va="center",
            zorder=7,
            gid=f"annotation__era-{era}",
        )
    half_width = _px_to_data_x(ax, max(_measure_px(text, _points(font_px)) for text, *_ in labels) + LABEL_GAP_PX)
    half_height = _px_to_data_y(ax, LINE_SPACING * font_px / 2)
    return (-half_width, y - half_height, half_width, y + half_height)


def draw_era_rule(ax) -> None:
    """Draw the BCE/CE boundary across the plot, broken wherever a label or a mark sits on it.

    The rule takes the gridlines' dashed gray, so it reads as furniture, and it goes beneath
    everything: it is drawn after every label and mark is placed, as dashed pieces that stop
    ERA_RULE_CLEARANCE_PX short of each text and dot it would cross. That is the knockout a fill
    behind each label would give, without a box that hides more than the letters need, and it lives
    in the step, so a re-import into Figma keeps it.
    """
    y_low, y_high = ax.get_ylim()
    renderer = ax.figure.canvas.get_renderer()
    to_data = ax.transData.inverted()
    x0_display = ax.transData.transform((0, y_low))[0]
    pad = ERA_RULE_CLEARANCE_PX / PIXELS_PER_INCH * ax.figure.dpi

    blocked: list[tuple[float, float]] = []
    for text in ax.texts:
        box = text.get_window_extent(renderer)
        if box.x0 - pad <= x0_display <= box.x1 + pad:
            blocked.append((box.y0 - pad, box.y1 + pad))
    for line in ax.lines:
        if line.get_marker() in (None, "None", "") or line.get_gid() == "reference-line__era-boundary":
            continue
        radius = line.get_markersize() / 72 * ax.figure.dpi / 2
        for x, y in ax.transData.transform(line.get_xydata()):
            if abs(x - x0_display) <= radius + pad:
                blocked.append((y - radius - pad, y + radius + pad))

    # Walk up the axis, keeping the stretches no label or mark takes.
    pieces, cursor = [], ax.transData.transform((0, y_low))[1]
    top = ax.transData.transform((0, y_high))[1]
    for start, end in sorted(blocked):
        if start > cursor:
            pieces.append((cursor, min(start, top)))
        cursor = max(cursor, end)
    if cursor < top:
        pieces.append((cursor, top))
    segments = [
        [(0, to_data.transform((x0_display, lo))[1]), (0, to_data.transform((x0_display, hi))[1])]
        for lo, hi in pieces
        if hi - lo > pad
    ]
    ax.add_collection(
        LineCollection(
            segments,
            colors=GRID_COLOR,
            linewidths=GRID_LINEWIDTH,
            linestyles=[GRID_DASHES],
            zorder=1,
            gid="reference-line__era-boundary",
        )
    )


def style_dated_axis(ax, ticks: list[int]) -> None:
    """Draw the year axis as grapher does, from the data's first year to its last, in a wider plot.

    `etl.viz.static.style_year_axis` is the shared version, but it pins the x range to the end ticks,
    and this chart's range is wider than its axis (see YEAR_TICKS). So the same treatment is applied by
    hand: no spine but the baseline, which is grapher's VerticalAxisZeroLine here because the value axis
    reaches zero; that line 1px, `#999`, butt-capped and bounded to the first and last tick; 5px x 1px
    `#999` tick marks; and the first label left-aligned to its tick and the last right-aligned, every
    one between centred.

    The axis is marked `axes__x-axis-calendar`. Figma's `restyle_static_import.js` takes a year axis
    from its four-digit `axes__x-tick-<year>` names, so on this one it would see 1000 to 2024, centre
    the 400 BCE and 500 CE labels and run the line from 1000. The calendar marker makes it keep the line
    as drawn and set each label that would overhang an end inwards, which is the result above. The
    marker and the alignments are set after `set_xticks`, because matplotlib copies the first tick's
    properties onto every tick it creates later.
    """
    for name, spine in ax.spines.items():
        spine.set_visible(name == "bottom")
    spine = ax.spines["bottom"]
    # The line runs on half a tick's width past each end tick, to the tick's outer edge, so the corner
    # has no notch.
    half_tick = _px_to_data_x(ax, 0.5)
    spine.set_bounds(ticks[0] - half_tick, ticks[-1] + half_tick)
    spine.set_capstyle("butt")
    spine.set_linewidth(AXIS_LINE_PT)
    spine.set_color(AXIS_LINE_COLOR)

    ax.set_xticks(ticks, [year_tick_label(tick) for tick in ticks])
    ax.tick_params(
        axis="x",
        length=TICK_LENGTH_PT,
        width=AXIS_LINE_PT,
        color=AXIS_LINE_COLOR,
        direction="out",
        labelsize=LAYOUT["body_fontsize"],
        labelcolor=TEXT_COLOR,
    )
    major = ax.xaxis.get_major_ticks(len(ticks))
    for index, tick in enumerate(major):
        tick.label1.set_horizontalalignment("left" if index == 0 else "right" if index == len(major) - 1 else "center")
    ax.xaxis.set_gid("axes__x-axis-calendar")


def draw_period_ranges(ax, tb_historical: Table, accent) -> dict:
    """Draw each society's period as a faint bar at its rate, beneath its dot, and return them by mark.

    The dot sits at the period's midpoint, which on its own claims a precision the estimates do not
    have: Nasca's covers 950 years. The bar shows the span, so the label need not carry it in full.
    Kept unobtrusive - thin, and the accent at PERIOD_BAR_OPACITY - so the dots stay the data a reader
    compares. A single-year period gets no bar. Returns {(mid, rate): ((start, rate), (end, rate))}.
    """
    bars, segments = {}, []
    for start, end, mid, rate in zip(
        tb_historical["period_start"],
        tb_historical["period_end"],
        tb_historical["period_mid"],
        tb_historical["share_dying_before_15"],
    ):
        if end <= start:
            continue
        segment = ((float(start), float(rate)), (float(end), float(rate)))
        bars[(float(mid), float(rate))] = segment
        segments.append(segment)
    ax.add_collection(
        LineCollection(
            segments,
            colors=[(*matplotlib.colors.to_rgb(accent), PERIOD_BAR_OPACITY)],
            linewidths=PERIOD_BAR_PX * POINTS_PER_PIXEL,
            capstyle="butt",
            zorder=5,
            gid="range__historical-societies",
        )
    )
    return bars


def draw_bridge(ax, tb_global: Table, rule_span: tuple[float, float], historical_mean: float, accent):
    """Join the end of the historical average to the first global estimate, dotted and fading in, as the published chart did.

    It carries the eye from the pre-modern level down to where the modern series begins, but it is not
    data: no source estimates the global rate between the last historical period and 1950. So it is
    dotted, it stays fully transparent for the first BRIDGE_FADE_START of its length, and it fades in
    only as far as BRIDGE_OPACITY by the time it reaches the modern series.
    Returns the part that can be seen as a segment, so the label search can keep labels clear of it.
    The transparent stretch, which runs through the 1800s cluster, constrains nothing.

    matplotlib has no gradient stroke, so the dots are drawn one by one, each a step more opaque, in one
    group. In Figma the group is redrawn as ellipses bound to the accent's library style (the step's
    docstring, Figma section).
    """
    start = (rule_span[1], historical_mean)
    first = (float(tb_global["year"].iloc[0]), float(tb_global["share_dying_before_15"].iloc[0]))
    # Stop short of the 1950 dot, as the leaders do, so the line never runs into the mark.
    end = _step_toward(ax, first, start, BRIDGE_CLEARANCE_PX)
    n_dots = int(_px_distance(ax, start, end) // BRIDGE_DOT_SPACING_PX) + 1
    t = np.linspace(0, 1, n_dots)
    # Transparent up to BRIDGE_FADE_START of the way, then a linear fade in to BRIDGE_OPACITY at the end.
    alpha = BRIDGE_OPACITY * np.clip((t - BRIDGE_FADE_START) / (1 - BRIDGE_FADE_START), 0, 1)
    visible = alpha > 0
    rgb = matplotlib.colors.to_rgb(accent)
    ax.scatter(
        start[0] + (end[0] - start[0]) * t[visible],
        start[1] + (end[1] - start[1]) * t[visible],
        s=(BRIDGE_DOT_PX * POINTS_PER_PIXEL) ** 2,
        c=[(*rgb, a) for a in alpha[visible]],
        linewidths=0,
        zorder=4,
        gid="annotation__connector-historical-to-global",
    )
    # Where the dots become visible enough to matter: below BRIDGE_VISIBLE_OPACITY they cannot be told
    # from the background behind a label.
    seen = BRIDGE_FADE_START + (1 - BRIDGE_FADE_START) * BRIDGE_VISIBLE_OPACITY / BRIDGE_OPACITY
    fade_from = (start[0] + (end[0] - start[0]) * seen, start[1] + (end[1] - start[1]) * seen)
    return (fade_from, end)


def draw_global_series(ax, tb_global: Table, tb_extremes: Table, tb_summary: Table, accent, fontsize: float) -> None:
    """Draw the global series and label its ends, plus the highest and lowest countries today.

    All four labels sit in the axis margin to the right of the latest year, as the published chart
    puts them. To the left is the series itself, which any label placed there would either cross or
    have to stand clear of - and the drop from 26% to 4% leaves no clear column beside it.
    """
    years = tb_global["year"].to_numpy()
    rates = tb_global["share_dying_before_15"].to_numpy()
    # 74 years fit in about 11px here, so the 1959-61 rise (the Chinese famine, 21.4% in 1958 back up to
    # 25.7% in 1960) folds the line back over itself. Round joins draw that fold as one stroke; the
    # default miter joins leave notched corners at each reversal, which read as two lines.
    ax.plot(
        years,
        rates,
        color=accent,
        # 3px, the house weight for a highlighted series.
        linewidth=3 * POINTS_PER_PIXEL,
        solid_joinstyle="round",
        solid_capstyle="round",
        zorder=5,
        gid="line__World",
    )

    first_year, first_rate = int(years[0]), float(rates[0])
    last_year, last_rate = int(years[-1]), float(rates[-1])
    for year, rate, name in ((first_year, first_rate, "start"), (last_year, last_rate, "end")):
        ax.plot([year], [rate], marker="o", markersize=5, color=accent, zorder=6, gid=f"dot__World-{name}")

    # The spread across countries in the latest year, from the lowest rate to the highest: a faint bar
    # like the societies' period bars, beneath the series, with the two countries' dots at its ends.
    country_rates = tb_extremes["share_dying_before_15"]
    ax.add_collection(
        LineCollection(
            [((last_year, float(country_rates.min())), (last_year, float(country_rates.max())))],
            colors=[(*matplotlib.colors.to_rgb(accent), PERIOD_BAR_OPACITY)],
            linewidths=PERIOD_BAR_PX * POINTS_PER_PIXEL,
            capstyle="butt",
            zorder=4,
            gid="range__countries-latest",
        )
    )

    gap = _px_to_data_x(ax, LABEL_GAP_PX * 2)
    labels = build_modern_labels(tb_global, tb_extremes, tb_summary, accent)
    centres = stack_modern_labels(ax, labels, fontsize)
    for gid, rate, text, color in labels:
        # The 1950 label hangs off the start of the series, the other three off its latest year.
        anchor = first_year if gid == "label__World-start" else last_year
        if gid.startswith("annotation__"):
            marker_gid = gid.replace("annotation__", "dot__")
            ax.plot([last_year], [rate], marker="o", markersize=2.6, color=accent, zorder=6, gid=marker_gid)
        # The lowest-rate label ends just left of its mark, in the empty corner under the series.
        left_of_mark = gid == LOWEST_GID
        draw_text_block(
            ax,
            anchor - gap if left_of_mark else anchor + gap,
            centres[gid],
            uniform_lines(text, fontsize),
            ha="right" if left_of_mark else "left",
            va="center",
            color=color,
            gid=gid,
        )


def stack_modern_labels(ax, labels: list[tuple[str, float, str, object]], fontsize: float) -> dict[str, float]:
    """Where each margin label's block is centred, so the ones beside the latest year never touch.

    Each wants to sit centred on its mark. The lowest mark sits at a few tenths of a percent, so
    centring its label would hang the second line under the axis - it sits on the baseline instead,
    to the left of the mark. The two to the right of the latest year (the global rate and the highest
    country) are stacked from the bottom up, and any that would overlap the one below is lifted just
    clear of it.
    """
    y_min = ax.get_ylim()[0]
    pad = _px_to_data_y(ax, LABEL_PADDING_PX * 2)
    centres: dict[str, float] = {}
    previous_top = -math.inf
    for gid, rate, text, _ in sorted(
        (label for label in labels if label[0] not in ("label__World-start", LOWEST_GID)), key=lambda label: label[1]
    ):
        half = _px_to_data_y(ax, _lines(text) * LINE_SPACING * fontsize / POINTS_PER_PIXEL) / 2
        # The lowest block keeps the same clearance off the baseline as it keeps off the block above it.
        centre = max(rate, y_min + pad + half, previous_top + pad + half)
        # A label lifted more than its own height from its mark no longer reads as that mark's.
        assert centre - rate <= 2 * half, (
            f"{gid} had to be lifted {centre - rate:.1f} percentage points off its mark to clear the label below it. "
            "Shorten the margin labels or give the plot more height."
        )
        centres[gid] = centre
        previous_top = centre + half
    start = next(label for label in labels if label[0] == "label__World-start")
    centres[start[0]] = start[1]
    lowest = next(label for label in labels if label[0] == LOWEST_GID)
    half = _px_to_data_y(ax, _lines(lowest[2]) * LINE_SPACING * fontsize / POINTS_PER_PIXEL) / 2
    centres[LOWEST_GID] = max(lowest[1], y_min + _px_to_data_y(ax, LOWEST_LABEL_AXIS_CLEARANCE_PX) + half)
    return centres


def build_modern_labels(
    tb_global: Table, tb_extremes: Table, tb_summary: Table, accent
) -> list[tuple[str, float, str, object]]:
    """The four labels that sit in the axis margin, as (gid, rate, text, color).

    Built in one place so the same strings that get drawn are the ones whose measured widths decide
    how much margin the axis reserves for them. Each is two lines, because one line of the same text
    would be wide enough to squeeze the dated part of the axis.
    """
    years = tb_global["year"].tolist()
    rates = tb_global["share_dying_before_15"].tolist()
    highest = tb_extremes[tb_extremes["role"] == "highest"]
    lowest = tb_extremes[tb_extremes["role"] == "lowest"]

    return [
        (
            "label__World-start",
            float(rates[0]),
            f"Global rate in {int(years[0])}:\n{_round_half_up(float(rates[0]))}%",
            accent,
        ),
        ("label__World-end", float(rates[-1]), f"Global rate in {int(years[-1])}:\n{float(rates[-1]):.1f}%", accent),
        (
            "annotation__highest-country",
            float(highest["share_dying_before_15"].max()),
            _highest_label(highest),
            TEXT_COLOR,
        ),
        (
            "annotation__lowest-country",
            # The country the label names first, the lowest, rather than the highest of those that round
            # to the same tenth of a point.
            float(lowest["share_dying_before_15"].min()),
            _lowest_label(lowest),
            TEXT_COLOR,
        ),
    ]


def derive_header(title_lines: int, subtitle_lines: int) -> tuple[float, float]:
    """Where the subtitle starts and where the plot's band begins, in template pixels.

    The header is an auto-layout block that hugs its text, so neither position is a constant: a title
    that wraps to a different number of lines than the template's placeholder moves everything below
    it. Hard-coding the template's own 74 and 112 is right for its two-line placeholder and wrong for
    any other length - which is what leaves a line of dead space above a plot, invisibly to every
    contract check.
    """
    subtitle_y = LAYOUT["origin_y"] + title_lines * LAYOUT["title_line_px"] + LAYOUT["title_subtitle_gap_px"]
    return subtitle_y, subtitle_y + subtitle_lines * LAYOUT["subtitle_line_px"]


def draw_footer(fig, fx, fy, tb_global: Table, source_citation: str) -> float:
    """Draw the footer rows the active template has, and return the y of its top ink edge.

    Desktop: the Note, the source, then the tagline and license sharing one row. Mobile: no Note and no
    tagline; the source and the license stack, full width, pinned to the frame's bottom margin, so a
    source that wraps grows the footer upwards.
    """
    margin_px = LAYOUT["margin"]
    width_px = LAYOUT["size"][0]
    if LAYOUT["footer"] == "stacked":
        size = _points(LAYOUT["source_font_px"])
        source = wrap_to_content_width(f"Data source: {source_citation}", LAYOUT, size)
        source_y = LAYOUT["license_y"] - LAYOUT["footer_gap_px"] - _lines(source) * LAYOUT["footer_line_px"]
        for y, text, gid in (
            (source_y, source, "data-source"),
            (LAYOUT["license_y"], f"Licensed under CC-BY by {AUTHOR}", "license"),
        ):
            fig.text(
                fx(margin_px),
                fy(y),
                text,
                ha="left",
                va="top",
                fontsize=size,
                color="#888888",
                linespacing=LAYOUT["footer_line_px"] / LAYOUT["source_font_px"],
                gid=gid,
            )
        return source_y

    note = wrap_to_content_width(build_note(tb_global), LAYOUT, _points(LAYOUT["note_font_px"]))
    note_y = LAYOUT["note_ink_bottom_y"] - _lines(note) * LAYOUT["note_line_px"]
    fig.text(
        fx(margin_px),
        fy(note_y),
        note,
        ha="left",
        va="top",
        fontsize=_points(LAYOUT["note_font_px"]),
        color=MUTED_COLOR,
        gid="note",
    )
    fig.text(
        fx(margin_px),
        fy(LAYOUT["source_y"]),
        f"Data source: {source_citation}",
        ha="left",
        va="top",
        fontsize=_points(LAYOUT["source_font_px"]),
        color="#888888",
        gid="data-source",
    )
    fig.text(
        fx(margin_px),
        fy(LAYOUT["footer_y"]),
        TAGLINE,
        ha="left",
        va="top",
        fontsize=_points(LAYOUT["tagline_font_px"]),
        color="#888888",
        gid="tagline",
    )
    license_text = f"Licensed under CC-BY by {AUTHOR}"
    assert_license_clears_tagline(license_text)
    fig.text(
        fx(width_px - margin_px),
        fy(LAYOUT["footer_y"]),
        license_text,
        ha="right",
        va="top",
        fontsize=_points(LAYOUT["tagline_font_px"]),
        color="#888888",
        gid="license",
    )
    return note_y


def assert_header_rhythm() -> None:
    """Check the rhythm still reproduces the positions measured off the live template.

    Both ends, because the two-line case is the only one the template itself exercises and the
    one-line case is the one this chart is in.
    """
    for (title_lines, subtitle_lines), expected in HEADER_CALIBRATION.items():
        _, band_top = derive_header(title_lines, subtitle_lines)
        assert abs(band_top - expected) < 0.02, (
            f"The header rhythm puts a {title_lines}-line title and {subtitle_lines}-line subtitle's band at "
            f"{band_top:.2f}, but the template measures {expected}. One of the inputs no longer matches the frame."
        )


def assert_title_clears_logo(title: str) -> None:
    """Check the title's ink fits the width the template gives it, which is not the content width.

    The logo sits beside the title rather than above the subtitle, and what keeps the two apart is
    that the template sizes its title node narrower than the content box - 737.84 against 818. A title
    measured against the content width instead would clear every check here and still run under the
    logo in the frame.
    """
    widest = max(_measure_px(line, _points(LAYOUT["title_font_px"])) for line in title.split("\n"))
    assert widest <= LAYOUT["title_node_width_px"], (
        f"The title's widest line measures {widest:.0f}px against the {LAYOUT['title_node_width_px']}px the template gives its "
        f"title node, so it would run under the logo. Shorten it or let it wrap: {title!r}"
    )


def assert_license_clears_tagline(license_text: str) -> None:
    """Check the license does not print on top of the tagline it shares a row with.

    TEMPLATES.md measured this for two names and found it overruns: the template's own placeholder fits
    the 263px slot, but `Licensed under CC-BY by the authors <two names>` needs 387px against the 351px
    the tagline leaves. Dropping the words `the author(s)` is what buys the room back - so this checks
    the string that is actually drawn, in the font it is drawn in.
    """
    fontsize = _points(LAYOUT["tagline_font_px"])
    content_px = LAYOUT["size"][0] - 2 * LAYOUT["margin"]
    room = content_px - _measure_px(TAGLINE, fontsize)
    needed = _measure_px(license_text, fontsize)
    assert needed <= room, (
        f"The license line needs {needed:.0f}px but the tagline leaves only {room:.0f}px on their shared row, so it "
        f"would print on top of it. Shorten the phrasing, never a name: {license_text!r}"
    )


def assert_modern_labels_fit(ax, tb_global: Table, tb_extremes: Table, tb_summary: Table, accent) -> None:
    """Check the four margin labels stay inside the plot, by measurement rather than by eye.

    The axis reserves room for the widest of them, so this is the check that the reservation and the
    drawing agree. A near-miss here is invisible on a render at review size and obvious once the SVG
    is placed in the template.
    """
    gap = _px_to_data_x(ax, LABEL_GAP_PX * 2)
    x_max = ax.get_xlim()[1]
    last_year = int(tb_global["year"].max())
    first_year = int(tb_global["year"].min())

    fontsize = LAYOUT["body_fontsize"]
    labels = build_modern_labels(tb_global, tb_extremes, tb_summary, accent)
    overflowing = []
    for gid, _, text, _ in labels:
        if gid == LOWEST_GID:
            continue
        anchor = first_year if gid == "label__World-start" else last_year
        widest = max(_measure_px(line, fontsize, _weight(gid)) for line in text.split("\n"))
        right_edge = anchor + gap + _px_to_data_x(ax, widest)
        if right_edge > x_max:
            overflowing.append(f"{gid} overruns the plot by {_data_x_to_px(ax, right_edge - x_max):.1f}px")
    assert not overflowing, "Labels in the right-hand margin do not fit: " + "; ".join(overflowing)

    # The lowest-rate label sits left of its mark, under the global series: its top has to stay clear of
    # the series' lowest point above it, which is the latest year's rate.
    text = next(label[2] for label in labels if label[0] == LOWEST_GID)
    centre = stack_modern_labels(ax, labels, fontsize)[LOWEST_GID]
    top = centre + _px_to_data_y(ax, _lines(text) * LINE_SPACING * fontsize / POINTS_PER_PIXEL) / 2
    widest = max(_measure_px(line, fontsize) for line in text.split("\n"))
    left_edge = last_year - gap - _px_to_data_x(ax, widest)
    assert left_edge >= ax.get_xlim()[0], (
        f"The lowest-rate label runs {_data_x_to_px(ax, ax.get_xlim()[0] - left_edge):.0f}px past the plot's left "
        "edge. Name fewer countries."
    )
    series_floor = float(tb_global.loc[tb_global["year"] >= left_edge, "share_dying_before_15"].min())
    headroom_px = (series_floor - top) / _px_to_data_y(ax, 1.0)
    assert headroom_px >= LOWEST_LABEL_CLEARANCE_PX, (
        f"The lowest-rate label comes within {headroom_px:.1f}px of the global series above it. Shorten it to "
        "fewer lines or name fewer countries."
    )


def uniform_lines(text: str, fontsize: float) -> list[tuple[str, float]]:
    """Split a wrapped string into the (line, size) pairs `draw_text_block` takes, all one size."""
    return [(line, fontsize) for line in text.split("\n")]


def draw_text_block(
    ax, x: float, y: float, lines: list[tuple[str, float]], *, ha: str, va: str, color, gid: str
) -> None:
    """Draw a block of labelled lines as one text call per line, each carrying its own anchor.

    A `"\\n"` handed to a single `ax.text` gets no `text-anchor` at all: matplotlib centres each line
    by baking a per-line `translate` in, using its own metrics. The lines then arrive in Figma as
    independent left-anchored boxes and lose their alignment on each other - and on whatever they
    label - the moment the font changes. That is the one case the anchor rule cannot rescue, because
    there is no anchor to preserve.

    Lines carry their own size, so a block can rank its content: the society labels put the name and
    the rate on the first line and the period a step smaller on the second. Each sits on an explicit
    baseline rather than on `va="center"`, which reserves room for descenders most of these lines do
    not use and rides them about a tenth of a line high.
    """
    steps = [_px_to_data_y(ax, LINE_SPACING * size / POINTS_PER_PIXEL) for _, size in lines]
    caps = [_px_to_data_y(ax, _cap_half_px(size)) for _, size in lines]
    total = sum(steps)

    # Walk down from the block's top edge, which `va` locates. Doing it this way rather than from the
    # first line's centre is what lets the lines differ in size.
    top = y if va == "top" else y + total if va == "bottom" else y + total / 2
    for index, (line, size) in enumerate(lines):
        centre = top - sum(steps[:index]) - steps[index] / 2
        ax.text(
            x,
            centre - caps[index],
            line,
            fontsize=size,
            fontweight=_weight(gid),
            color=color,
            ha=ha,
            va="baseline",
            zorder=7,
            gid=f"{gid}-{index + 1}" if len(lines) > 1 else gid,
        )


def year_tick_label(year: int) -> str:
    """Label a year tick, naming the era wherever a bare number could be read either way.

    A BCE tick says so; a CE year under 1000 says so too, because "500" beside "500 BCE" is exactly
    the pair a reader can misread. Four-digit years need neither.
    """
    if year < 0:
        return f"{-year} BCE"
    return f"{year} CE" if year < 1000 else f"{year}"


def historical_mean_label(historical_mean: float, societies: int) -> str:
    """Label the average across the dated societies, under the middle of its rule."""
    # Worded like the hunter-gatherer label ("Average across 17 hunter-gatherer societies: 49%"), so the
    # two averages read as a pair.
    return f"Average across these\n{societies} historical societies: {_round_half_up(historical_mean)}%"


def build_hunter_gatherer_label(tb_summary: Table) -> str:
    """Label the undated hunter-gatherer average, quoting the figure the paper publishes.

    Deliberately the published mean rather than a recomputation from the paper's own table, which does
    not reproduce it - see the garden step's docstring.
    """
    societies = int(tb_summary["hunter_gatherer_societies"].iloc[0])
    mean = float(tb_summary["hunter_gatherer_mean_published"].iloc[0])
    # Three short lines rather than two long ones: the label is centred under its marker, so its width
    # is axis the plot has to give up on the left.
    return f"Average across\n{societies} hunter-gatherer\nsocieties: {_round_half_up(mean)}%"


def group_label(tb_historical: Table) -> str:
    """The shared label for the societies the layout groups: how many, their years, their range."""
    group = tb_historical[tb_historical["period_mid"] >= LAYOUT["group_from_year"]]
    low = _round_half_up(float(group["share_dying_before_15"].min()))
    high = _round_half_up(float(group["share_dying_before_15"].max()))
    first, last = int(group["period_start"].min()), int(group["period_end"].max())
    return f"{len(group)} societies, {first}–{last}:\n{low}% to {high}%"


def _group_geometry(ax, group: Table) -> tuple[float, float, float, list[tuple[str, float]]]:
    """Where the group's bracket stands (x), the rates it spans, and its label's lines."""
    x_right = max(float(group["period_end"].max()), float(group["period_mid"].max()))
    bracket_x = x_right + _px_to_data_x(ax, GROUP_BRACKET_GAP_PX)
    rates = group["share_dying_before_15"].astype(float)
    lines = uniform_lines(group_label(group), _points(LAYOUT["label_font_px"]))
    return bracket_x, float(rates.min()), float(rates.max()), lines


def group_label_box(ax, group: Table) -> tuple[float, float, float, float]:
    """The box the group's bracket and label take, which no society label may land on."""
    bracket_x, low, high, lines = _group_geometry(ax, group)
    height = sum(_px_to_data_y(ax, LINE_SPACING * size / POINTS_PER_PIXEL) for _, size in lines)
    centre = (low + high) / 2
    right = bracket_x + _px_to_data_x(ax, LABEL_GAP_PX * 2 + block_width_px(lines))
    return (bracket_x, min(low, centre - height / 2), right, max(high, centre + height / 2))


def draw_group(ax, group: Table) -> None:
    """Bracket the grouped societies' rates and label them once, right of their marks.

    Their dots and period bars stay; only their labels are pooled. The bracket spans the lowest to the
    highest rate in the group, with short ticks pointing back at it, in the gridlines' gray so it reads
    as furniture rather than data.
    """
    bracket_x, low, high, lines = _group_geometry(ax, group)
    tick = _px_to_data_x(ax, GROUP_TICK_PX)
    ax.plot(
        [bracket_x - tick, bracket_x, bracket_x, bracket_x - tick],
        [low, low, high, high],
        color=AXIS_LINE_COLOR,
        linewidth=0.75,
        solid_capstyle="butt",
        solid_joinstyle="miter",
        zorder=3,
        gid="annotation__brace-group",
    )
    draw_text_block(
        ax,
        bracket_x + _px_to_data_x(ax, LABEL_GAP_PX * 2),
        (low + high) / 2,
        lines,
        ha="left",
        va="center",
        color=TEXT_COLOR,
        gid="annotation__group",
    )


def drop_repeated_qualifiers(ax, placements: dict) -> dict:
    """Name a society's country once where its two labels sit one above the other.

    "Teotihuacan (Mexico)" twice on consecutive rows says the country twice for no gain, so the lower of
    the two drops its "(Mexico)". Only when the two are stacked - overlapping horizontally, with less
    than a label's height between them - since labels apart from each other each need the full name.
    Shortening a label only narrows it from its free edge, so it cannot collide with anything new.
    """
    shortened = dict(placements)
    by_society: dict[str, list] = {}
    for key in placements:
        by_society.setdefault(key[0], []).append(key)
    for society, keys in by_society.items():
        if len(keys) != 2 or "(" not in society:
            continue
        boxes = {}
        for key in keys:
            runs, x, y, alignment, _, _ = placements[key]
            width = _px_to_data_x(ax, run_line_width_px(runs))
            height = _px_to_data_y(ax, LINE_SPACING * max(size for _, size in runs) / POINTS_PER_PIXEL)
            left = x if alignment == "left" else x - width
            boxes[key] = (left, y - height / 2, left + width, y + height / 2)
        upper, lower = sorted(keys, key=lambda key: -placements[key][2])
        (ul, ub, ur, ut), (ll, _, lr, lt) = boxes[upper], boxes[lower]
        stacked = ul < lr and ll < ur and ub - lt < (ut - ub)
        if not stacked:
            continue
        runs, *rest = placements[lower]
        short = society.split(" (")[0]
        shortened[lower] = ([(runs[0][0].replace(society, short, 1), runs[0][1]), *runs[1:]], *rest)
    return shortened


def society_label(
    society: str, period: str, rate: float, with_period: bool, open_ended: bool = False
) -> list[tuple[str, float]]:
    """Label one society by who and how many, adding when only where the name alone is ambiguous.

    Each society's period is drawn as a bar beneath its dot (`draw_period_ranges`), so the label need
    not repeat it: the years would be most of the text there is to place, and the least of what a
    reader compares. Where a name appears twice - Sweden, France, Japan and Teotihuacan each have two
    periods - the period follows, a step smaller and in a lighter gray, on the same line, so the two
    entries can be told apart in words and not only by position.

    The rate is rounded to a whole percent because these are estimates from skeletal remains and
    parish registers, and printing "61.9%" claims a precision the study cannot support. Full precision
    stays in the garden dataset. A rate the paper prints as open-ended ("40%+") is its lower bound, so
    the label says "at least", as the published chart did ("higher than 40%").
    """
    value = f"at least {_round_half_up(rate)}%" if open_ended else f"{_round_half_up(rate)}%"
    runs = [(f"{society}: {value}", _points(LAYOUT["label_font_px"]))]
    if with_period:
        runs.append((period, _points(LAYOUT["label_period_font_px"])))
    return runs


def repeated_societies(tb_historical: Table) -> set[str]:
    """The societies that appear more than once, whose labels carry their period to tell them apart."""
    counts = tb_historical["society"].value_counts()
    return set(counts[counts > 1].index)


def open_ended_rates(tb_historical: Table) -> list[bool]:
    """Which rates the paper prints as open-ended ("40%+"): garden keeps them with no upper bound."""
    flags = tb_historical["share_dying_before_15_high"].isna().tolist()
    published = tb_historical["rate_as_published"].astype(str).str.endswith("+").tolist()
    assert flags == published, "Rates with no upper bound should be exactly those printed as open-ended"
    return flags


def build_society_labels(tb_historical: Table) -> list[list[tuple[str, float]]]:
    """Every society's label as its runs, so measured widths can size the axis before anything is drawn."""
    repeated = repeated_societies(tb_historical)
    return [
        society_label(society, period, rate, society in repeated, open_ended)
        for society, period, rate, open_ended in zip(
            tb_historical["society"],
            tb_historical["period_label"],
            tb_historical["share_dying_before_15"],
            open_ended_rates(tb_historical),
        )
    ]


def block_width_px(lines: list[tuple[str, float]], weight: str = "normal") -> float:
    """How wide a block of stacked lines is: its widest line, each measured at its own size."""
    return max(_measure_px(text, size, weight) for text, size in lines)


def space_px(fontsize: float) -> float:
    """The advance of one space at this size, measured rather than assumed.

    `TextPath` reports the ink, and a space has none, so it is the difference a space makes between
    two glyphs that gives its advance.
    """
    return _measure_px("n n", fontsize) - _measure_px("nn", fontsize)


def run_line_width_px(runs: list[tuple[str, float]]) -> float:
    """How wide a line of ranked runs is: every run plus one space between, each at its own size."""
    return sum(_measure_px(text, size) for text, size in runs) + sum(space_px(size) for _, size in runs[:-1])


def draw_run_line(ax, x: float, y: float, runs: list[tuple[str, float]], *, align: str, color, gid: str) -> None:
    """Draw ranked runs left to right on one baseline (see `_draw_runs`); `color` is one, or one per run."""
    colors = color if isinstance(color, list) else [color] * len(runs)
    _draw_runs(ax, x, y, runs, align=align, colors=colors, gid=gid)


def _draw_runs(ax, x: float, y: float, runs: list[tuple[str, float]], *, align: str, colors: list, gid: str) -> None:
    """Draw ranked runs left to right on one baseline, each carrying its own anchor and size.

    Two rules the re-render in Figma depends on. Every run is **anchored to the edge the whole line is
    aligned to** - left-anchored for a line that starts at `x`, right-anchored for one that ends there -
    because an anchor is the only thing that survives the font change, and it is the line's outer edge
    that has to stay against the mark. And the cursor advances by the run's width **plus a measured
    space**, while the run drawn is the stripped text: SVG centres trimmed ink, so a run carrying its
    own trailing space lands half a space off.

    The one thing this cannot preserve is the gap *between* the runs - Lato is narrower than the face
    matplotlib lays out in, so the first run shrinks and the gap grows by the difference. It is a few
    pixels on a 13px line. `restyle_static_import.js` has a reflow pass for closing it if it matters.
    """
    widths = [_measure_px(text, size) for text, size in runs]
    gaps = [space_px(size) for _, size in runs[:-1]] + [0.0]
    total = sum(widths) + sum(gaps)
    cap_half = _px_to_data_y(ax, _cap_half_px(max(size for _, size in runs)))

    # Walk from the line's own left edge, wherever `align` puts it.
    left_px = 0.0 if align == "left" else -total
    for index, (text, size) in enumerate(runs):
        offset = sum(widths[:index]) + sum(gaps[:index])
        # Anchored on the aligned edge: a left-aligned line pins each run's left, a right-aligned one
        # pins each run's right, so the line's outer edge holds when the glyphs shrink.
        if align == "left":
            anchor_px, ha = left_px + offset, "left"
        else:
            anchor_px, ha = left_px + offset + widths[index], "right"
        ax.text(
            x + _px_to_data_x(ax, anchor_px),
            y - cap_half,
            text,
            fontsize=size,
            color=colors[index],
            ha=ha,
            va="baseline",
            zorder=7,
            gid=f"{gid}-{index + 1}",
        )


def label_offsets(height: float) -> list[float]:
    """The ladder of vertical offsets to try for a label of this height, nearest the mark first."""
    step = height * LABEL_OFFSET_STEP
    offsets = [0.0]
    for rung in range(1, LABEL_OFFSET_RUNGS + 1):
        offsets += [rung * step, -rung * step]
    return offsets


def place_labels(
    ax,
    tb_historical: Table,
    reserved: list[tuple[float, float, float, float]],
    own_marks: dict,
    segments: list | None = None,
    bars: dict | None = None,
    text_boxes: list | None = None,
):
    """Find a slot for every society's label, as close to its mark as the others allow, or report the ones with nowhere to go.

    Deterministic, in two phases. First a greedy pass, highest rate first, gives each label the
    cheapest slot that clears everything placed so far. Then repair passes take each label out in turn
    and put it back in the cheapest slot left, until a whole pass moves nothing: the greedy order
    fixes the early labels before the later ones are seen, and a label placed early is often the one
    standing in a later label's way. Several greedy orders are tried and the cheapest result kept.

    A slot costs its distance from the mark, plus a fixed price for needing a leader at all, so a short
    hop that saves a leader wins over a level slot that forces one on a neighbour, and a price for each
    crossing: a leader through another label, or two leaders across each other. Those are what make a
    dense cluster read as a tangle, and a check on boxes alone allows them. A box that overlaps a
    reserved area or another label is never a slot.

    **A label is never tested against its own mark.** The gap it sits at is smaller than the clearance
    the mark reserves, so every label overlapped its own mark's box and the slot level with it - the
    one that needs no leader - was rejected for all 21. That is invisible in the output: the search
    just quietly returns a worse answer.
    """
    x_min, x_max = ax.get_xlim()
    y_min, y_max = ax.get_ylim()
    gap_x = _px_to_data_x(ax, LABEL_GAP_PX)
    pad_x = _px_to_data_x(ax, LABEL_PADDING_PX)
    pad_y = _px_to_data_y(ax, LABEL_PADDING_PX)

    marks = [(float(m), float(r)) for m, r in zip(tb_historical["period_mid"], tb_historical["share_dying_before_15"])]
    repeated = repeated_societies(tb_historical)
    row_gap = _px_to_data_x(ax, LABEL_ROW_GAP_PX)

    # Every label's candidate slots, cheapest first: (cost, box, anchor_x, y, alignment).
    labels = []
    for society, period, mid, rate, open_ended in zip(
        tb_historical["society"],
        tb_historical["period_label"],
        tb_historical["period_mid"],
        tb_historical["share_dying_before_15"],
        open_ended_rates(tb_historical),
    ):
        runs = society_label(society, period, rate, society in repeated, open_ended)
        width = _px_to_data_x(ax, run_line_width_px(runs))
        height = _px_to_data_y(ax, LINE_SPACING * max(size for _, size in runs) / POINTS_PER_PIXEL)
        mid, rate = float(mid), float(rate)
        # A label reads on from the end of its period's bar, or ends where the bar starts, so it never
        # sits on its own bar; with no bar the ends are the mark itself.
        bar = (bars or {}).get((mid, rate))
        start_x, end_x = (bar[0][0], bar[1][0]) if bar else (mid, mid)
        other_bars = [other for key, other in (bars or {}).items() if key != (mid, rate)]
        # Every other society's dot and bar ends: a label starting right beside one reads as its label.
        other_points = [mark for mark in marks if mark != (mid, rate)] + [end for bar in other_bars for end in bar]
        candidates = []
        for offset in label_offsets(height):
            slots = [("left", end_x + gap_x), ("right", start_x - gap_x - width)]
            # Or beside the dot itself, just above or below its own bar, where a reader pairs the two
            # without a leader. Level with the dot these would sit on the bar, which the cost below
            # prices like any other faint line.
            if bar is not None:
                slots += [("left", mid + gap_x), ("right", mid - gap_x - width)]
            # A faded line just right of the mark: also offer the slot that starts past it, a few
            # pixels further out, so the label can clear the line without a leader.
            for segment in segments or []:
                past = _segment_x_max(segment, rate + offset - height / 2, rate + offset + height / 2)
                if past is None or not 0 < _data_x_to_px(ax, past - end_x) <= MAX_SHIFT_PAST_FADED_PX:
                    continue
                # Only while the label's start is still nearer its own mark than any other, or the
                # reader pairs it with the wrong dot.
                start = (past + gap_x, rate + offset)
                if _px_distance(ax, start, (mid, rate)) < min(
                    _px_distance(ax, start, other) for other in marks if other != (mid, rate)
                ):
                    slots.append(("left", past + gap_x))
            for alignment, left in slots:
                y = rate + offset
                box = (left - pad_x, y - height / 2 - pad_y, left + width + pad_x, y + height / 2 + pad_y)
                if box[0] < x_min or box[2] > x_max or box[1] < y_min or box[3] > y_max:
                    continue
                if any(_overlaps(box, other) for other in reserved if other is not own_marks.get((mid, rate))):
                    continue
                # Nor on its own bar: text over its own period reads as struck through.
                if bar is not None and _segment_hits_box(bar, box):
                    continue
                needs_leader = abs(offset) > LEADER_THRESHOLD
                anchor_x = left if alignment == "left" else left + width
                # A leader points at the dot, never at a bar end: bars of different societies meet and
                # overlap in the 1600-1900 cluster, so a bar end does not say which society it is.
                leader = ((mid, rate), (anchor_x, y)) if needs_leader else None
                # And it keeps clear of every other society's dot, or it reads as pointing there: passing a
                # few pixels beside one is as misleading as crossing it.
                # A dot that already sits within that distance of this one (China and Italy share a
                # point; Sweden 1751-80 is 6px from them) cannot be kept clear of, so it is not asked.
                # Nor through another annotation's text: a line struck through a label reads as a defect.
                if leader is not None and any(_segment_hits_box(leader, other) for other in text_boxes or []):
                    continue
                if leader is not None and any(
                    _segment_hits_box(leader, _box_around(ax, mark, LAYOUT["leader_dot_clearance_px"]))
                    for mark in own_marks
                    if _px_distance(ax, mark, (mid, rate)) > 2 * LAYOUT["leader_dot_clearance_px"]
                ):
                    continue
                # Distance grows the cost faster than linearly, so one long hop never buys several short ones.
                cost = abs(offset) + offset**2 / DRIFT_SCALE + (SIDE_COST if alignment == "right" else 0.0)
                # A faded line such as the bridge to the global series may run behind a label, as a muted
                # context line may, but a slot clear of it is preferred.
                cost += FADED_CROSSING_COST * sum(_segment_hits_box(segment, box) for segment in segments or [])
                # A label whose start sits beside another society's dot or bar end reads as that society's.
                start_point = (anchor_x, y)
                if min(_px_distance(ax, start_point, other) for other in other_points) < LAYOUT["misread_distance_px"]:
                    cost += LAYOUT["crossing_cost"]
                # Another society's period bar is drawn faint, so it may run behind a label, at a price.
                cost += FADED_CROSSING_COST * sum(_segment_hits_box(other, box) for other in other_bars)
                if leader is not None:
                    # A leader through the averages, another society's mark or the global series is a crossing too.
                    own = own_marks.get((mid, rate))
                    cost += LEADER_COST + LAYOUT["crossing_cost"] * (
                        sum(_segment_hits_box(leader, other) for other in reserved if other is not own)
                        + sum(_segments_cross(leader, segment) for segment in segments or [])
                        + sum(_segments_cross(leader, other) for other in other_bars)
                    )
                candidates.append((cost, box, anchor_x, y, alignment, leader))
        candidates.sort(key=lambda candidate: candidate[0])
        labels.append({"key": (society, period), "runs": runs, "mid": mid, "rate": rate, "candidates": candidates})

    def price(candidate, others) -> float:
        """A slot's cost among the labels already placed: infinite on an overlap, more for each crossing."""
        cost, box, _, _, _, leader = candidate
        for other in others:
            if _overlaps(box, other[1]):
                return math.inf
            # Two labels on one row read as one run of text unless a clear gap separates them.
            same_row = box[1] < other[1][3] and other[1][1] < box[3]
            if same_row and min(abs(box[0] - other[1][2]), abs(other[1][0] - box[2])) < row_gap:
                return math.inf
            through_label = (other[5] is not None and _segment_hits_box(other[5], box)) + (
                leader is not None and _segment_hits_box(leader, other[1])
            )
            crossings = through_label + bool(leader is not None and other[5] and _segments_cross(leader, other[5]))
            cost += LAYOUT["crossing_cost"] * crossings
        return cost

    def cheapest(index: int, others: list) -> tuple[float, tuple] | None:
        priced = [(price(candidate, others), candidate) for candidate in labels[index]["candidates"]]
        best = min(priced, key=lambda pair: pair[0], default=None)
        return best if best is not None and best[0] < math.inf else None

    def solve(order: list[int]) -> dict[int, tuple] | None:
        chosen: dict[int, tuple] = {}
        for index in order:
            found = cheapest(index, list(chosen.values()))
            if found is None:
                return None
            chosen[index] = found[1]
        # Repair: re-place each label in the cheapest slot the others leave it, until nothing moves.
        for _ in range(REPAIR_PASSES):
            moved = False
            for index in order:
                others = [slot for other, slot in chosen.items() if other != index]
                found = cheapest(index, others)
                if found is not None and found[0] < price(chosen[index], others) - 1e-9:
                    chosen[index], moved = found[1], True
            if not moved:
                break
        return chosen

    def total(solution: dict[int, tuple]) -> float:
        return sum(price(slot, [o for j, o in solution.items() if j != i]) for i, slot in solution.items())

    by_rate = sorted(range(len(labels)), key=lambda i: -labels[i]["rate"])
    by_x = sorted(range(len(labels)), key=lambda i: (labels[i]["mid"], -labels[i]["rate"]))
    orders = [by_rate, by_rate[::-1], by_x, by_x[::-1]]
    solutions = [solution for solution in (solve(order) for order in orders) if solution is not None]
    if not solutions:
        return {}, [f"{society} {period}" for society, period in (label["key"] for label in labels)]
    best = min(solutions, key=total)

    placements: dict[tuple[str, str], tuple[list[tuple[str, float]], float, float, str, float, float]] = {}
    for index, (_, _, anchor_x, y, alignment, _) in best.items():
        label = labels[index]
        mark_x, mark_y = label["mid"], label["rate"]
        placements[label["key"]] = (label["runs"], anchor_x, y, alignment, mark_x, mark_y)

    # How far the search had to push, and what it could not avoid, so a run that only just fits is
    # visible rather than silent.
    drifts = sorted((abs(y - rate) for _, _, y, _, _, rate in placements.values()), reverse=True)
    leaders = [slot[5] for slot in best.values() if slot[5] is not None]
    crossings = sum(_segments_cross(a, b) for i, a in enumerate(leaders) for b in leaders[i + 1 :]) + sum(
        _segment_hits_box(leader, slot[1]) for leader in leaders for slot in best.values() if slot[5] is not leader
    )
    paths.log.info(
        f"Placed {len(placements)} of {len(labels)} society labels; largest drift from a mark "
        f"{drifts[0]:.1f}pp, median {drifts[len(drifts) // 2]:.1f}pp, "
        f"{len(leaders)} needing a leader, {crossings} leader crossings, "
        f"{sum(_segment_hits_box(segment, slot[1]) for slot in best.values() for segment in segments or [])} "
        "labels on a faded line"
    )
    return placements, []


def _segment_hits_box(segment, box) -> bool:
    """Whether a straight segment passes through a (x0, y0, x1, y1) box, in data coordinates."""
    (ax_, ay), (bx, by) = segment
    x0, y0, x1, y1 = box
    if x0 < ax_ < x1 and y0 < ay < y1 or x0 < bx < x1 and y0 < by < y1:
        return True
    corners = [(x0, y0), (x1, y0), (x1, y1), (x0, y1)]
    return any(_segments_cross(segment, (corners[i], corners[(i + 1) % 4])) for i in range(4))


def _px_distance(ax, a: tuple[float, float], b: tuple[float, float]) -> float:
    """The distance between two data points, in template pixels."""
    return math.hypot(_data_x_to_px(ax, a[0] - b[0]), (a[1] - b[1]) / _px_to_data_y(ax, 1.0))


def _box_around(ax, point: tuple[float, float], radius_px: float) -> tuple[float, float, float, float]:
    """A square box `radius_px` template pixels either side of a data point."""
    dx, dy = _px_to_data_x(ax, radius_px), _px_to_data_y(ax, radius_px)
    return (point[0] - dx, point[1] - dy, point[0] + dx, point[1] + dy)


def _segment_x_max(segment, y_low: float, y_high: float) -> float | None:
    """The segment's rightmost x within a band of y, or None when it does not reach the band."""
    (x0, y0), (x1, y1) = segment
    if y0 == y1:
        return max(x0, x1) if y_low <= y0 <= y_high else None
    lo, hi = max(y_low, min(y0, y1)), min(y_high, max(y0, y1))
    if lo > hi:
        return None
    at = [x0 + (x1 - x0) * (y - y0) / (y1 - y0) for y in (lo, hi)]
    return max(at)


def _segments_cross(first, second) -> bool:
    """Whether two straight segments cross, touching ends excluded."""

    def side(a, b, c) -> float:
        return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])

    (p1, p2), (p3, p4) = first, second
    d1, d2, d3, d4 = side(p3, p4, p1), side(p3, p4, p2), side(p1, p2, p3), side(p1, p2, p4)
    return d1 * d2 < 0 and d3 * d4 < 0


def reserve_drawn_areas(
    ax,
    tb_historical: Table,
    tb_global: Table,
    rule_span: tuple[float, float],
    historical_mean: float,
    hunter_gatherer_x: float,
    hunter_gatherer_mean: float,
    hunter_gatherer_label: list[tuple[str, float]],
) -> tuple[list[tuple[float, float, float, float]], dict, list[tuple[float, float, float, float]]]:
    """Boxes the society labels must not land on: every mark, the two average rules and their labels,
    and the global series with the labels hanging off it.

    Returns the boxes alongside a lookup of each mark's own box, because a label must not be blocked
    by the mark it names - see `place_labels`.

    The marks matter as much as the rest. Eleven of the twenty-one sit between 1600 and 1900, so a
    label placed beside its own mark runs straight over its neighbours' unless they are reserved -
    which is what the first render did.
    """
    height = _px_to_data_y(ax, LINE_SPACING * _points(LAYOUT["label_font_px"]) / POINTS_PER_PIXEL)
    body_height = _px_to_data_y(ax, LINE_SPACING * LAYOUT["body_fontsize"] / POINTS_PER_PIXEL)
    marker_half_x = _px_to_data_x(ax, MARKER_CLEARANCE_PX)
    marker_half_y = _px_to_data_y(ax, MARKER_CLEARANCE_PX)
    # The historical average's label, measured in the weight it is drawn in.
    mean_lines = historical_mean_label(historical_mean, len(tb_historical)).split("\n")
    mean_width_px = max(
        _measure_px(line, _points(LAYOUT["label_font_px"]), _weight("annotation__historical-mean"))
        for line in mean_lines
    )
    mean_half_x = _px_to_data_x(ax, mean_width_px / 2 + LABEL_GAP_PX)

    own_marks = {
        (float(mid), float(rate)): (
            mid - marker_half_x,
            rate - marker_half_y,
            mid + marker_half_x,
            rate + marker_half_y,
        )
        for mid, rate in zip(tb_historical["period_mid"], tb_historical["share_dying_before_15"])
    }
    reserved = list(own_marks.values())
    # The two average labels, which no leader may cross either (see `place_labels`).
    mean_label_top = historical_mean - AVERAGE_LABEL_DROP
    text_boxes = [
        (
            (rule_span[0] + rule_span[1]) / 2 - mean_half_x,
            mean_label_top - 2 * height,
            (rule_span[0] + rule_span[1]) / 2 + mean_half_x,
            mean_label_top,
        ),
    ]
    reserved += [
        # The historical average rule, and the two lines of label under its middle.
        (rule_span[0], historical_mean - height, rule_span[1], historical_mean + height / 2),
        text_boxes[0],
        # The hunter-gatherer rule and its label, measured: the label hangs AVERAGE_LABEL_DROP below the
        # rule, centred under the marker, one line per entry.
        (
            hunter_gatherer_x
            - _px_to_data_x(
                ax,
                block_width_px(hunter_gatherer_label, _weight("annotation__hunter-gatherer-mean")) / 2 + LABEL_GAP_PX,
            ),
            hunter_gatherer_mean
            - AVERAGE_LABEL_DROP
            - sum(_px_to_data_y(ax, LINE_SPACING * size / POINTS_PER_PIXEL) for _, size in hunter_gatherer_label),
            hunter_gatherer_x
            + _px_to_data_x(
                ax,
                block_width_px(hunter_gatherer_label, _weight("annotation__hunter-gatherer-mean")) / 2 + LABEL_GAP_PX,
            ),
            hunter_gatherer_mean + height / 2,
        ),
    ]

    # The global series, as a corridor around the line, plus the column its four labels occupy.
    #
    # That column is to the RIGHT of the series - `draw_global_series` hangs every one of them off
    # `anchor + gap` - and this reserve used to describe a column to its *left*, from where the labels
    # sat before they were moved. A stale reserve is worse than a missing one: it fenced off the empty
    # band between the pre-modern cluster and the modern line, which is exactly the room the lowest
    # society labels need, while leaving the space the labels really use unprotected.
    years = tb_global["year"].to_numpy()
    rates = tb_global["share_dying_before_15"].to_numpy()
    corridor = _px_to_data_x(ax, 6)
    for year, rate in zip(years, rates):
        reserved.append(
            (float(year) - corridor, float(rate) - height / 2, float(year) + corridor, float(rate) + height / 2)
        )
    reserved.append((float(years[0]), 0.0, ax.get_xlim()[1], float(rates[0]) + 2 * body_height))
    text_boxes.append(reserved[-1])
    return reserved, own_marks, text_boxes


def wrap_to_content_width(text: str, layout: dict, fontsize: float) -> str:
    """Wrap text to fill the content width between the template's side margins.

    Lines are built greedily against the *measured* width of the rendered glyphs rather than a
    character count, which systematically under-fills.
    """
    max_points = (layout["size"][0] - 2 * layout["margin"]) * POINTS_PER_PIXEL
    lines: list[str] = []
    current = ""
    for word in text.split():
        candidate = f"{current} {word}".strip()
        if current and _measure_points(candidate, fontsize) > max_points:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return "\n".join(lines)


def subtitle_slot_px(title_lines: int) -> float:
    """The subtitle's width in the frame: cropped clear of the logo under a one-line title, full otherwise."""
    content_px = LAYOUT["size"][0] - 2 * LAYOUT["margin"]
    if title_lines == 1:
        return LAYOUT["logo_x"] - LAYOUT["subtitle_logo_clearance_px"] - LAYOUT["margin"]
    return content_px


def wrap_subtitle(text: str, slot_px: float, fontsize: float) -> str:
    """Wrap the subtitle into full lines, as the static-viz guidance asks.

    Three rules, in order of precedence. Wrap to the fewest lines the slot allows. Start each sentence
    on a new line wherever that costs no extra line. And when the last line is shorter than
    SUBTITLE_MIN_LAST_LINE of the slot, narrow the wrap until it is not, which moves words down from
    every line above rather than from the one just before it. The frame is given the same breaks as
    explicit newlines, so Figma's own wrap cannot move them.
    """
    greedy = _greedy_wrap(text, slot_px, fontsize)
    sentences = [sentence for sentence in text.replace(". ", ".\n").split("\n") if sentence]
    by_sentence = [line for sentence in sentences for line in _greedy_wrap(sentence, slot_px, fontsize)]
    lines = by_sentence if len(by_sentence) == len(greedy) else greedy
    if len(lines) > 1 and lines is greedy:
        width = slot_px
        while _measure_px(lines[-1], fontsize) < SUBTITLE_MIN_LAST_LINE * slot_px:
            width -= 1
            narrower = _greedy_wrap(text, width, fontsize)
            if len(narrower) > len(greedy):
                break
            lines = narrower
    return "\n".join(lines)


def _balanced_wrap(text: str, width_px: float, fontsize: float) -> list[str]:
    """Wrap to the fewest lines that fit, then narrow until the last line is no widow.

    A two-line title ending on one word ("child / mortality") reads as a mistake; narrowing the wrap
    moves words down until the last line holds at least SUBTITLE_MIN_LAST_LINE of the width.
    """
    lines = _greedy_wrap(text, width_px, fontsize)
    width = width_px
    while len(lines) > 1 and _measure_px(lines[-1], fontsize) < SUBTITLE_MIN_LAST_LINE * width_px:
        width -= 1
        narrower = _greedy_wrap(text, width, fontsize)
        if len(narrower) > len(lines):
            break
        lines = narrower
    return lines


def _greedy_wrap(text: str, width_px: float, fontsize: float) -> list[str]:
    """Fill each line with as many words as fit the width, measured on the rendered glyphs."""
    lines: list[str] = []
    current = ""
    for word in text.split():
        candidate = f"{current} {word}".strip()
        if current and _measure_px(candidate, fontsize) > width_px:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return lines


def _highest_label(highest: Table) -> str:
    """Name every country at the highest rate, as rounded on the chart: garden keeps all that round to it."""
    countries = highest.sort_values("share_dying_before_15", ascending=False)["country"].tolist()
    rate = _round_half_up(float(highest["share_dying_before_15"].max()))
    if len(countries) == 1:
        return f"{countries[0]} has the highest\nrate: {rate}%"
    named = (
        f"{countries[0]} and {countries[1]}"
        if len(countries) == 2
        else f"{', '.join(countries[:-1])}, and {countries[-1]}"
    )
    # Three short lines: the names take the first, so the block is no wider than the other labels in the
    # margin, which is what sets the plot's right edge.
    return f"{named}\nhave the highest\nrate: {rate}%"


def _lowest_label(lowest: Table) -> str:
    """Name the countries at the lowest rate, as the published chart did.

    Several countries round to the same tenth of a percentage point, and how many depends on the year.
    The label names up to the layout's `lowest_named` of them, lowest first, and says "and others" when more share the
    rate, so it never implies the named ones are the only ones. Two lines, because the block sits under
    the global series, left of its mark, and a third would reach up to the line. The ranking leaves out
    countries under garden's population floor, where microstates such as San Marino and Luxembourg have
    lower rates; the chart does not state the floor.
    """
    countries = lowest.sort_values("share_dying_before_15")["country"].tolist()
    rate = float(lowest["share_dying_before_15"].min())
    named = countries[: LAYOUT["lowest_named"]]
    if LAYOUT["lowest_one_line"]:
        others = ", and others" if len(countries) > len(named) else ""
        # "Lowest", not "Lowest rate": the one word is what lets three names fit on the line.
        return f"Lowest: {', '.join(named)}{others}, {rate:.1f}%"
    if len(countries) > len(named):
        return f"{', '.join(named)}, and others\nhave the lowest rate: {rate:.1f}%"
    if len(named) > 2:
        return f"{', '.join(named[:-1])}, and {named[-1]}\nhave the lowest rate: {rate:.1f}%"
    if len(named) == 2:
        return f"{named[0]} and {named[1]}\nhave the lowest rate: {rate:.1f}%"
    return f"{named[0]} has the\nlowest rate: {rate:.1f}%"


def _lines(text: str) -> int:
    """How many lines a wrapped block occupies."""
    return text.count("\n") + 1


def _cap_half_px(fontsize: float) -> float:
    """Half a cap height at this size, in template pixels.

    What turns a row's centre into a baseline. Measured off a digit, which has no descender, so lines
    with and without one land on the same baseline.
    """
    extents = TextPath((0, 0), "0", prop=FontProperties(size=fontsize)).get_extents()
    return extents.ymax / 2 / POINTS_PER_PIXEL


def _points(template_px: float) -> float:
    """A size in template pixels, as points. A template pixel is 0.72pt."""
    return template_px * POINTS_PER_PIXEL


def _round_half_up(value: float) -> int:
    """Round to the nearest whole number, with .5 going up.

    Not `round()` and not `f"{value:.0f}"`, both of which round a tie to the even number: Wari's 52.5%
    would print as 52%, where the source's own convention - and the published chart - give 53%. Three
    of the twenty-one rates land exactly on a half.
    """
    return math.floor(value + 0.5)


def _measure_points(text: str, fontsize: float, weight: str = "normal") -> float:
    """Width of one line of rendered text, in points."""
    if not text.strip():
        return 0.0
    return TextPath((0, 0), text, prop=FontProperties(size=fontsize, weight=weight)).get_extents().width


def _measure_px(text: str, fontsize: float, weight: str = "normal") -> float:
    """Width of one line of rendered text, in template pixels."""
    return _measure_points(text, fontsize, weight) / POINTS_PER_PIXEL


def _weight(gid: str) -> str:
    """The font weight a label is drawn in: bold for the four in BOLD_LABELS."""
    return "bold" if gid in BOLD_LABELS else "normal"


def _px_to_data_x(ax, value_px: float) -> float:
    """Template pixels as a span on the x axis.

    The plot's size is read back off the axes rather than recomputed from the template rows: the band
    depends on how many lines the title, subtitle and note actually wrapped to, so any figure derived
    from the rows alone drifts as soon as a wording change reflows one of them - and a label box built
    from a drifted conversion clears its neighbour in the arithmetic but not on the page.
    """
    x_min, x_max = ax.get_xlim()
    width_px = ax.get_position().width * LAYOUT["size"][0]
    return value_px / width_px * (x_max - x_min)


def _data_x_to_px(ax, value_years: float) -> float:
    """A span on the x axis, in template pixels."""
    x_min, x_max = ax.get_xlim()
    return value_years / (x_max - x_min) * ax.get_position().width * LAYOUT["size"][0]


def _px_to_data_y(ax, value_px: float) -> float:
    """Template pixels as a span on the y axis."""
    y_min, y_max = ax.get_ylim()
    height_px = ax.get_position().height * LAYOUT["size"][1]
    return value_px / height_px * (y_max - y_min)


def _step_toward(ax, start: tuple[float, float], end: tuple[float, float], distance_px: float) -> tuple[float, float]:
    """The point `distance_px` template pixels from `start` towards `end`, in data coordinates."""
    dx_px = _data_x_to_px(ax, end[0] - start[0])
    dy_px = (end[1] - start[1]) / _px_to_data_y(ax, 1.0)
    length = math.hypot(dx_px, dy_px)
    if length == 0:
        return start
    return (
        start[0] + _px_to_data_x(ax, dx_px / length * distance_px),
        start[1] + _px_to_data_y(ax, dy_px / length * distance_px),
    )


def _overlaps(a: tuple[float, float, float, float], b: tuple[float, float, float, float]) -> bool:
    """Whether two (x0, y0, x1, y1) boxes intersect."""
    return a[0] < b[2] and b[0] < a[2] and a[1] < b[3] and b[1] < a[3]


def _slug(text: str) -> str:
    """A layer name Figma can show, from a label."""
    keep = [character.lower() if character.isalnum() else "-" for character in text]
    return "".join(keep).strip("-").replace("---", "-").replace("--", "-")
