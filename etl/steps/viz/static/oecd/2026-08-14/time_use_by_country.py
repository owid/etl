"""Draw the 'How do people spend their time?' chart from the OECD Time Use Database.

One row per country, splitting the 1440 minutes of a day into the OECD's four top-level categories —
paid work or study, unpaid work, personal care, leisure, with the two kinds of work side by side —
ranked by the leading segment, paid work or study, as the original chart by Esteban Ortiz-Ospina ranked
it (see `sort_rows`).

**Four categories, not the source's ten display groups**, and that is the substantive decision in this
step: the ten resolve more than the harmonization supports. Measured across the source's countries, the
residual buckets *inside* each category vary two- to threefold (other unpaid work runs 39 minutes in
France to 132 in Ireland) while the categories themselves vary far less — personal care is 665 minutes
+/- 31. Aggregating takes the mean coefficient of variation across segments from 0.22 to 0.12, so most
of what the finer split resolves is where each survey drew its coding lines. The workings are in
`ai/time_use_comparability/`. A ten-group version was built and dropped; if the aggregation outlives
this step, move the sums into garden so the four categories are in the catalog.

**Each of the four IS one of the source's own top-level categories**, so nothing is aggregated here
beyond a single addition. Codes 1, 3 and 4 are read straight off garden's `time_use` table as
`paid_work_or_study`, `personal_care` and `leisure`; "Unpaid work" is code 2 plus code 5, the source's
small religious/civic/uncategorized bucket, which is a presentation choice and so belongs here rather
than in the catalog, and which the Note spells out (`build_note`). A ten-display-group table used to sit in between and was summed back
up to these same numbers, which is a detour: it reconstructed the source's own totals to within
3e-05 minutes, and no chart used any of its 33 indicators.

**25 countries over 2010-2024**: the 26 garden publishes, less Mexico. The survey-year cutoff and the
reasoning behind it live beside `EARLIEST_SURVEY_YEAR` in `data://garden/oecd/2026-08-14/time_use`, and
this step does not filter by year again — a second filter would be dead code that reads as the live one.
Mexico is dropped here, not in garden, because it is a presentation call for one chart: the OECD flags its
estimates as not fully comparable, it is the only charted country so flagged, and it would otherwise rank
second on the leading segment with a footnote attached (see `NOT_COMPARABLE`).

Values are written inside segments wide enough to hold them, in hours and minutes, left-aligned at each
segment's start (the last segment's right-aligned at the bar's end), with a 1px gap of canvas between
segments. Survey years differ by country, so each country label carries its year — the original's
surveys spanned a narrower window and it named none of them. On desktop the name and the year take a
line each, the name in bold.

The legend is the subtitle: its last sentence names the four categories in bar order, each in bold and
in its segment's colour (`subtitle_tokens`), on lines of its own where that costs no extra line
(`wrap_runs`). On desktop, what each category holds then reads as an annotation rather than as part of
a legend: a two-line run-in list over the top row, in gray, with a curved arrow down to its segment.
Each block starts centred over its segment and is pushed sideways only as far as it must to clear its
neighbours and stay in the content column (`key_blocks`). The mobile frame is too narrow for the lists
and carries the coloured subtitle alone.

The palette, the two-line country labels, the segment gaps, the wider bar spacing, the taller desktop
frame, and on mobile the column of years against the bars and the header and footer sizes are the design
team's rework of both frames. The coloured-subtitle legend, the annotations, the bar order and the Note's
wording follow a later editorial review of that rework.

Two frames are emitted: 850x1162 desktop, from the vertical static-chart template run 67px taller, and
a mobile frame from the mobile template, also run taller, so the wider bar spacing does not thin the
bars. Fonts and the logo come from the templates and are deliberately not set here. Colors *are* set here, unlike the retired
ten-group charts, which left them to Figma as seaborn placeholders: the reason for a placeholder is
that a font cannot be reproduced on this machine, and a color can, so naming the library colors makes
the render a true preview of the frame (see `MAIN_CATEGORY_GROUPS`). What this step fixes is the data,
the structure — which text slots exist, in what order — the proportions, and the row layout.

Figma handoff — a recipe, not a record
--------------------------------------
File `Charts (2026)`, key `s6Sv60bakebRRW2TxsMQbF`:
https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-

- Page **20260817 How do people spend their time? (Pablo A)**, `25524:5` —
  https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=25524-5
  Dated when the page was first placed, not when it was last refreshed, and it sits among the dated
  chart pages after the divider.
- Frame **`how-do-people-spend-their-time`**, `29442:11` (850x1162) —
  https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=29442-11
  A clone of `Static Chart Template_Vertical` (`5332:93`, 850x1095) run 67px taller with its footer
  re-pinned to the bottom margin, at x=1000, with its unstyled import parked at x=70 to the LEFT so the
  page reads original then edited.
- Frame **`how-do-people-spend-their-time-mobile`**, `29611:8` (540x884) —
  https://www.figma.com/design/s6Sv60bakebRRW2TxsMQbF/Charts--2026-?node-id=29611-8
  A clone of `Static Chart Template_Mobile (example 2)` (`24590:32`, 540x824) run 60px taller, at
  x=2550, its own unstyled import parked at x=1930. The published 2023 image sits leftmost, at x=-860.

**On the site it is the static viz `how-do-people-spend-their-time`** (Admin → Static viz), holding
`how-do-people-spend-their-time-2026-12-07.png` (desktop) and
`how-do-people-spend-their-time-mobile-2026-12-07.png`, and
shown by a `{.static-viz}` block on the Time Use topic page (ourworldindata.org/time-use). A refresh
uploads new PNGs under new filenames and edits this entry, keeping its name, so the block picks them up;
`/create-static-viz` → `reference/PUBLISHING.md` has the steps.

**The node ids are a convenience; the frame NAME is the durable join.** It is the kebab-case slug the
website exports the PNG by, so it is the one string shared by the layer panel, the exported file and
this step — and re-cloning a rebuilt template mints new ids, which is exactly when someone comes
looking. Search the file for the name before trusting an id.

**Re-verify the templates before cloning** — `/create-figma-chart`'s `scripts/verify_templates.js`,
one `use_figma` call, `ok`/`DRIFT` verdict. The design team edits these frames in place and has: the
2026-08 rebuild dropped the header wrappers' inner padding (`origin_y` 16.216 -> 16) and moved the logo
out of the title row into a sibling on *both* families, which is what `logo_px: 0` and the derived
70px header bottom in `template_text` now encode. A step laid out against the previous generation
still renders and still passes every contract check; it just no longer matches the frame.

**A frame whose GEOMETRY has not changed does not need re-importing — recolour it in place.** Prove
it first, and the proof is cheap: harvest the frame's named groups and every text run, and compare
against the freshly rendered SVG (the twelve template slots the restyle drops are the only expected
difference). Identical on both counts means the frame is the same render and only the paint differs,
which is a two-minute pass instead of the whole import-restyle-crop-snap sequence. That is how the D2
palette reached the desktop frame. Two things the pass has to get right: the SVG's `opacity` sits on
the imported LEAF rather than on the group that names it (set it on the group and it multiplies with
the leaf's own, halving the bar), and a bound style OVERRIDES the local fill, so a node whose target
is unbound must be unbound with `setFillStyleIdAsync("")` — this palette flips which in-bar labels are
white, and without that the flipped ones keep their `Text/Gray 100` binding and go on rendering grey
behind a dead local fill.

**Drive the recolour from the render, not from a table typed beside it.** Every group the step names
carries the fill the step chose, so parse the SVG for `gid -> (hex, opacity)` and look the library
style up by hex. Parse it as XML: a `<g id="...">(.*?)</g>` regex silently skips a group whose
predecessor nested one, which produced a plausible-looking table with 255 of 256 rows.

**Getting the SVG in.** `upload_assets` + POST the file (never `createNodeFromSvg`, which rasterizes
text). Two copies per frame where the reference copy earns its place: one to style, one to park. The
import lands on the file's *currently open page*, which is the **Cover** unless a `use_figma` call has
just set the page — so fetch it by the returned `placedOnNodeId`, `appendChild` it onto the target
page, and sweep the landing page afterwards. It arrives as a FRAME sized to the SVG canvas, which is
0.96x the template, so the rescale is exact and needs no bbox arithmetic: `frame.width / import.width`
(850/816 = 1.0417). Then drop the step's own copies of the template's slots by
prefix — `title`, `subtitle`, `note`, `data-source`, `tagline`, `license-*` — because the clone's
wrappers carry those, and a slot emitted as runs is `license-0 ... license-5`.

Then **delete matplotlib's figure patch** (`figure_1/patch_1`), which is frame-sized and carries
`fills: []`. It paints nothing, so the skill's restyle pass leaves it alone by design and no screenshot
can show it — but its bounding box is the whole canvas, which makes every box- and band-based check in
`verify_page.js` measure the artboard instead of the plot and report three failures that are not there.
Keep the guard the skill's pass uses: strip it only when nothing under it is painted.

**Pin every descendant's constraints to MIN/MIN before resizing the chart frame.** This frame KEEPS
its import frame, which is a deliberate departure from `/create-figma-chart`'s "bin the import frame"
— the frame is what makes the plot grabbable as a unit — and the crop below therefore resizes it. An
SVG import arrives with `SCALE/SCALE` on every descendant (269 of 269, measured), and `resize()`
applies them: it stretches each text box through its constraint and rewraps all 152 labels, "Paid work
or study" onto two lines, every country label split from its year, every value split from its unit. The
call succeeds, so nothing tells you; only a screenshot does. `rescale()` is safe and needs no pin — it
scales type with geometry by design.

**Crop the chart frame to the plot's own ink** once the restyle is done — `x`/`y` onto the ink, resize
to it, and shift the children back by the same offset, with clipping left off. The import arrives the
size of the SVG canvas, which is the artboard, and a frame that size has no box to show: hovering the
plot highlights a rectangle identical to the artboard's, so there is no way to see or grab the plot as
a unit, and `verify_page.js`'s box-alignment and gap rows measure the canvas and report negative
insets. Cropping moves nothing on the canvas — measured at max channel difference 0 across the frame. Then
**snap each side that lands within a pixel of the header's content column onto it**, moving the
children back so no ink shifts: a TEXT node's box carries its advance width rather than its glyphs, so
cropping to ink alone left this frame at 15.92..833.88 against a 16..834 column and `box-alignment`,
which measures to 0.05, failed on 0.08px of font metrics. Compute the target edge and set it, rather
than nudging the ink offsets and deriving the edge: a nudge in the wrong direction puts the left edge
at 15.83, which reads as a rounding artifact rather than as the sign error it is. Leave the parked unstyled copy at full
canvas size and untouched: it is there to be compared against the export.

**No font pass, and no anchor pass.** The SVG names Lato first (`EMITTED_FONT_STACK`), so the import
arrives as Lato Regular/Bold — verified 156/8 on arrival — and the passes that exist to change the
face and undo the drift it causes have nothing to do. Read the faces before assuming it: an import
that comes in as Inter means the stack did not survive to the file.

**Switch the import frame's fill ON**, to the clone's own canvas paint and its bound style.
An import arrives with a `SOLID` fill marked `visible: false`, and a frame with no visible fill is not a
hit target over its empty area — so hovering the plot highlights nothing and the chart is reachable only
from the layer panel, which is the second way these frames feel unlike the template. It costs no pixel:
with the chart at the bottom of the z-order the clone's identical cream sits beneath it.

**Put the chart at the BOTTOM of the frame's z-order** — `frame.insertChild(0, chart)`, not
`appendChild` — and this is a usability requirement rather than a visual one. The import is a frame the
size of the whole artboard, so appended last it covers the header and footer, and every double-click on
the subtitle or the Note descends into the import's nested groups instead of selecting the text. Below
them, a click over the subtitle lands on the header wrapper and the text is one double-click away, as it
is in the template, while bars and annotations still resolve to the chart. Nothing moves: the frame is
pixel-identical either way (checked, max channel difference 0), because the header and footer wrappers
carry no fill and the figure patch is already gone.

**Text slots.** Rebind the template's text STYLE where a slot has one — a single-face slot like the
subtitle carries `S:bd2b46c8f1ae73...`, which owns family, size and line height, and re-applying the
face by hand with `setRangeFontName`/`setRangeFontSize` leaves the text looking right and the binding
gone. `diff_against_template.js` is what catches it (`header[1] style (unbound) != template`); a
screenshot cannot. Use `setTextStyleIdAsync` and let the style supply all three. The subtitle is the
exception now: bind its style first, then colour and embolden the four category names by range
(`setRangeFills` with the `Default Palette/*` style, `setRangeFontName` to Lato Bold), so the base style
still owns family, size and line height. A multi-run slot like the Note cannot be fully style-bound — a bolded range and a style binding are exclusive — so those
keep the per-run recipe: setting `characters` gives the WHOLE string the face of the old first
character, so re-apply **every** run's face, not only the bold ones — the runs that silently go wrong are the
*non-bold* ones. Three of the four footer rows shipped entirely bold from a pass that re-applied the
bold ranges and trusted the rest, and a screenshot does not show it; `/create-figma-chart`'s
`diff_against_template.js` does. The template's own faces are Bold(0-5) + Medium(5-6) + Regular for the
Note, Bold(0-12) + Regular for the source, Bold(0-18) + Medium for the tagline, and Medium with Bold on
`CC-BY` and each name for the licence:

| Slot | Fills with | Bold |
|---|---|---|
| Title | `TITLE` | whole line (Playfair Display SemiBold, from the template) |
| Subtitle | the layout's `subtitle`, years and categories filled, with the step's line breaks | each category name, in its segment's `Default Palette/*` colour |
| `Note:` | `build_note` | the `Note:` label |
| `Data source:` | `build_source_citation` | the `Data source:` label |
| Tagline | `TAGLINE` | `OurWorldinData.org` |
| License | `license_runs()` | `CC-BY` and each author's name |

**In-plot restyle.** There is no font pass and no anchor pass: the SVG names Lato first
(`EMITTED_FONT_STACK`), so the import arrives in the template's face and nothing needs re-setting —
which also removes the drift the anchor pass existed to undo, since a face change moves a label by half
its width change. Read the faces on arrival before trusting that; an import in **Inter** means the
stack did not survive to the file, and then the old recipe applies (record each node's own
`textAlignHorizontal`, set every run to Lato, put each node back on its anchor — in that order, because
the middle step invalidates the first). The 25 country labels and the four annotation lists take
`Text/Gray 80`; the arrows keep the gray the step draws them in.

**Colors**, bound as library styles rather than pasted as hexes: `Default Palette/Dark Copper`,
`Dark Olive Green`, `Midnight Blue` and `Maroon`, for the bars and the subtitle's category names alike. Bars carry `SEGMENT_ALPHA` as *node* opacity, not paint opacity, so the binding survives; the
names are full strength. Value labels are white on all four, which is what `value_label_color` picks
measured against the composited fill at `SEGMENT_ALPHA`, and they stay unbound. Bind whatever hex the
SVG carries rather than a colour named here — the step measures it and this comment cannot.

**Re-import with `/create-figma-chart`'s `restyle_static_import.js`, one job per frame with
`inheritStyles: true` and `reflowLegend: false`, and `families: []`.** It binds every colour in the new
render to the library style the frame's current chart carries, which covers the fill-plus-darker-text
pairs above that the script's `families` model has no place for. Its report must come back with empty
`leftAsImported` and `orphanedBindings`: anything listed there is a style to rebind by hand. Keep
`reflowLegend` off: it re-lays a row of runs from the leftmost, which collides runs the step already
spaced by measured advance. Desktop
and mobile go in one call, since they share a page; it also replaces each frame's parked reference copy.
The template text slots are not touched by it, so a copy change still means editing them in the frame.
A render that CHANGES a colour cannot inherit: the old chart never bound the new hex, and the script
refuses. Inheritance is keyed by colour AND kind, so a shape in a colour the old chart only used for
text is refused the same way — and that is the desktop frame's standing case: its chart carries house
arrows (below) rather than the step's, so the step's arrow shapes never have an old binding to join.
Run the DESKTOP job with `inheritStyles: false`, `families: []` and `bodyTextParent:
/(__label(-year)?$)|(^key__.*-members(-line\d+)?$)/` (country labels, years and lists to the body
style), then bind each palette hex on the `__main-*` bars to its `Default Palette/*` style (the import
already carries `SEGMENT_ALPHA` as node opacity, so there is none to move). The MOBILE job inherits
(`inheritStyles: true`); its one orphaned binding, the old chip legend's annotation style, is expected.

After the restyle, **snap the chart box onto the 16..834 column and centre it in the band**, moving the
children back so no ink shifts. The country labels' boxes end short of the margin in Lato (left edge
18.66 against 16), which `verify_page.js`'s `box-alignment` fails, and its `gap` row wants the band's
spare height split evenly above and below.

**Then merge each desktop annotation into one text node**, which an SVG cannot carry, with
`/owid-staff:create-figma-chart`'s `scripts/group_text_blocks.js`, run after the restyle and again after
every re-import (it replaces `chart`, and the containers with it). One block per category, the arrow
left as imported:

    {"name": "key__<slug>", "direction": "VERTICAL", "itemSpacing": 0, "align": "MIN", "anchorY": "bottom",
     "children": [{"merge": "key__<slug>-members", "lineHeight": 16}]}

with `"align": "MAX"` for `leisure`, the right-aligned last block. Mobile has no annotations.

**Then swap the step's four arrows for house arrows**, with `/owid-staff:create-figma-chart`'s
`scripts/aim_house_arrow.js`, one job per arrow in one call. The step draws each arrow as a curve
(`key__<slug>-arrow`) and a dart (`key__<slug>-arrow-head`) to the house geometry, so it previews the
frame; the house arrow is the library's own dart and 1px curve, bound to `Data Insights/Annotations`.
Read each import's tail (the curve's start), control (the cubic's `(3(c1 + c2) - S - E) / 4`) and tip
(the dart's vertex farthest from its centroid), and pass them with `name: annotation__arrow-<slug>` and
`replaceIds` the curve and the dart. Pass the CHART's id as both `frameId` and `parentId`, with the
points in the chart's own coordinates: `chart` is a clipping frame, not a group, and the script refuses
points given in the outer frame's coordinates (the dart lands off by the chart's offset). Two gate rows
are standing REVIEWs, both by design: `arrow-length`, since these arrows are shorter than the library's
(see `KEY_BAR_SPACE`), and `arrow-variety` for the two hooks, which share a shape at different lengths.

**On mobile, the Note then moves out of `chart` into the footer**, as the footer's first child: one Lato
12 text joined from the `chart__note*` runs, `Note:` set bold, `Text/Gray 70`, width FILL and line height
auto. Crop `chart` to its children's boxes and re-pin the footer to the 16px bottom margin. Left in the chart, the imported runs keep this
step's ink-tight boxes, and the gap to `Data source:` no longer matches the gap between the footer's own
rows. A re-import deletes the `chart__note*` runs from the copy to be styled before the restyle, since
the footer already holds the Note; when the Note's wording changed, set the footer row's text by hand
(`Note:` Bold, the rest Regular) and re-pin the footer to the bottom margin before the restyle, so the
fit measures the band the new Note leaves.

**The mobile frame's own slots carry the design team's sizes**, which the template's styles do not: the
header at y=12 with a 4px gap, the title at 24px and the subtitle at 15px (line height auto); the
footer's two rows at 12px with a 4px gap, ending on the 16px bottom margin. The subtitle's box runs the
full 508px (FILL), and the step's explicit line breaks keep its first line, the only one beside the logo,
24px clear of it (`subtitle_under_logo`). `verify_page.js`'s `subtitle-logo-clearance` measures the box,
not the line, so it FAILs on this frame by design. A rebuild clones the frame, which keeps them, and needs only the chart
re-imported.

**The gate's standing findings**, each accepted rather than open: the template's own 11px tagline and
licence rows (`text-floor`, desktop); the two-author licence run (`diff_against_template`, mobile).
`color_audit.py --separated` on the four composited fills fails under red-green colour-blindness
(closest: Paid work against Unpaid work, dE 8.2 for protanopia), and since the bar order now puts those
two side by side, the 1px gap and the annotations over them carry the boundary rather than hue. The
palette is the design team's call.
"""

import logging
import re
from html import escape
from math import atan2, degrees
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from matplotlib.colors import to_rgb
from matplotlib.font_manager import FontProperties, findfont
from matplotlib.patches import PathPatch, Polygon
from matplotlib.path import Path as MplPath
from matplotlib.textpath import TextPath
from owid.catalog import Table

from etl.helpers import PathFinder
from etl.viz.static import TEMPLATES, apply_svg_rcparams, export_frame

# Non-path text so the SVG stays editable in Figma, and a fixed hash salt so it is reproducible.
# Both come from `etl.viz.static`, which this step used to set by hand with the same two values.
apply_svg_rcparams()

paths = PathFinder(__file__)

MINUTES_PER_DAY = 1440

# The OECD's top-level categories, in bar order. Each carries a seaborn "deep" palette position;
# its member groups are that hue at decreasing saturation, so a family reads as one category.
#
# Seaborn on purpose: OWID's own palette and fonts are applied in Figma, where the Chart colors
# library and Lato actually live. Setting them here would also be unreproducible — matplotlib on this
# machine has neither Lato nor Playfair Display, so a step that asked for them would silently fall
# back and emit different type depending on which machine built it.
# A group's values are drawn only where this share of countries can hold one; otherwise none of them
# are. A number on a handful of rows reads as a fact about those countries rather than as the rest
# being too narrow to print — education fitted on 1 of 35 rows, and that one number said nothing.
VALUE_LABEL_COVERAGE = 0.75

# The four drawn segments. Each is one of the source's own top-level categories, so what this chart
# resolves is what the OECD itself publishes at that level.
#
# A finer ten-group version was built and dropped, and the case against it is in
# `ai/time_use_comparability/`: the residual buckets *inside* each category vary two- to threefold
# across countries (other unpaid work runs 39-132 minutes, other leisure 78-179) while the categories
# themselves vary far less (personal care is 665 +/- 31), so most of what a ten-segment split resolves
# at that level is where each survey drew its coding lines rather than how people differ. Aggregating
# takes the mean coefficient of variation across the segments from 0.22 to 0.12.
#
# These four name Chart colors library colors outright rather than seaborn placeholders: the reason for a
# placeholder is that a font cannot be reproduced here and a color can, so a render that shows the real
# ones is simply a truer preview of the frame. Figma still binds each to its library style — the hex is
# the preview, the binding is the artifact.
#
# The palette is the design team's: Default Palette's Dark Copper, Midnight Blue, Dark Olive Green and
# Maroon, all dark enough to carry WHITE values on every segment and to set each category's name in its
# own fill. Two things follow from it:
#   - Neighbouring segments no longer differ in lightness (Midnight Blue against Dark Olive Green is
#     close in grayscale), so the boundary between them is carried by a 1px gap of canvas instead
#     (`SEGMENT_GAP_PX`). That is why `check_contrast` holds the seam floors only where segments touch.
#   - White on Dark Copper measures under WCAG's 4.5:1 for body text at `SEGMENT_ALPHA`; it is pinned in
#     `CONTRAST_ALLOWANCES`, so the shortfall is re-measured on every build rather than recorded here.
#
# Which category carries which colour still follows width: Personal care is 44% of every bar, so it takes
# the recessive Midnight Blue.
#
# Bar order puts the two kinds of work side by side — paid, then unpaid — and the subtitle names the
# categories in that same order, in their colours, which is the chart's legend.
#
# `members` names what each category holds, in the source's own terms and ordered by the minutes each
# takes. Two of them are worth not "correcting" back to "Other": the OECD's 3.3 is labelled *personal,
# household, and medical services + travel related to personal care* — grooming and health, 61 min/day,
# 9% of personal care. Its 4.5 is the other way round: it stays "Hobbies & other", because per the
# country mappings on the workbook's activity sheet it holds games, hobbies, arts and crafts, reading and
# leisure travel, but also rest and relaxation (Japan, HETUS, Italy, Ireland) and computer and internet
# use (Canada, HETUS, Ireland, New Zealand) — "Hobbies" alone would mislabel it, and at 96 min/day it is
# the second-largest thing anyone does with their leisure. Unpaid work is named without "& other" and lists
# no "Other": the source's fifth top-level category (religious, civic and unclassified time, 18 min/day)
# that this chart folds into it is spelled out in the Note instead (`build_note`), where there is room to
# say what it holds.
MAIN_CATEGORY_GROUPS = [
    {
        "column": "main_paid_work_or_study",
        # The source's own code 1.
        "source_columns": ["paid_work_or_study"],
        "members": ["Paid work", "Commuting", "School or classes", "Homework"],
        "compact": True,
        # "&", not the source's "or": the segment is the sum of the two.
        "label": "Paid work & study",
        # Dark Copper.
        "color": ("hex", "#9a5129"),
        "as_hours": True,
        # The desktop annotation's line breaks. Asserted to spell out `run_in_list(members)`, so they
        # cannot drift from the members.
        "key_lines": ["Paid work, commuting, school", "or classes, homework"],
        # How its arrow leaves the list (`arrow_points`).
        "arrow": {"kind": "hook"},
    },
    {
        "column": "main_unpaid_work_and_other",
        # Code 2 plus code 5 — the only addition this chart makes. Code 5 is religious and civic
        # activities and uncategorized time, 18 min/day, too small to read as its own segment and
        # closest in kind to unpaid work; folding it is a presentation call, which is why it is here,
        # and the Note says what it holds.
        "source_columns": ["unpaid_work", "other_activities"],
        # "Household travel", not "Volunteering". Both are in here, but the list has to name the
        # biggest things, and across the charted countries household travel is a median 17 min/day
        # while volunteering is 3 — the list was naming the 7th-largest member and skipping the 4th.
        # `check_members_are_the_largest` asserts it. Spelled out, not "Travel": on its own it reads
        # as holidays, which the source counts under leisure.
        "members": ["Housework", "Childcare", "Shopping", "Household travel"],
        "compact": True,
        "as_hours": True,
        "label": "Unpaid work",
        # Dark Olive Green.
        "color": ("hex", "#18470f"),
        "key_lines": ["Housework, childcare,", "shopping, household travel"],
        "arrow": {"kind": "drop", "lean": 0, "bow": 0.22},
    },
    {
        "column": "main_personal_care",
        # The source's own code 3.
        "source_columns": ["personal_care"],
        "members": ["Sleep", "Eating & drinking", "Grooming & health"],
        "label": "Personal care",
        # Midnight Blue, recessive, which is why it takes the widest segment.
        "color": ("hex", "#00295b"),
        "as_hours": True,
        "key_lines": ["Sleep, eating & drinking,", "grooming & health"],
        "arrow": {"kind": "hook", "run": 30},
        # Compact like the rest, though it has room for the spelled-out form. One category set
        # differently from its neighbours reads as a difference in kind, and the only difference is
        # that this segment is wider.
        "compact": True,
    },
    {
        "column": "main_leisure",
        # The source's own code 4.
        "source_columns": ["leisure"],
        "members": ["TV & radio", "Seeing friends", "Sports", "Events", "Hobbies & other"],
        "compact": True,
        "as_hours": True,
        "label": "Leisure",
        # Maroon.
        "color": ("hex", "#883039"),
        "key_lines": ["TV & radio, seeing friends,", "sports, events, hobbies & other"],
        "arrow": {"kind": "drop", "lean": 10, "bow": -0.15},
    },
]

# Which source sub-activity each name in the key stands for, and which ones the key does not name.
# A five-name list is a selection, and the invariant is that it selects the *biggest* members: the key
# named volunteering (a median 3.0 min/day) while leaving household travel (17.3) unnamed, which
# `check_members_are_the_largest` now makes impossible to ship.
# `care_for_household_members` is deliberately absent: it is the parent of child and adult care, and
# counting it would double the branch.
KEY_MEMBER_COLUMNS = {
    "Paid work & study": {
        "named": {
            "Paid work": "paid_work_all_jobs",
            "Commuting": "travel_to_and_from_work_or_study",
            "School or classes": "time_in_school_or_classes",
            "Homework": "research_and_homework",
        },
        "unnamed": ["job_search", "other_paid_work_or_study_related"],
    },
    "Personal care": {
        "named": {
            "Sleep": "sleeping",
            "Eating & drinking": "eating_and_drinking",
            "Grooming & health": "other_personal_care_services",
        },
        "unnamed": [],
    },
    "Unpaid work": {
        "named": {
            "Housework": "routine_housework",
            "Childcare": "child_care",
            "Shopping": "shopping",
            "Household travel": "travel_related_to_household_activities",
        },
        "unnamed": [
            "adult_care",
            "care_for_non_household_members",
            "volunteering",
            "other_unpaid_work_activities",
            "religious_spiritual_and_civic_activities",
            "other_uncategorized_activities",
        ],
    },
    "Leisure": {
        "named": {
            "TV & radio": "tv_or_radio_at_home",
            "Seeing friends": "visiting_or_entertaining_friends",
            "Sports": "sports",
            "Events": "participating_in_or_attending_events",
            "Hobbies & other": "other_leisure_activities",
        },
        "unnamed": [],
    },
}

# One category per segment, so the key names each segment.
MAIN_CATEGORIES = [
    {
        "name": group["label"],
        "color": group["color"],
        "columns": [group["column"]],  # one drawn segment per category
        # What the segment holds, listed over its name.
        "members": group["members"],
        "key_lines": group["key_lines"],
        "arrow": group["arrow"],
    }
    for group in MAIN_CATEGORY_GROUPS
]

TITLE = "How do people spend their time?"
# One sentence for what a bar shows and over which surveys, then the chart's legend: `{categories}` is
# filled with the four category names, in bar order, each in bold and in its segment's colour
# (`subtitle_runs`). "In the OECD database" because the OECD does not refresh a country the moment it runs
# a new survey: Korea is shown at 2014 while Statistics Korea has published 2019 and 2024 rounds. "From
# {first} to {last}", not "over the period {first}–{last}": plainer, and short enough that both frames take
# the same text, the mobile frame in four lines. Chart text takes curly apostrophes (the style guide), here
# and in the Note.
SUBTITLE = (
    "Average time spent on different activities in a 24-hour day by people aged 15 to 64, according to each "
    "country’s most recent time-use survey in the OECD database from {first} to {last}. "
    "Activities are grouped into {categories}."
)

# The row labels set the width of the column they sit in, so the two longest names are shortened to
# the forms the style guide sanctions (no periods). It buys the bars 15px on desktop and 13px on
# mobile, which is the gap between these two names and the next-longest, "New Zealand".
SHORT_COUNTRY_NAMES = {"United Kingdom": "UK", "United States": "US"}

# Countries the OECD flags as "not fully comparable, due to methodological differences" (the starred
# columns of the workbook's Total sheet), left off this chart. Mexico is the only charted one: the other
# stars are age-weighting notes, or Australia, Lithuania and China, whose surveys predate garden's cutoff.
NOT_COMPARABLE = ["Mexico"]

# Credited on the license line: the original chart's author, and this refresh's. Named one by one
# because the line sets them in bold, as it does the license itself.
AUTHORS = ["Esteban Ortiz-Ospina", "Pablo Arriagada"]

TAGLINE = "OurWorldinData.org — Research and data to make progress against the world's largest problems."

# The greys the templates set on their own text slots, so a render reads like the frame it feeds.
# Every other colour here is a placeholder that Figma replaces.
TITLE_COLOR = "#2d2e2d"
TEXT_COLOR = "#5b5b5b"
FOOTER_COLOR = "#858585"
# Grapher's own GRAPHER_AREA_OPACITY_DEFAULT = 0.8 (GrapherConstants.ts), which both the stacked and the
# discrete bar chart apply to every bar; grapher leaves its labels at 1, and so does this. It changes
# every measured number, because what a reader sees is the fill composited over the canvas rather than
# the library hex — see `composite_on_background`, which is what the label colours and the recorded
# seams are measured against.
#
# It costs white-on-Dark-Copper its 4.5:1, a deliberate trade rather than an oversight: matching
# grapher's stacked bars is worth more here than clearing it. The shortfall is pinned in
# `CONTRAST_ALLOWANCES`, so it is checked on every build instead of recorded in prose.
SEGMENT_ALPHA = 0.8

# In-bar values are white on saturated fills and dark on light ones, whichever reads better *measured*
# against the fill — a luminance cutoff picked white on Dark Orange at 4.48:1 where the dark scores
# 4.68:1, and the 4.5:1 bar is exactly what these labels have to clear. The dark is Text/Gray 100, the
# style the frame binds them to, so the render and the frame agree.
DARK_VALUE_COLOR = "#2d2e2d"

# The annotation lists and their arrows stay gray (`Text/Gray 80` in the frame), not in their category's
# colour: the subtitle's coloured names are the legend, and coloured lists would read as a second one.
# Each list already sits over its own segment, so colour would add nothing that position does not.
MEMBER_TEXT_COLOR = TEXT_COLOR

# The floors `check_contrast` holds every color to, measured over the canvas at `SEGMENT_ALPHA`.
# A seam is a lightness gap between touching fills, so it is well below a text ratio; the value floor
# is WCAG AA for body text; the header floor is the tier the Chart colors library's own "Line and Slope
# Charts" variants land on, which is what makes them the answer for a light fill's text.
SEAM_MIN_RATIO = 1.6
VALUE_LABEL_MIN_RATIO = 4.5
HEADER_TEXT_MIN_RATIO = 4.4

# Red-green dichromacy, the two common forms, as linear-RGB matrices. The seam floor applies under
# these too: a boundary that exists only for a full-colour reader is not a boundary.
DICHROMACY_MATRICES = {
    "deuteranopia": ((0.625, 0.375, 0.0), (0.70, 0.30, 0.0), (0.0, 0.30, 0.70)),
    "protanopia": ((0.567, 0.433, 0.0), (0.558, 0.442, 0.0), (0.0, 0.242, 0.758)),
}

# The shortfalls this chart accepts, and the measured value each one is allowed to sit at.
# `check_contrast` treats every entry as a pin, not a waiver: a value that drops BELOW its allowance is
# a regression and fails, a shortfall with no entry fails, and a value that has climbed back over its
# floor fails too, so a fix cannot quietly leave a stale allowance behind.
#
# One entry: white values on Dark Copper, the design team's choice so that every segment carries white
# text (the dark alternative measures lower still, 3.49:1).
CONTRAST_ALLOWANCES = {
    ("value", "Paid work & study"): 3.90,
}
# Ratios are compared to their allowance at this tolerance, so a font or palette change that moves a
# number in the third decimal does not fail the build.
CONTRAST_TOLERANCE = 0.02

# The templates' own canvas, which the transparent SVG sits on. A category's name and member list are
# printed in that category's colour, so this is what they have to stand out against.
BACKGROUND_COLOR = "#fffbf5"
# The tier the Chart colors library itself targets: each of its "Line and Slope Charts" variants — the
# darker form of a light fill, meant for thin marks and text — measures exactly 4.4:1 on this cream.
# A fill lighter than that is darkened for text here, which is the same pairing, derived rather than
# hardcoded: the frame binds the library's variant, and this keeps the local render showing the same
# relationship instead of printing a name nobody could read.
# The current palette is dark enough that every category name is set in its own fill.
TEXT_CONTRAST_MIN = 4.4

# A template pixel in points (100 template px per inch over 72 points per inch).
POINTS_PER_PIXEL = 0.72

# Template pixels per inch: the figure is sized so the saved image keeps the template proportions.
PIXELS_PER_INCH = 100

# Least clearance between the tagline and the license, which share the desktop footer's last row.
LICENSE_TAGLINE_GAP = 8

# Clearance between the plot's own ink and the template's text above and below it, in template px.
# The design asks for 12-16 on these frames; 14 is the middle of that.
BAND_INSET = 14

# Two font stacks, because two different things read them.
#
# `EMITTED_FONT_STACK` is what lands in the SVG's `font-family`, verbatim — matplotlib copies the rcParam
# out rather than writing the font it resolved. Naming **Lato** first therefore makes Figma render the
# import in the template's own typeface on arrival, which is worth more than it sounds: the frame no
# longer needs a font pass, and with no face change there is no label drift for an anchor pass to undo.
# Without it Figma resolves none of `Arial, Helvetica, DejaVu Sans` and substitutes Inter, which is wider
# — the parked copy of this chart overran its canvas by 39px that way.
#
# `MEASURED_FONT_STACK` is what this step measures and draws with, and it deliberately does NOT name
# Lato: Lato is not installed here, so asking for it would only make every `findfont` call log a miss
# before falling through to Arial. Measuring in the font actually resolved is what the slot allowances
# below are calibrated against — and getting that wrong is not academic. seaborn's `set_style` installs
# its own Arial-first stack, `FontProperties()` with no family resolves matplotlib's DejaVu-first
# default, the two are ~15% apart, and because the style was applied *after* the title and subtitle were
# wrapped this step measured in one font and drew in the other, which made the allowances look as though
# they needed to be 1.0.
EMITTED_FONT_STACK = ["Lato", "Arial", "Helvetica", "sans-serif"]
# Liberation Sans BEFORE DejaVu Sans, deliberately: matplotlib bundles DejaVu, so anything behind it is
# unreachable — and Liberation is the metric-compatible Arial substitute, the one face that keeps these
# allowances valid on a machine without Arial. DejaVu stays as the last named fallback, where it means
# "nothing Arial-shaped is installed" rather than "the second choice".
MEASURED_FONT_STACK = ["Arial", "Helvetica", "Liberation Sans", "DejaVu Sans", "sans-serif"]
matplotlib.rcParams["font.family"] = "sans-serif"
matplotlib.rcParams["font.sans-serif"] = EMITTED_FONT_STACK
# Drop the per-face misses for faces we deliberately name as alternatives, and NOTHING else.
#
# Both stacks list fallbacks that no single machine has all of: `Lato` is a request to whoever opens
# the SVG rather than to this machine, and `Liberation Sans` is the metric-compatible Arial substitute
# that matters on Linux and is absent on macOS. Drawing text with an explicit family list makes
# matplotlib build the whole fallback chain and warn once per missing face — measured at 724 warnings
# for one run of this step — so the noise is real and worth removing.
#
# Do NOT reach for `setLevel(logging.ERROR)` instead, which is what this step did first: `findfont`
# has a second warning site that fires only when a family list resolves to NOTHING
# (`... not found. Falling back to DejaVu Sans.`), and that one says every measurement here just moved
# ~15% against what gets drawn — the failure the two stacks exist to prevent. The filter keeps it.
_OPTIONAL_FACES = tuple({*EMITTED_FONT_STACK, *MEASURED_FONT_STACK})
logging.getLogger("matplotlib.font_manager").addFilter(
    lambda record: (
        "Falling back" in record.getMessage()
        or not any(f"Font family '{face}' not found" in record.getMessage() for face in _OPTIONAL_FACES)
    )
)

# The filter above cannot catch the failure that matters, so assert it instead. Every slot allowance
# below is calibrated on ONE assumption — that this step measures in the same face it draws in — and
# two machines break it silently: one where every face of a stack is missing (matplotlib falls back to
# DejaVu, ~15% off, and the per-face misses are exactly the ones the filter drops), and one where Lato
# IS installed, which makes the emitted stack draw Lato while the measured stack still resolves Arial.
# Resolving both once turns either into a loud failure with somewhere to go.
_DRAWN_FACE, _MEASURED_FACE = (
    findfont(FontProperties(family=EMITTED_FONT_STACK)),
    findfont(FontProperties(family=MEASURED_FONT_STACK)),
)
assert _DRAWN_FACE == _MEASURED_FACE, (
    f"This step draws in {Path(_DRAWN_FACE).name} but measures in {Path(_MEASURED_FACE).name}, so every "
    f"slot allowance is calibrated against a font the figure does not use. Name the same face in both "
    f"stacks, or take the missing one out of MEASURED_FONT_STACK."
)

# The template sets its slots in Lato and Playfair Display, neither of which is installed here, so this
# step predicts their line counts from the font it does have. Both directions are measured, in Figma, at
# the same pixel size, and they do not point the same way (create-static-viz/TEMPLATES.md): against
# Arial, Lato sets a string 2.4% narrower at 11px and 0.8% narrower at 16px, while Playfair Display
# SemiBold is 3.2% *wider* at 25px. So a Lato slot has a little more room than this step measures and a
# serif slot a little less.
#
# The Lato figure takes the smaller of the two margins, which is the one that has to hold. Wrapping
# early is not the safe option it sounds like: the footer rows are sized so the template just fits them,
# and 6% early broke both onto second lines the frame does not have.
LATO_SLOT_SLACK = 1.008
PLAYFAIR_SLOT_SLACK = 0.968

# A row whose runs are mostly bold needs its own figure: the regular faces are within 1% of each other,
# but Arial Bold sets 6-7% wider than Lato Bold, so the license row measures 352.7px here against 331 in
# the frame. Measured on that row, since it is the one the footer's fit assert is about — and it is a
# property of the faces rather than of the string, so a re-worded row stays within a percent of it.
LATO_BOLD_SLOT_SLACK = 1.066

# The Note's own figure, at its 12px: between the 11px (2.4%) and 16px (0.8%) measurements above. The
# general figure predicted the mobile Note at four lines where the frame sets it in three, which left the
# chart 14px short of its band; this one predicts three, matching the frame.
LATO_NOTE_SLACK = 1.02

# A title line, in template px, in every one of these templates. Their titles set line height
# explicitly where every other slot leaves it automatic, which is why this is a constant and the
# other line heights are per-slot.
TEMPLATE_TITLE_LINE_PX = 29

# The gap the templates leave between a cropped subtitle's box and the logo, under a one-line title.
SUBTITLE_LOGO_GAP = 24

# Horizontal breathing room, in template pixels: between a country label and its bar, and the least room a
# value leaves at its segment's far end. The inset between a segment's edge and its value is per layout
# (`value_inset_px`).
COUNTRY_LABEL_PAD = 8
VALUE_PAD = 3

# The gap of canvas between neighbouring segments of a bar, in template pixels. It is what separates the
# categories now that the palette's neighbours no longer differ in lightness.
SEGMENT_GAP_PX = 1

# A desktop country label is two lines — the name in bold, the year under it — at this line height,
# centred on its bar.
COUNTRY_LINE_PX = 14

# The desktop annotations, in template pixels: the least space two neighbouring blocks may leave between
# them.
HEADER_MIN_GAP = 16

# The arrows from each annotation to its segment, drawn after the editorial sketch of this chart and in
# the house style of the Charts file's curvy arrows (`/owid-staff:create-figma-chart`,
# ANNOTATIONS-AND-ARROWS.md), whose library arrows the Figma frame swaps in for these: a 1px curve, a
# filled dart about 1.4 times as long as it is wide, the curve stopping inside the dart. Two kinds,
# alternated so neighbouring arrows do not read as one curve repeated: a HOOK leaves the end of the
# list's last line sideways and turns down onto its segment; a DROP leaves the list's bottom edge and
# falls almost straight, bowed to one side (see each category's `arrow`).
#
# A deliberate exception to the house minimum length (45px on a 540-wide frame, so 72 at 850): these run
# about 25-40px. The lists sit right over their segments, and a 72px arrow would need either a taller
# header or arrows running sideways across the neighbouring segment; short arrows keep each note on top
# of what it names.
#
# In template pixels: the room between a list's last line and the bars' top, the clearance the tail
# leaves off the text, the air the tip leaves above its bar, a hook's default sideways run, and the
# tip's least inset from its segment's ends; then the dart and how far behind the tip the curve stops.
KEY_BAR_SPACE = 34
ARROW_TAIL_GAP = 4
ARROW_TIP_GAP = 5
ARROW_HOOK_RUN = 24
ARROW_SEGMENT_INSET = 10
ARROW_HEAD_LENGTH_PX = 11
ARROW_HEAD_WIDTH_PX = 8
ARROW_CURVE_BACK_PX = 7
# The least angle the arrow may arrive at against the bar's top edge, so it reads as pointing down at the
# segment rather than sliding along it.
ARROW_MIN_ARRIVAL_DEG = 45
# The arrows take their list's gray, which is a library style (`Text/Gray 80`): a gray the frame has no
# style for would be left unbound.
ARROW_COLOR = MEMBER_TEXT_COLOR

# A mobile country label: the name in bold, right-aligned against a column of years, which sits this far
# from the bars, and this far from the name.
YEAR_COLUMN_GAP = 4

# The Note's lead-in, set BOLD — the same shape the templates give their own footer: the placeholder's
# `Data source: ` is Lato Bold and the producer name Regular. It is named here because three places
# need to agree about it: the text `build_note` composes, the width its wrap has to leave for a bold
# run, and the run `draw_note` draws.
NOTE_LEAD = "Note:"


# The two frames this step draws, cloned from "Static Chart Template_Vertical" (850x1095, node
# `5332:93`) and "Static Chart Template_Mobile (example 2)" (540x824, node `24590:32`) and measured
# with /create-figma-chart's `verify_templates.js`. Geometry is in template pixels, y from the top
# edge as Figma reports it — except the `*_fontsize` keys, which are POINTS, because they go
# straight to matplotlib. `line_px` converts between the two.
#
# The mobile frame differs in more than size, and both differences are in `template_text`: its
# footer is two rows (`Data source:` and the license, no Note and no tagline), and its content is
# 508px against the desktop's 818. The first is why the step draws the Note as that footer's first row; the
# second is why it carries no annotations over the top row, only the coloured names in the subtitle.
#
# Both frames run taller than their templates, by `*_EXTRA_PX`: the desktop by the 67px the design
# team's rework added, the mobile frame by 60px. The desktop's footer is bottom-anchored, so its rows move
# down by that much; the mobile frame's footer rows are the design team's own positions.
DESKTOP_EXTRA_PX = 67
MOBILE_EXTRA_PX = 60
LAYOUTS = {
    "time_use_by_country": {
        "template": "vertical",
        "size": (TEMPLATES["vertical"].width_px, TEMPLATES["vertical"].height_px + DESKTOP_EXTRA_PX),
        # 16, not the 16.216 an earlier generation of these templates measured: the design team's
        # 2026-08 rebuild dropped the header wrappers' inner padding, and both frames' header nodes
        # now read 16..834 and 16..524 — margin 16, content 818 and 508. The stale figure cost 0.43px
        # of content width, which the Figma crop-snap absorbed inside its 1px tolerance and so never
        # failed a check. It does NOT remove the need for that snap, which was the guess: measured
        # after the change, the crop still lands at 15.39..834.09 and is nudged onto 16..834, because
        # a TEXT node box carries its advance width rather than its glyphs and the leftmost country
        # label overhangs the margin. Two separate sub-pixel effects, and only one of them was this.
        "margin": 16,
        # Every text slot the template defines, at the size and line height the template gives it,
        # so this step draws the same text the frame will and the render previews the frame instead
        # of only its proportions. The plot's band comes from these too: the header is a top-anchored
        # auto-layout and the footer a bottom-anchored one, so the room between them moves a line at
        # a time as the slots wrap, and recording one case as a constant left dead space above the
        # plot whenever a slot came in shorter than it.
        "template_text": {
            # Header: a title row, a 6px auto-layout gap, then the subtitle. `origin_y` is where the
            # row starts — the header block's own top padding here, and the block's y on mobile.
            #
            # The design team rebuilt these headers (verified 2026-08-27 with create-figma-chart's
            # `verify_templates.js`): the wrapper's inner padding is gone, so `origin_y` is the frame
            # margin itself, and the logo is a SIBLING of the header on every static template rather
            # than a child of a title row. A sibling adds nothing to the header's height, which is why
            # `logo_px` is 0 and there is no `max(title, logo)` cap: a one-line title genuinely shrinks
            # the header by a line, taking this frame's band top from 82.5 to 70.
            #
            # The logo occupies a title line plus the gap (16 to 51), so under a one-line title the
            # subtitle starts level with its bottom edge, and the template crops the subtitle's box to
            # end 24px short of it (`subtitle_box_px`).
            "origin_y": 16,
            "logo_px": 0,
            "logo_x": 771,
            "title_slot_px": 737.84,
            "title_px": 25,
            "header_gap_px": 6,
            "subtitle_slot_px": 818,
            "subtitle_px": 16,
            "subtitle_line_px": 19,
            # Footer. Its wrapper is pinned by its TOP (`constraints.vertical: MIN`), so it grows
            # DOWNWARD as the Note wraps — not upward into the chart, which is what this step's own
            # layout does. The two agree while the Note is the template's own two lines, which is what
            # `build_note` caps it at; a third line would leave the frame's licence row 2px from the
            # bottom edge where the template puts 16. If a longer Note is ever wanted, re-pin the
            # footer in the frame (`footer.y = frame.height - margin - footer.height`) and let it eat
            # upward, and raise the cap here in the same change.
            "note_px": 12,
            "note_line_px": 14,
            "note_slot_px": 818,
            "note_bottom_px": 1043.81 + DESKTOP_EXTRA_PX,
            "source_y": 1047.81 + DESKTOP_EXTRA_PX,
            "source_px": 12,
            "tagline_y": 1065.81 + DESKTOP_EXTRA_PX,
            "tagline_slot_px": 467,
            "license_y": 1065.81 + DESKTOP_EXTRA_PX,
            "license_px": 11,
        },
        # In whole template pixels, like the template's own slots: the in-bar values at 13, the row
        # labels at 12, and the annotations' run-in lists at 12 on a 16px line.
        "country_font_px": 12,
        "value_font_px": 13,
        # The design team's inset between a segment's edge and its value.
        "value_inset_px": 8,
        "key_font_px": 12,
        "key_line_px": 16,
        # The country's name and its survey year on a line each.
        "country_label": "two_lines",
        # Bars fill this share of a row's pitch: the design team's 25px bars on a 35px pitch, where it was
        # 25 on 31.5. The frame runs taller to make room, so the bars keep their thickness.
        "bar_fraction": 0.716,
        # Whether a value reads "4h 29m" rather than "4 hours 29 mins" when the long form does not fit.
        "with_mins_suffix": True,
        "groups": MAIN_CATEGORY_GROUPS,
        "categories": MAIN_CATEGORIES,
        # What each category holds, as an annotation over the top row with an arrow down to its segment.
        "group_labels": "annotated",
        # "in a 24-hour day" earns its words: every bar is the same length, and nothing else on the frame
        # says that the length is a whole day. The years are the ones the row labels show; a survey
        # labelled 2010 (France, Spain, New Zealand) ran over 2009/10.
        "subtitle": SUBTITLE,
        # The legend sentence starts a line of its own (`wrap_runs`).
        "subtitle_sentence_breaks": True,
    },
    "time_use_by_country_mobile": {
        "template": "mobile",
        "size": (TEMPLATES["mobile"].width_px, TEMPLATES["mobile"].height_px + MOBILE_EXTRA_PX),
        "margin": 16,
        "template_text": {
            # The design team's mobile sizes, set on the frame's own slots (see the Figma recipe): the
            # header at y=12 with a 4px gap, the title at 24px and the subtitle at 15px on an 18px line.
            # The title node is 428 wide against a 508 content box, the orphan guard the templates
            # build in, so the title is measured against 428. It fits on one line, which puts the
            # subtitle beside the logo — so the subtitle's box is cropped to clear it.
            "origin_y": 12,
            "logo_px": 0,
            "logo_x": 460,
            "title_slot_px": 428,
            "title_px": 24,
            "header_gap_px": 4,
            "subtitle_slot_px": 508,
            "subtitle_px": 15,
            "subtitle_line_px": 18,
            # This frame's footer is `Data source:` and the license, both full width — at 12px on 14px
            # lines with a 4px gap, the design team's sizes — and nothing else: no Note slot and no
            # tagline. So `note_in_band` has the step draw the Note as the footer's first row, and the
            # absence of `tagline_y` tells `draw_footer` the license has a row of its own.
            "source_y": 836,
            "source_px": 12,
            "license_y": 854,
            "license_px": 12,
            # Drawn above the footer's rows, so a line costs a line of chart rather than the frame's
            # bottom margin — which is why the cap is four here and two on the desktop frame. At 12px the Note
            # takes four lines of 508px; it is the same text either way, and the caveats it carries are
            # the ones that can move a bar the reader is looking at.
            "note_px": 12,
            "note_line_px": 14,
            "note_slot_px": 508,
            "note_max_lines": 4,
            # Where the Note's box ends: the footer's 4px row gap above the source row, so the Note is
            # the footer's first row on the same rhythm as the other two (source box 836..850, licence
            # from 854). In Figma it moves into the footer's auto-layout, which then holds that gap.
            "note_bottom_px": 832,
        },
        # The same point sizes as the desktop frame, deliberately: on a frame 0.64x as wide they read
        # half again as large, which is the direction the template itself goes (its own source and
        # license rows are 14px against the desktop's 12 and 11). 98 of the 100 values fit their segments
        # at this scale; the two that do not are the narrowest unpaid-work segments (Japan, South Korea).
        "country_font_px": 12,
        "value_font_px": 12,
        # The desktop's 8px scaled to this frame's width, which keeps the values on the two narrowest
        # segments that the full inset would push out.
        "value_inset_px": 5,
        "with_mins_suffix": True,
        "groups": MAIN_CATEGORY_GROUPS,
        "categories": MAIN_CATEGORIES,
        # No annotations: the subtitle's coloured names are the whole key. The member lists do not fit a
        # frame this narrow — the narrowest top-row segment spans 56px against a list over 150px wide.
        "group_labels": "none",
        # Name and year on one line, the years in a column of their own against the bars.
        "country_label": "year_column",
        # The design team's spacing here: 17px bars on a 26px pitch.
        "bar_fraction": 0.652,
        "note_in_band": True,
        # The desktop text, the legend sentence on lines of its own where that costs no line (`wrap_runs`).
        "subtitle": SUBTITLE,
        "subtitle_sentence_breaks": True,
        # The logo sits beside the subtitle's first line only (it ends at y=51, the second line starts at
        # 63), so the later lines take the full 508px and the subtitle takes fewer lines. In the frame the
        # subtitle's box is the full width too, with the step's line breaks keeping the first line clear
        # of the logo.
        "subtitle_under_logo": True,
    },
}


def run() -> None:
    """Load data, render and save the chart."""
    check_contrast()
    check_key_lines()
    tb, ages = load_chart_groups()
    tb = add_main_category_totals(tb)
    paths.log.info(f"Loaded {len(tb)} countries, surveys {tb['year'].min()}-{tb['year'].max()}")

    source_citation = build_source_citation(tb)
    paths.log.info(f"Source citation: {source_citation}")

    for short_name, layout in LAYOUTS.items():
        fig, subtitle_runs = create_visualization(sort_rows(tb, layout), ages, source_citation, layout)
        # `export_frame` sweeps the clipping, saves the PNG opaque and the SVG transparent, and — the
        # reason to pass `template` — asserts the figure really is the size of the frame it names. That
        # check is what stands behind a hand-measured `size`: the registry carries the design team's
        # own numbers, so a typo in one is caught by the other. The filename suffix is the registry key
        # too, which is how `/create-static-viz`'s `verify_static_viz.py` knows which template to hold
        # `..._mobile.svg` against. Both frames run taller than their templates, so the height is passed.
        export_frame(paths, fig, short_name, template=layout["template"], height_px=layout["size"][1])
        merge_runs_in_svg(paths.directory / f"{short_name}.svg", "subtitle", subtitle_runs)
        plt.close(fig)


# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------


def sort_rows(tb: Table, layout: dict) -> Table:
    """Rank rows by the layout's own leading segment, descending.

    A chart whose first column is not in order reads as unsorted, and the four-category version leads
    with paid work *plus* study where the detailed one leads with paid work alone — so the two orders
    differ by a few places, and each chart is right about itself. Stable, so tied rows keep the
    source's order between runs.
    """
    column = layout["groups"][0]["column"]
    return tb.loc[tb[column].sort_values(ascending=False, kind="stable").index]


def add_main_category_totals(tb: Table) -> Table:
    """Build each drawn category from the source's own top-level columns.

    Three of the four are a straight rename; "Unpaid work" is the one addition. The day has to
    still close afterwards, which is what catches a source column read under the wrong name.
    """
    for group in MAIN_CATEGORY_GROUPS:
        tb[group["column"]] = tb[list(group["source_columns"])].sum(axis=1)
    totals = tb[[group["column"] for group in MAIN_CATEGORY_GROUPS]].sum(axis=1)
    assert totals.between(MINUTES_PER_DAY - 1, MINUTES_PER_DAY + 1).all(), (
        f"The four categories must spend the whole day: got {totals.min():.1f}-{totals.max():.1f}."
    )
    return tb


def load_chart_groups() -> tuple[Table, dict[str, str]]:
    """Load garden's `time_use` table (total population), unsorted — `sort_rows` ranks them.

    Returns the table plus the age-of-reference exceptions (country -> age range) for the note.
    """
    ds = paths.load_dataset("time_use")
    tb = ds.read("time_use")
    tb = tb[tb["sex"] == "total"].drop(columns=["sex"])

    source_columns = sorted({column for group in MAIN_CATEGORY_GROUPS for column in group["source_columns"]})
    assert not set(source_columns) - set(tb.columns), (
        f"Source columns changed in garden: missing {sorted(set(source_columns) - set(tb.columns))}."
    )
    # No sort here. `sort_rows` ranks by the layout's own leading segment and runs after this, so a sort
    # in this function only ever set an order that was thrown away.

    # What garden publishes, which this step takes as given. A layout tuned for these rows is not a
    # layout for 35: the row pitch, the value-label coverage and the header band all derive from the row
    # count, so a change to garden's cutoff should stop here to be looked at rather than be silently
    # redrawn.
    assert len(tb) == 26, f"Garden published {len(tb)} countries, not the 26 this layout is drawn for."
    missing = set(NOT_COMPARABLE) - set(tb["country"])
    assert not missing, f"Expected to leave out {sorted(missing)}, but garden no longer publishes them."
    tb = tb[~tb["country"].isin(NOT_COMPARABLE)].reset_index(drop=True)

    check_members_are_the_largest(tb)
    ages = {
        str(row["country"]): str(row["age_of_reference"])
        for _, row in tb.iterrows()
        if str(row["age_of_reference"]) != "15-64"
    }

    assert tb["country"].is_unique, "One row per country expected."
    # The source's five top-level categories partition the day (asserted strictly in garden; re-checked
    # here at the source's own rounding tolerance so a broken load cannot draw bars that misrepresent
    # shares).
    assert ((tb[source_columns].sum(axis=1) - MINUTES_PER_DAY).abs() < 2.0).all(), "Rows do not sum to 24 hours."
    # The source's three age-of-reference exceptions are all pre-2010 surveys, so garden's cutoff
    # removes them and everything here can say "aged 15 to 64" unqualified — garden asserts that too.
    # Assert it rather than assume it: `build_note` names the exceptions if any ever arrive, and this
    # is what says the subtitle would be wrong before the Note started covering for it.
    assert not ages, f"Garden published an age-of-reference exception the subtitle does not cover: {sorted(ages)}."

    return tb, ages


def build_source_citation(tb: Table) -> str:
    """Cite the data product behind the chart from the origins, as `title (year)`.

    The product's title rather than the producer: "OECD Time Use Database" names the dataset a reader
    would look for, where "OECD" alone names an organization with hundreds of them.
    """
    years: dict[str, list[str]] = {}
    for origin in tb[MAIN_CATEGORY_GROUPS[0]["source_columns"][0]].metadata.origins:
        year = origin.date_published.split("-")[0] if origin.date_published else ""
        seen = years.setdefault(origin.title or origin.producer, [])
        if year and year not in seen:
            seen.append(year)
    return "; ".join(f"{producer} ({'; '.join(sorted(ys))})" for producer, ys in years.items())


# ---------------------------------------------------------------------------
# Visualization
# ---------------------------------------------------------------------------


def create_visualization(
    tb: Table, ages: dict[str, str], source_citation: str, layout: dict
) -> tuple[plt.Figure, list[list[tuple[str, bool, str]]]]:
    """Build one version of the stacked-bar chart.

    Layout notes:
    - One axes carries the bars; x is minutes of the day (0-1440), y is one unit per country row, row 0
      at the top. The key and the country labels are drawn outside the axes box (clipping is off).
    - Values are written inside segments wide enough to hold them at the layout's type size.
    """
    sns.set_style("ticks")
    sns.set_palette("deep")
    # After seaborn, not before: `set_style` replaces `font.sans-serif` with its own list, which is how
    # this step came to emit a stack it had not chosen.
    matplotlib.rcParams["font.sans-serif"] = EMITTED_FONT_STACK
    palette = sns.color_palette("deep")

    width_px, height_px = layout["size"]
    margin_px = layout["margin"]
    template = layout["template_text"]

    def fx(x_px: float) -> float:
        return x_px / width_px

    def fy(y_px: float) -> float:
        return 1 - y_px / height_px

    fig = plt.figure(figsize=(width_px / PIXELS_PER_INCH, height_px / PIXELS_PER_INCH))
    fig.patch.set_facecolor("white")

    # Header — the template's title row, then its subtitle, whose category names are the legend.
    title = wrap_to_slot(TITLE, template["title_slot_px"], template["title_px"], PLAYFAIR_SLOT_SLACK)
    tokens = subtitle_tokens(layout["subtitle"], layout["groups"], int(tb["year"].min()), int(tb["year"].max()))
    subtitle_box = subtitle_box_px(template, margin_px, lines_in(title))
    # A subtitle whose first line is the only one beside the logo runs its later lines the full width.
    subtitle_lines = wrap_runs(
        tokens,
        subtitle_box,
        template["subtitle_px"],
        by_sentence=bool(layout.get("subtitle_sentence_breaks")),
        rest_slot_px=template["subtitle_slot_px"] if layout.get("subtitle_under_logo") else None,
    )
    title_row_px = max(lines_in(title) * TEMPLATE_TITLE_LINE_PX, template["logo_px"])
    subtitle_y = template["origin_y"] + title_row_px + template["header_gap_px"]

    draw_slot(
        fig, fx(margin_px), fy(template["origin_y"]), title, template["title_px"], TEMPLATE_TITLE_LINE_PX, "title"
    )
    subtitle_runs = draw_rich_lines(
        fig,
        subtitle_lines,
        margin_px,
        subtitle_y,
        template["subtitle_px"],
        template["subtitle_line_px"],
        "subtitle",
        fx,
        fy,
    )

    # Footer, in the slots the static-chart templates define. A frame with no Note slot draws its
    # Note at the foot of the chart band instead, and the footer is told there is none.
    note = build_note(ages, layout)
    band_note = note if layout.get("note_in_band") else None
    draw_footer(fig, None if band_note else note, source_citation, layout, fx, fy)

    # The plot's horizontal extent, set by the country label column.
    countries = [str(SHORT_COUNTRY_NAMES.get(country, country)) for country in tb["country"].tolist()]
    years = [str(year) for year in tb["year"].tolist()]
    country_font = font_pt(layout, "country_font_px")
    label_mode_country = layout["country_label"]
    assert label_mode_country in {"two_lines", "year_column"}, f"Unknown country_label {label_mode_country!r}."
    # The ADVANCE, not the ink: a text node's box spans its side bearings too, so a column sized to the ink
    # leaves the widest right-aligned label's box sticking past the frame margin.
    name_px = max(text_advance_px(name, country_font, bold=True) for name in countries)
    year_px = max(text_advance_px(year, country_font) for year in years)
    if label_mode_country == "two_lines":
        plot_left_px = margin_px + max(name_px, year_px) + COUNTRY_LABEL_PAD
    else:
        plot_left_px = margin_px + name_px + YEAR_COLUMN_GAP + year_px + YEAR_COLUMN_GAP
    plot_width_px = (width_px - margin_px) - plot_left_px
    px_per_min = plot_width_px / MINUTES_PER_DAY

    # The band between the subtitle's ink and the footer's, and the key's room in it.
    label_mode = layout["group_labels"]
    assert label_mode in {"annotated", "none"}, f"Unknown group_labels {label_mode!r}."
    band_top = subtitle_y + len(subtitle_lines) * template["subtitle_line_px"]
    # The band stops at the Note, whether the template's slot holds it or the step draws it as the
    # footer's first row.
    band_bottom = template["note_bottom_px"] - lines_in(note) * template["note_line_px"]
    # Where the last bar's INK has to stop. A bar fills `bar_fraction` of its row, centred, so it stops
    # half an inter-bar gap short of the axes' own bottom edge, and starts the same share below its top.
    ink_bottom_px = band_bottom - BAND_INSET
    bar_fraction = layout["bar_fraction"]
    bar_head_rows = (1 - bar_fraction) / 2
    n_rows = len(tb)

    key = []
    if label_mode == "annotated":
        spans = segment_spans(tb.iloc[0], px_per_min, layout["groups"])
        key = key_blocks(spans, layout, (margin_px - plot_left_px, width_px - margin_px - plot_left_px))
        # Where the first bar's ink has to start so every block fits above it, then the axes top that puts
        # it there: the pitch is solved from the axes top, so the two are one equation, not an iteration.
        subtitle_right_px = margin_px + max(
            rich_line_width_px(line, template["subtitle_px"]) for line in subtitle_lines
        )
        bars_top_px = key_header_px(key, plot_left_px, band_top, subtitle_right_px)
    else:
        bars_top_px = band_top + BAND_INSET
    share = bar_head_rows / (n_rows - bar_head_rows)
    chart_top_px = (bars_top_px - share * ink_bottom_px) / (1 - share)
    row_pitch_px = (ink_bottom_px - chart_top_px) / (n_rows - bar_head_rows)
    chart_bottom_px = chart_top_px + n_rows * row_pitch_px
    paths.log.info(
        f"{layout['template']}: bars {bar_fraction * row_pitch_px:.2f}px on a {row_pitch_px:.2f}px pitch, "
        f"first bar at {chart_top_px + bar_head_rows * row_pitch_px:.1f}px."
    )

    ax = fig.add_axes(
        (
            fx(plot_left_px),
            fy(chart_bottom_px),
            plot_width_px / width_px,
            (chart_bottom_px - chart_top_px) / height_px,
        )
    )
    ax.set_axis_off()
    ax.patch.set_visible(False)
    ax.set_xlim(0, plot_width_px / px_per_min)
    ax.set_ylim(n_rows, 0)  # row 0 at the top; the annotations live above it

    # The bars, their values and the country labels.
    group_colors = {group["column"]: resolve_color(group["color"], palette) for group in layout["groups"]}
    draw_bars(
        ax,
        tb,
        countries,
        years,
        group_colors,
        px_per_min,
        row_pitch_px,
        layout,
        value_label_columns(tb, px_per_min, layout),
    )

    # The annotations over the top row.
    if key:
        draw_key(fig, key, plot_left_px, chart_top_px + bar_head_rows * row_pitch_px, layout, fx, fy)

    if band_note is not None:
        # `chart__note`, not `note`: the Figma pass drops the step's copies of the template's own text
        # slots BY PREFIX, and `note` is one of them. On this frame the Note is not a duplicate of a
        # template slot — the frame has no Note slot, which is why it is drawn here — so a name that
        # collides with that list would have it deleted on import, silently and only on mobile. And
        # `<subject>__<role>`, so the re-import can join it to its library style by name.
        draw_note(fig, margin_px, band_bottom, band_note, template, "chart__note", fx, fy)

    # Clipping is swept in `export_frame`, on the way out, which is what lets the labels drawn
    # outside the axes box survive into the SVG whole.
    return fig, subtitle_runs


def subtitle_box_px(template: dict, margin_px: float, title_lines: int) -> float:
    """The subtitle's box width: cropped to end 24px short of the logo under a one-line title.

    A one-line title brings the subtitle up level with the logo's bottom edge, so the templates crop
    its box to clear it (`/owid-staff:create-figma-chart`, TEXTS.md). The title's line count is this
    step's own, which can disagree with Figma's on a title near one line; this one is far from it.
    """
    if title_lines == 1:
        return template["logo_x"] - SUBTITLE_LOGO_GAP - margin_px
    return template["subtitle_slot_px"]


def subtitle_tokens(text: str, groups: list[dict], first: int, last: int) -> list[list[tuple[str, bool, str]]]:
    """The subtitle as words, each a list of (text, bold, color) pieces, with the legend filled in.

    `{categories}` becomes the category names in bar order — "paid work & study, unpaid work, personal
    care, and leisure" — each word in bold and in its segment's colour, which is what makes the sentence
    the legend. A name is one unbreakable word, so a line never splits "personal / care", and the
    punctuation that follows it rides in the same word as a plain piece, so a line never breaks between a
    name and its comma.
    """
    before, after = text.format(first=first, last=last, categories="\0").split("\0")
    runs: list[tuple[str, bool, str]] = [(before, False, TEXT_COLOR)]
    for index, group in enumerate(groups):
        if index:
            runs.append((", and " if index == len(groups) - 1 else ", ", False, TEXT_COLOR))
        runs.append((lowercase_label(group["label"]), True, rgb_to_hex(header_text_color(group["color"], None))))
    runs.append((after, False, TEXT_COLOR))

    words: list[list[tuple[str, bool, str]]] = [[]]
    for run_text, bold, color in runs:
        for index, chunk in enumerate([run_text] if bold else run_text.split(" ")):
            if index:
                words.append([])
            if chunk:
                words[-1].append((chunk, bold, color))
    return [word for word in words if word]


def lowercase_label(label: str) -> str:
    """A category name as it reads inside a sentence: "Paid work & study" -> "paid work & study"."""
    return label if label[1:2].isupper() else label[:1].lower() + label[1:]


def rgb_to_hex(color) -> str:
    """A color as `#rrggbb`, the form the SVG carries and Figma's styles are looked up by."""
    return "#" + "".join(f"{round(channel * 255):02x}" for channel in to_rgb(color))


def word_width_px(word: list[tuple[str, bool, str]], size_px: float) -> float:
    """A word's advance: its pieces laid end to end, each in its own weight."""
    return sum(text_advance_px(text, size_px * POINTS_PER_PIXEL, bold) for text, bold, _ in word)


def rich_line_width_px(line: list[list[tuple[str, bool, str]]], size_px: float) -> float:
    """A wrapped line's width: its words and one space between each pair."""
    fontsize = size_px * POINTS_PER_PIXEL
    space = text_advance_px("a ", fontsize) - text_advance_px("a", fontsize)
    return sum(word_width_px(word, size_px) for word in line) + space * (len(line) - 1)


def wrap_runs(
    words: list[list[tuple[str, bool, str]]],
    slot_px: float,
    size_px: float,
    by_sentence: bool = False,
    rest_slot_px: float | None = None,
) -> list[list[list[tuple[str, bool, str]]]]:
    """Wrap mixed-style words into the slot greedily; with `by_sentence`, each sentence on lines of its own.

    A sentence boundary outranks filling the line, since a second sentence that starts mid-line reads as a
    run-on — unless starting it afresh costs a line over the plain wrap. `slot_px` holds the first line and
    `rest_slot_px` (default the same) every later one, for a subtitle whose first line runs beside the logo.
    The line breaks are explicit, so the frame's subtitle takes the same text with the same breaks.
    """
    rest = slot_px if rest_slot_px is None else rest_slot_px

    def greedy(chunk: list, first_line: int) -> list:
        lines: list = [[]]
        for word in chunk:
            room = slot_px if first_line + len(lines) == 1 else rest
            if lines[-1] and not fits_slot(rich_line_width_px([*lines[-1], word], size_px), room):
                lines.append([])
            lines[-1].append(word)
        return lines

    plain = greedy(words, 0)
    if not by_sentence:
        return plain
    sentences: list = [[]]
    for word in words:
        sentences[-1].append(word)
        if word[-1][0].endswith("."):
            sentences.append([])
    by_sentences: list = []
    for sentence in sentences:
        if sentence:
            by_sentences += greedy(sentence, len(by_sentences))
    return by_sentences if len(by_sentences) <= len(plain) else plain


def draw_rich_lines(
    fig, lines: list, x_px: float, y_px: float, size_px: float, line_height_px: float, gid: str, fx, fy
) -> list[list[tuple[str, bool, str]]]:
    """Draw wrapped mixed-style lines, one text object per run of same-styled pieces; return the runs.

    Runs carry their trailing space, never a leading one: `TextPath` cannot see a leading space, so a run
    beginning with one would be laid out flush against the run before it. Each line sits on its own
    baseline with its ink centred in its line box, so bold and regular runs share it exactly. The runs
    come back per line so `merge_runs_in_svg` can join each line into one text in the SVG.
    """
    fontsize = size_px * POINTS_PER_PIXEL
    drawn: list[list[tuple[str, bool, str]]] = []
    for line_index, line in enumerate(lines):
        runs: list[list] = []
        for word_index, word in enumerate(line):
            for piece_index, (text, bold, color) in enumerate(word):
                trailing = " " if piece_index == len(word) - 1 and word_index < len(line) - 1 else ""
                if runs and runs[-1][1:] == [bold, color]:
                    runs[-1][0] += text + trailing
                else:
                    runs.append([text + trailing, bold, color])
        baseline_px = y_px + line_index * line_height_px + line_height_px / 2 + cap_height_px(fontsize) / 2
        cursor = x_px
        for run_index, (text, bold, color) in enumerate(runs):
            fig.text(
                fx(cursor),
                fy(baseline_px),
                text.rstrip(),
                ha="left",
                va="baseline",
                fontsize=fontsize,
                fontweight="bold" if bold else "normal",
                color=color,
                gid=f"{gid}-{line_index}-{run_index}",
            )
            cursor += text_advance_px(text, fontsize, bold)
        drawn.append([(text, bold, color) for text, bold, color in runs])
    return drawn


def merge_runs_in_svg(svg_path: Path, gid: str, lines: list[list[tuple[str, bool, str]]]) -> None:
    """Join each line's runs into ONE `<text>` of `<tspan>`s in the written SVG, as `<gid>-<line>`.

    matplotlib places each run at its own x, measured in this machine's Arial, and Figma sets them in
    Lato, which runs about 1% narrower in regular and 6% in bold: each run then starts where Arial would
    have put it, and the gap after every bold name opens by several pixels (`study ,`). A single text
    whose runs are tspans flows in whatever face renders it, so the imported line spaces itself.
    """
    svg = svg_path.read_text()
    for line_index, runs in enumerate(lines):
        pattern = re.compile(
            rf'(?P<indent>[ ]*)<g id="{gid}-{line_index}-(?P<run>\d+)">\s*<text style="(?P<style>[^"]*)" '
            rf'x="(?P<x>[^"]*)" y="(?P<y>[^"]*)" transform="(?P<transform>[^"]*)">(?P<text>.*?)</text>\s*</g>\n?'
        )
        found = list(pattern.finditer(svg))
        assert [m.group("text") for m in found] == [escape(text.rstrip(), quote=False) for text, _, _ in runs], (
            f"The SVG's {gid} runs on line {line_index} are not the ones the step drew."
        )
        first = found[0]
        # The face and size from the first run; weight and colour move onto each tspan.
        base = "; ".join(
            part
            for part in (piece.strip() for piece in first.group("style").split(";"))
            if part and not part.startswith(("fill", "font-weight"))
        )
        spans = "".join(
            f'<tspan style="{"font-weight: 700; " if bold else ""}fill: {color}">{escape(text, quote=False)}</tspan>'
            for text, bold, color in runs
        )
        indent = first.group("indent")
        merged = (
            f'{indent}<g id="{gid}-{line_index}">\n{indent} <text xml:space="preserve" style="{base}" '
            f'x="{first.group("x")}" y="{first.group("y")}" transform="{first.group("transform")}">'
            f"{spans}</text>\n{indent}</g>\n"
        )
        for match in reversed(found):
            svg = svg[: match.start()] + (merged if match is first else "") + svg[match.end() :]
    svg_path.write_text(svg)


def value_label_columns(tb: Table, px_per_min: float, layout: dict) -> dict[str, int]:
    """Which groups carry a value, and in which form — `{column: index into value_candidates}`."""
    labelled = {}
    for group in layout["groups"]:
        column = group["column"]
        forms = value_candidates(group, float(tb[column].iloc[0]), layout["with_mins_suffix"])
        # A column is one unit, so it takes one form: the longest that fits on `VALUE_LABEL_COVERAGE`
        # of the rows, used on all of them. Choosing per row instead reads as a mistake — three rows
        # saying "2h 42m" among thirty saying "2 hours 42 mins" looks like the label ran out of room,
        # which it did, but the reader sees an inconsistency rather than a constraint.
        #
        # A group marked `compact` starts one form down, so the search picks "4h 29m" over
        # "4 hours 29 mins" even where the long form would fit.
        for index in range(1 if group.get("compact") else 0, len(forms)):
            fits = sum(
                1
                for minutes in tb[column].astype(float)
                if value_label(group, minutes, index, segment_px(minutes, px_per_min), layout)
            )
            if fits >= VALUE_LABEL_COVERAGE * len(tb):
                labelled[column] = index
                break
    # A column that finds no form gets no labels at all, on every row, and nothing else in the step
    # notices — the chart just renders with a quarter of its numbers missing. It is the failure mode a
    # narrower frame produces, so it is the one to fail loudly on.
    missing = [group["label"] for group in layout["groups"] if group["column"] not in labelled]
    assert not missing, (
        f"No value form fits {VALUE_LABEL_COVERAGE:.0%} of the rows for {missing} at "
        f"{px_per_min:.3f}px per minute. Widen the plot — a shorter country label frees the column — "
        f"or drop `value_fontsize`."
    )
    return labelled


def segment_px(minutes: float, px_per_min: float) -> float:
    """A segment's drawn width: its share of the day, less the gap that separates it from the next."""
    return minutes * px_per_min - SEGMENT_GAP_PX


def draw_bars(
    ax,
    tb: Table,
    countries: list[str],
    years: list[str],
    group_colors: dict,
    px_per_min: float,
    row_pitch_px: float,
    layout: dict,
    value_columns: dict[str, int],
) -> None:
    """One stacked row per country: the country label and its four segments, a gap of canvas apart."""

    def baseline(fontsize: float, offset_px: float = 0.0) -> float:
        """Where to put a line's baseline so its ink is centred `offset_px` below the bar's centre.

        `va="center"` centres the font's whole line box, which reserves room for descenders the
        digits never use — so a value label sits a tenth of a bar high, and text with descenders
        ("Japan") lands on a different baseline from text without ("269 mins"). Placing the baseline
        explicitly at half a cap-height below the line's centre fixes both.
        """
        return 0.5 + (offset_px + cap_height_px(fontsize) / 2) / row_pitch_px

    country_font = font_pt(layout, "country_font_px")
    label_x = -COUNTRY_LABEL_PAD / px_per_min
    year_px = max(text_advance_px(year, country_font) for year in years)
    inset = layout["value_inset_px"]
    last_column = layout["groups"][-1]["column"]
    for row in range(len(tb)):
        country_row = tb.iloc[row]
        slug = slugify(str(country_row["country"]))

        # The country's name in bold and its survey year in regular: a line each on desktop, centred on the
        # bar, or on mobile one line, the years in their own right-aligned column against the bars and each
        # name right-aligned against that column. No brackets: the weight and the column separate them.
        if layout["country_label"] == "two_lines":
            for text, offset, bold, gid in (
                (countries[row], -COUNTRY_LINE_PX / 2, True, f"{slug}__label"),
                (years[row], COUNTRY_LINE_PX / 2, False, f"{slug}__label-year"),
            ):
                ax.text(
                    label_x,
                    row + baseline(country_font, offset),
                    text,
                    ha="right",
                    va="baseline",
                    fontsize=country_font,
                    fontweight="bold" if bold else "normal",
                    color=TEXT_COLOR,
                    gid=gid,
                )
        else:
            for text, right_px, bold, gid in (
                (countries[row], -(YEAR_COLUMN_GAP + year_px + YEAR_COLUMN_GAP), True, f"{slug}__label"),
                (years[row], -YEAR_COLUMN_GAP, False, f"{slug}__label-year"),
            ):
                ax.text(
                    right_px / px_per_min,
                    row + baseline(country_font),
                    text,
                    ha="right",
                    va="baseline",
                    fontsize=country_font,
                    fontweight="bold" if bold else "normal",
                    color=TEXT_COLOR,
                    gid=gid,
                )

        left = 0.0
        for group in layout["groups"]:
            column = group["column"]
            minutes = float(country_row[column])
            color = group_colors[column]
            last = column == last_column
            # Every segment but the last stops short by the gap, so its start stays at its true minute.
            ax.barh(
                row + 0.5,
                minutes if last else segment_px(minutes, px_per_min) / px_per_min,
                left=left,
                height=layout["bar_fraction"],
                color=color,
                alpha=SEGMENT_ALPHA,
                linewidth=0,
                gid=f"{slug}__{slugify(column)}",
            )
            label = (
                value_label(group, minutes, value_columns[column], segment_px(minutes, px_per_min), layout)
                if column in value_columns
                else None
            )
            if label:
                # Left at the segment's start, and the last one right at the bar's end, so the values line
                # up down each column.
                ax.text(
                    left + minutes - inset / px_per_min if last else left + inset / px_per_min,
                    row + baseline(font_pt(layout, "value_font_px")),
                    label,
                    ha="right" if last else "left",
                    va="baseline",
                    fontsize=font_pt(layout, "value_font_px"),
                    color=value_label_color(composite_on_background(color)),
                    gid=f"{slug}__{slugify(column)}-value",
                )
            left += minutes


def key_blocks(spans: dict, layout: dict, bounds: tuple[float, float]) -> list[dict]:
    """Place the desktop annotations: each category's run-in list over the top row, arrowed to its segment.

    Each block starts centred over its top-row segment, then is pushed sideways until neighbours clear
    each other by `HEADER_MIN_GAP` and every block sits inside the frame's content column (`bounds`, in
    plot px, so it may reach over the country labels). The last block is set right-aligned, the rest
    left-aligned.
    """
    list_font = font_pt(layout, "key_font_px")
    blocks = []
    for category in layout["categories"]:
        start, end = spans[category["columns"][0]]
        width = max(text_advance_px(line, list_font) for line in category["key_lines"])
        centre = (start + end) / 2
        blocks.append(
            {
                "category": category,
                "segment": (start, end),
                "extent": [centre - width / 2, centre + width / 2],
                "height": len(category["key_lines"]) * layout["key_line_px"] + KEY_BAR_SPACE,
            }
        )
    low, high = bounds
    # Left to right, push each block clear of the one before it and of the left edge; then right to left,
    # pull each one back inside the right edge and clear of the one after it.
    floor = low
    for block in blocks:
        shift = max(0.0, floor - block["extent"][0])
        block["extent"] = [block["extent"][0] + shift, block["extent"][1] + shift]
        floor = block["extent"][1] + HEADER_MIN_GAP
    ceiling = high
    for block in reversed(blocks):
        shift = max(0.0, block["extent"][1] - ceiling)
        block["extent"] = [block["extent"][0] - shift, block["extent"][1] - shift]
        ceiling = block["extent"][0] - HEADER_MIN_GAP
    for index, block in enumerate(blocks):
        last = index == len(blocks) - 1
        block["align"] = "right" if last else "left"
        block["anchor"] = block["extent"][1] if last else block["extent"][0]
    collision = key_blocks_collide(blocks)
    assert not collision, f"The annotations for {collision} would touch. Re-break their `key_lines`."
    assert blocks[0]["extent"][0] >= low - 0.01, "The annotations overrun the frame's content column."
    return blocks


def arrow_points(
    block: dict, list_top: float, bars_top_px: float, plot_left_px: float, layout: dict
) -> tuple[tuple[float, float], tuple[float, float], tuple[float, float]]:
    """An annotation arrow's tail, control point and tip, in frame px.

    A hook leaves the end of the list's last line, level with its middle, and turns down onto the
    segment `run` px further along: its control point sits above the tip at the tail's height, so it
    leaves flat and arrives vertically. A drop leaves the list's bottom edge and lands `lean` px to one
    side, its curve bowed by `bow` of its chord (positive to the right); its tip goes as near the
    segment's middle as the list above allows.
    """
    style = block["category"]["arrow"]
    line = layout["key_line_px"]
    lines = block["category"]["key_lines"]
    seg_start, seg_end = (plot_left_px + x for x in block["segment"])
    left, right = (plot_left_px + x for x in block["extent"])
    tip_y = bars_top_px - ARROW_TIP_GAP
    if style["kind"] == "hook":
        assert block["align"] == "left", "A hook leaves a line's right end, so it needs a left-aligned list."
        end = plot_left_px + block["anchor"] + text_advance_px(lines[-1], font_pt(layout, "key_font_px"))
        tail = (end + ARROW_TAIL_GAP, list_top + (len(lines) - 0.5) * line + 0.5)
        tip = (tail[0] + style.get("run", ARROW_HOOK_RUN), tip_y)
        control = (tip[0], tail[1])
    else:
        lean = style["lean"]
        middle = (seg_start + seg_end) / 2
        tip_x = min(max(middle, left + ARROW_SEGMENT_INSET + lean), right - ARROW_SEGMENT_INSET + lean)
        tail = (tip_x - lean, list_top + len(lines) * line + ARROW_TAIL_GAP)
        tip = (tip_x, tip_y)
        dx, dy = tip[0] - tail[0], tip[1] - tail[1]
        length = (dx**2 + dy**2) ** 0.5
        control = (
            (tail[0] + tip[0]) / 2 + style["bow"] * length * dy / length,
            (tail[1] + tip[1]) / 2 - style["bow"] * length * dx / length,
        )
    assert seg_start + ARROW_SEGMENT_INSET <= tip[0] <= seg_end - ARROW_SEGMENT_INSET, (
        f"The {block['category']['name']} arrow lands at x={tip[0]:.0f}, outside its segment "
        f"({seg_start:.0f}-{seg_end:.0f}). Change its `arrow` style."
    )
    return tail, control, tip


def arrow_shape(tail: tuple[float, float], control: tuple[float, float], tip: tuple[float, float]) -> dict:
    """A house arrow through its three points, in frame px: the curve's three points and the dart's three.

    The curve ends `ARROW_CURVE_BACK_PX` behind the tip, inside the dart, which points along the curve's
    end tangent.
    """
    ex, ey = tip
    ux, uy = ex - control[0], ey - control[1]
    norm = (ux**2 + uy**2) ** 0.5
    ux, uy = ux / norm, uy / norm
    arrival = abs(degrees(atan2(uy, ux)))
    arrival = min(arrival, 180 - arrival)
    assert arrival >= ARROW_MIN_ARRIVAL_DEG, (
        f"An arrow arrives at {arrival:.0f} degrees to its bar, under {ARROW_MIN_ARRIVAL_DEG}: change its `arrow` style."
    )
    rear = (ex - ARROW_HEAD_LENGTH_PX * ux, ey - ARROW_HEAD_LENGTH_PX * uy)
    half = ARROW_HEAD_WIDTH_PX / 2
    return {
        "curve": [tail, control, (ex - ARROW_CURVE_BACK_PX * ux, ey - ARROW_CURVE_BACK_PX * uy)],
        "head": [tip, (rear[0] - half * uy, rear[1] + half * ux), (rear[0] + half * uy, rear[1] - half * ux)],
        "length": ((ex - tail[0]) ** 2 + (ey - tail[1]) ** 2) ** 0.5,
        "arrival": arrival,
    }


def key_blocks_collide(blocks: list[dict]) -> str | None:
    """The first pair of neighbouring key blocks that touch, or None if they all clear each other."""
    for left, right in zip(blocks, blocks[1:]):
        if overlaps(tuple(left["extent"]), tuple(right["extent"]), HEADER_MIN_GAP - 0.01):
            return f"{left['category']['name']} and {right['category']['name']}"
    return None


def key_header_px(blocks: list[dict], plot_left_px: float, band_top: float, subtitle_right_px: float) -> float:
    """Where the first bar's ink has to start so that every annotation fits above it, in frame px.

    A block under the subtitle has to clear it by `BAND_INSET`, like any plot ink. One that clears the
    subtitle SIDEWAYS may rise to the header's bottom edge instead, beside the subtitle's shorter lines.
    """
    needed = []
    for block in blocks:
        start = plot_left_px + block["extent"][0]
        beside = start >= subtitle_right_px + HEADER_MIN_GAP
        needed.append((band_top if beside else band_top + BAND_INSET) + block["height"])
    return max(needed)


def draw_key(fig, blocks: list[dict], plot_left_px: float, bars_top_px: float, layout: dict, fx, fy) -> None:
    """Draw the desktop annotations: each category's run-in list, and an arrow from it down to its segment.

    One text node per line, each on its own baseline with its ink centred in its line box, as the bars'
    values are. Each arrow's points are logged in frame px, which is what the Figma frame aims its house
    arrow at.
    """
    list_font = font_pt(layout, "key_font_px")
    line = layout["key_line_px"]
    for block in blocks:
        category = block["category"]
        slug = slugify(category["name"])
        list_top = bars_top_px - KEY_BAR_SPACE - len(category["key_lines"]) * line
        for index, text in enumerate(category["key_lines"]):
            fig.text(
                fx(plot_left_px + block["anchor"]),
                fy(list_top + index * line + line / 2 + cap_height_px(list_font) / 2),
                text,
                ha=block["align"],
                va="baseline",
                fontsize=list_font,
                color=MEMBER_TEXT_COLOR,
                gid=f"key__{slug}-members" if index == 0 else f"key__{slug}-members-line{index}",
            )
        shape = arrow_shape(*arrow_points(block, list_top, bars_top_px, plot_left_px, layout))
        to_figure = [(fx(x), fy(y)) for x, y in shape["curve"]]
        fig.add_artist(
            PathPatch(
                MplPath(to_figure, [MplPath.MOVETO, MplPath.CURVE3, MplPath.CURVE3]),
                transform=fig.transFigure,
                fill=False,
                edgecolor=ARROW_COLOR,
                linewidth=POINTS_PER_PIXEL,
                capstyle="butt",
                gid=f"key__{slug}-arrow",
            )
        )
        fig.add_artist(
            Polygon(
                [(fx(x), fy(y)) for x, y in shape["head"]],
                closed=True,
                transform=fig.transFigure,
                facecolor=ARROW_COLOR,
                edgecolor="none",
                linewidth=0,
                gid=f"key__{slug}-arrow-head",
            )
        )
        (tx, ty), (cx, cy), _ = shape["curve"]
        paths.log.info(
            f"arrow {slug}: tail ({tx:.1f}, {ty:.1f}), control ({cx:.1f}, {cy:.1f}), tip "
            f"({shape['head'][0][0]:.1f}, {shape['head'][0][1]:.1f}); {shape['length']:.0f}px, arriving at "
            f"{shape['arrival']:.0f} degrees"
        )


def check_key_lines() -> None:
    """Assert each category's key lines spell out its members, so a designer's breaks cannot drift."""
    for category in MAIN_CATEGORIES:
        assert " ".join(category["key_lines"]) == run_in_list(category["members"]), (
            f"The key lines for {category['name']} no longer spell out its members: re-break "
            f"{run_in_list(category['members'])!r}."
        )


def run_in_list(members: list[str]) -> str:
    """The members as one comma-separated phrase, in sentence case: "Paid work, commuting, homework".

    They are a list inside a phrase, which the style guide sets in sentence case. A word that opens with
    two capitals is an abbreviation ("TV & radio") and keeps them.
    """

    def lowered(name: str) -> str:
        return name if name[1:2].isupper() else name[:1].lower() + name[1:]

    return ", ".join([members[0], *(lowered(name) for name in members[1:])])


def draw_footer(fig, note: str | None, source_citation: str, layout: dict, fx, fy) -> None:
    """Fill the template's footer slots: Note, Data source, tagline and license.

    The footer is bottom-anchored, so the rows below the Note keep their y whatever the Note does and
    the Note itself grows upward from a fixed ink bottom.

    Two shapes, told apart by whether the template has a `tagline_y`: the 850-wide frames put the
    tagline and the license on one shared row, and the 540-wide ones give the license a full-width row
    of its own and carry no tagline at all.
    """
    width_px = layout["size"][0]
    margin_px = layout["margin"]
    template = layout["template_text"]
    content_px = width_px - 2 * margin_px

    if note is not None:
        note_top = template["note_bottom_px"] - lines_in(note) * template["note_line_px"]
        draw_note(fig, margin_px, note_top, note, template, "note", fx, fy)
    draw_slot(
        fig,
        fx(margin_px),
        fy(template["source_y"]),
        f"Data source: {source_citation}",
        template["source_px"],
        None,
        "data-source",
        FOOTER_COLOR,
    )

    if "tagline_y" not in template:
        # Nothing shares this row, so there is nothing to shrink — only the fit to check.
        assert fits_slot(run_row_width(license_runs(), template["license_px"]), content_px), (
            f"The license row needs more than the frame's {content_px:.0f}px. The phrasing gives, never a name."
        )
        draw_run_row(fig, license_runs(), template["license_px"], margin_px, template["license_y"], "license", fx, fy)
        return

    # The tagline and the license share this row: the tagline left, the license right-aligned to the
    # content edge.
    row_px = template["license_px"]
    # Nothing wraps this row — the tagline's wording is fixed and a name is never shortened — so
    # instead the row is drawn a hair smaller when this step's font would collide the two, which
    # the template's narrower Lato would not. The assert is the real limit: past it the row does
    # not fit even once the template sets it, and the wording has to give.
    needed_px = (
        text_advance_px(TAGLINE, row_px * POINTS_PER_PIXEL)
        + LICENSE_TAGLINE_GAP
        + run_row_width(license_runs(), row_px)
    )
    assert fits_slot(needed_px, content_px, LATO_BOLD_SLOT_SLACK), (
        f"The tagline and license need {needed_px:.0f}px of the footer's {content_px:.0f}px row. "
        f"Shorten the license's wording — never a name."
    )
    row_px *= min(1.0, content_px / needed_px)
    draw_slot(
        fig,
        fx(margin_px),
        fy(template["tagline_y"]),
        wrap_to_slot(TAGLINE, template["tagline_slot_px"], row_px),
        row_px,
        None,
        "tagline",
        FOOTER_COLOR,
    )
    # "by <names>", not the template's "by the author <name>": with two names those two words are
    # what pushes the line past the tagline it shares a row with. The license and the names it credits
    # are set in bold, as the templates set their own CC-BY, which is why the row is laid out as runs
    # rather than written as one string.
    draw_run_row(
        fig,
        license_runs(),
        row_px,
        width_px - margin_px,
        template["license_y"],
        "license",
        fx,
        fy,
        align="right",
    )


# ---------------------------------------------------------------------------
# Key layout
# ---------------------------------------------------------------------------


def segment_spans(row, px_per_min: float, groups: list[dict]) -> dict[str, tuple[float, float]]:
    """Each group's (start, end) in template pixels, for one row of the chart."""
    spans = {}
    cumulative = 0.0
    for group in groups:
        minutes = float(row[group["column"]])
        spans[group["column"]] = (cumulative * px_per_min, (cumulative + minutes) * px_per_min)
        cumulative += minutes
    return spans


# ---------------------------------------------------------------------------
# Text and color helpers
# ---------------------------------------------------------------------------


def overlaps(a: tuple[float, float], b: tuple[float, float], gap: float) -> bool:
    """Whether two spans come within `gap` of each other."""
    return a[0] - gap < b[1] and b[0] - gap < a[1]


def font_pt(layout: dict, role: str) -> float:
    """One of the layout's type sizes, in points, from the whole template pixels it is declared in.

    Declared in pixels because that is the unit the templates state their own slots in — 25, 16, 14, 12
    and 11 — and because declaring them in points is what produced sizes like 12.153px, which no
    template would ask for and no designer would set. matplotlib wants points, so the conversion lives
    here rather than in the table.
    """
    return layout[role] * POINTS_PER_PIXEL


def line_px(points: float) -> float:
    """A line of text at this point size, in template pixels."""
    return 1.3 * points / POINTS_PER_PIXEL


def tint(color, weight: float) -> tuple[float, float, float]:
    """Blend a color towards white. weight=0 keeps it, weight=1 turns it white."""
    r, g, b = to_rgb(color)
    return (r + (1 - r) * weight, g + (1 - g) * weight, b + (1 - b) * weight)


def resolve_color(spec: tuple, palette) -> tuple[float, float, float]:
    """Resolve a color spec into RGB.

    ("deep", i) is a seaborn palette position and ("tint", i, w) a blend of one towards white — both
    placeholders for a color Figma sets. ("hex", fill) and ("hex", fill, text) name a library color
    outright, the second form pairing a light fill with the darker variant its text uses.
    """
    if spec[0] == "hex":
        return to_rgb(spec[1])
    if spec[0] == "deep":
        return palette[spec[1]]
    return tint(palette[spec[1]], spec[2])


def header_text_color(spec: tuple, palette) -> tuple[float, float, float]:
    """The text form of a fill: a pale group's own fill is unreadable as a name on the light
    background, so it keeps the hue at a much shallower tint.

    A ("literal", color) spec passes through unchanged, which is how punctuation between names avoids
    taking either name's color.
    """
    if spec[0] == "literal":
        return to_rgb(spec[1])
    if spec[0] == "hex":
        # A three-part spec names the library's own darker variant of this fill; two parts leave it to
        # be derived, which is the same rule applied by measurement.
        return to_rgb(spec[2]) if len(spec) > 2 else readable_on_background(spec[1])
    if spec[0] == "tint":
        return tint(palette[spec[1]], spec[2] * 0.4)
    return readable_on_background(palette[spec[1]])


def readable_on_background(color) -> tuple[float, float, float]:
    """The same hue, darkened just far enough to be read as text on the template's canvas.

    Returns the colour untouched when it already clears the bar, so this only bites on fills light
    enough to need it.
    """
    shaded = to_rgb(color)
    while contrast_ratio(shaded, BACKGROUND_COLOR) < TEXT_CONTRAST_MIN:
        shaded = shade(shaded, 0.02)
    return shaded


def shade(color, weight: float) -> tuple[float, float, float]:
    """Blend a color towards black. weight=0 keeps it, weight=1 turns it black."""
    r, g, b = to_rgb(color)
    return (r * (1 - weight), g * (1 - weight), b * (1 - weight))


def check_contrast() -> None:
    """Check every contrast ratio this chart's colors have to hold, at the opacity it draws them.

    A ratio either clears its floor or matches a pin in `CONTRAST_ALLOWANCES`, and an allowance that
    is no longer needed fails too. Recorded numbers go stale and prose lies: the comment beside
    `SEGMENT_ALPHA` claimed for a while that 0.9 would fix the in-bar labels, and it does not.
    Measuring on every build is the only version of those numbers that cannot drift.
    """
    fills = [group["color"][1] for group in MAIN_CATEGORY_GROUPS]
    names = [group["label"] for group in MAIN_CATEGORY_GROUPS]
    composited = [composite_on_background(fill) for fill in fills]

    # Touching fills need a lightness gap, or the stack merges into one block in grayscale — and the
    # same gap has to survive dichromacy, which redistributes lightness. Segments separated by a gap of
    # canvas do not touch, so the gap carries the boundary and these floors do not apply.
    seams = list(zip(zip(composited, names), list(zip(composited, names))[1:])) if SEGMENT_GAP_PX == 0 else []
    for (fill, name), (next_fill, next_name) in seams:
        hold_contrast(
            ("seam", name, next_name),
            contrast_ratio(fill, next_fill),
            SEAM_MIN_RATIO,
            f"the {name} and {next_name} segments touch",
            "Reorder the palette, or raise SEGMENT_ALPHA",
        )
        worst = min(
            contrast_ratio(simulate_dichromacy(fill, kind), simulate_dichromacy(next_fill, kind))
            for kind in DICHROMACY_MATRICES
        )
        hold_contrast(
            ("cvd-seam", name, next_name),
            worst,
            SEAM_MIN_RATIO,
            f"the {name} and {next_name} seam under colour-blindness",
            "Reorder the palette, or pick a pair that differs in tone as well as hue",
        )
    # Values sit inside the segments, so they are body text on that fill.
    for fill, name in zip(composited, names):
        color = value_label_color(fill)
        hold_contrast(
            ("value", name),
            contrast_ratio(color, fill),
            VALUE_LABEL_MIN_RATIO,
            f"the value inside the {name} segment, in its best available color ({color})",
            "Raise SEGMENT_ALPHA, or draw this segment's values outside the bar",
        )
    # A category's name and member list are printed in its own color, on the cream canvas.
    for group in MAIN_CATEGORY_GROUPS:
        spec = group["color"]
        color = spec[2] if len(spec) > 2 else spec[1]
        hold_contrast(
            ("header", group["label"]),
            contrast_ratio(color, BACKGROUND_COLOR),
            HEADER_TEXT_MIN_RATIO,
            f"the {group['label']} name on the canvas",
            "Pair the fill with its Line and Slope Charts variant",
        )


def hold_contrast(key: tuple, ratio: float, floor: float, what: str, remedy: str) -> None:
    """One measured ratio against its floor, or against the shortfall this chart has accepted."""
    allowance = CONTRAST_ALLOWANCES.get(key)
    if ratio + CONTRAST_TOLERANCE >= floor:
        assert allowance is None, (
            f"CONTRAST_ALLOWANCES still pins {key} at {allowance:.2f}:1, but {what} now measures "
            f"{ratio:.2f}:1 and clears the {floor}:1 floor. Delete the allowance."
        )
        return
    assert allowance is not None, (
        f"At SEGMENT_ALPHA={SEGMENT_ALPHA}, {what} measures {ratio:.2f}:1, under the {floor}:1 floor. "
        f"{remedy} — or, if the shortfall is deliberate, pin it in CONTRAST_ALLOWANCES with the reason."
    )
    assert ratio + CONTRAST_TOLERANCE >= allowance, (
        f"{what.capitalize()} has regressed to {ratio:.2f}:1, below the {allowance:.2f}:1 this chart accepts. {remedy}."
    )


def check_members_are_the_largest(detail: Table) -> None:
    """Assert each category's key names its biggest members, not an arbitrary four or five of them.

    A key with fewer names than the category has members is a selection, and the only defensible
    selection is by size. Measured on the countries actually drawn, and on medians rather than means
    so one country's coding choice cannot promote a member into the key.
    """
    assert {category["name"] for category in MAIN_CATEGORIES} == set(KEY_MEMBER_COLUMNS), (
        "KEY_MEMBER_COLUMNS no longer covers exactly the drawn categories."
    )
    for category in MAIN_CATEGORIES:
        spec = KEY_MEMBER_COLUMNS[category["name"]]
        residual = {spec["residual"]} if "residual" in spec else set()
        assert set(category["members"]) == set(spec["named"]) | residual, (
            f"The names drawn for {category['name']} and the columns they map to have drifted: "
            f"{sorted(set(category['members']) ^ (set(spec['named']) | residual))}."
        )
        columns = list(spec["named"].values()) + list(spec["unnamed"])
        assert not set(columns) - set(detail.columns), f"Source columns changed under {category['name']}."
        medians = {column: detail[column].median() for column in columns}
        # A member no country reports has no median; it cannot outrank anything.
        smallest_named = min(
            ((name, medians[column]) for name, column in spec["named"].items() if pd.notna(medians[column])),
            key=lambda named: named[1],
        )
        for column in spec["unnamed"]:
            median = medians[column]
            assert pd.isna(median) or median <= smallest_named[1], (
                f"{category['name']} names '{smallest_named[0]}' at a median {smallest_named[1]:.1f} min/day "
                f"but leaves '{column}' unnamed at {median:.1f} — the key is naming a smaller member than "
                f"one it hides. Swap the name, or say why in KEY_MEMBER_COLUMNS."
            )


def contrast_ratio(first, second) -> float:
    """WCAG contrast ratio between two colors."""
    light, dark = sorted((relative_luminance(first), relative_luminance(second)), reverse=True)
    return (light + 0.05) / (dark + 0.05)


def relative_luminance(color) -> float:
    """WCAG relative luminance: sRGB channels linearised, then weighted."""
    channels = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in to_rgb(color)]
    return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2]


def value_label_color(fill) -> str:
    """White or dark for a value sitting on `fill`, whichever has the higher contrast against it."""
    return "white" if contrast_ratio("white", fill) >= contrast_ratio(DARK_VALUE_COLOR, fill) else DARK_VALUE_COLOR


def simulate_dichromacy(color, kind: str) -> tuple[float, float, float]:
    """A color as a dichromat sees it — Vienot-Brettel-Mollon, applied in linear RGB.

    Here because a seam is a LIGHTNESS gap, and lightness is exactly what dichromacy redistributes: two
    fills can sit 2.3:1 apart in grayscale and 1.1:1 apart for a red-green colour-blind reader, which is
    the case this chart actually has. Nothing else in the step would notice.
    """
    matrix = DICHROMACY_MATRICES[kind]
    channels = [srgb_to_linear(c) for c in (color if not isinstance(color, str) else to_rgb(color))]
    out = [min(1.0, max(0.0, sum(m * c for m, c in zip(row, channels)))) for row in matrix]
    return tuple(linear_to_srgb(c) for c in out)


def srgb_to_linear(c: float) -> float:
    return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4


def linear_to_srgb(c: float) -> float:
    return c * 12.92 if c <= 0.0031308 else 1.055 * c ** (1 / 2.4) - 0.055


def composite_on_background(color, alpha: float | None = None) -> tuple[float, float, float]:
    """A fill as it lands on the canvas once its opacity is applied — the color a label sits on.

    `alpha` is read at call time, not captured as a default: a default argument would freeze
    `SEGMENT_ALPHA` at import, which both hides a later change to the constant and makes
    `check_contrast` untestable against any other opacity.
    """
    alpha = SEGMENT_ALPHA if alpha is None else alpha
    fill, canvas = to_rgb(color), to_rgb(BACKGROUND_COLOR)
    return tuple(alpha * f + (1 - alpha) * c for f, c in zip(fill, canvas))


def text_width_px(text: str, fontsize: float, bold: bool = False) -> float:
    """Measured width of rendered text, in template pixels.

    Bold text is measured in the bold face rather than scaled from the regular one: the error in
    any single fudge factor grows with the length of the string, so a long bold run overruns what
    follows it while a short one looks fine.
    """
    if not text.strip():
        return 0.0
    prop = FontProperties(family=MEASURED_FONT_STACK, size=fontsize, weight="bold" if bold else "normal")
    points = TextPath((0, 0), text, prop=prop).get_extents().width
    return points / POINTS_PER_PIXEL


def cap_height_px(fontsize: float) -> float:
    """Height of a digit's ink above the baseline, in template pixels."""
    prop = FontProperties(family=MEASURED_FONT_STACK, size=fontsize)
    return TextPath((0, 0), "0", prop=prop).get_extents().ymax / POINTS_PER_PIXEL


def draw_note(fig, x_px: float, y_px: float, text: str, template: dict, gid: str, fx, fy) -> None:
    """Draw a Note with its lead-in bold: `Note:` in bold, then the sentence in regular.

    matplotlib has no rich text, so the first line is two objects, and every later line is one object of
    its own at `note_line_px` pitch: a multi-line block sets its own line height, which renders a pitch
    that disagrees with the first line's. The lead-in is anchored on its own ink centre and the remainder
    on its LEFT edge, which is what survives Figma: a centred run re-rendered in the template's narrower
    Lato shrinks away from its centre, and doing that to the remainder would open a gap after the lead-in.
    """
    size_px = template["note_px"]
    line_height_px = template["note_line_px"]
    fontsize = size_px * POINTS_PER_PIXEL
    lines = text.split("\n")
    assert lines[0].startswith(NOTE_LEAD), f"The Note does not start with {NOTE_LEAD!r}: {lines[0][:40]!r}"

    drawn, ink_px, step_px = place_run(NOTE_LEAD + " ", fontsize, bold=True)
    fig.text(
        fx(x_px + ink_px / 2),
        fy(y_px),
        drawn,
        ha="center",
        va="top",
        fontsize=fontsize,
        fontweight="bold",
        color=FOOTER_COLOR,
        gid=gid,
    )
    fig.text(
        fx(x_px + step_px),
        fy(y_px),
        lines[0][len(NOTE_LEAD) :].lstrip(),
        ha="left",
        va="top",
        fontsize=fontsize,
        color=FOOTER_COLOR,
        gid=f"{gid}--rest",
    )
    for index, line in enumerate(lines[1:], start=1):
        draw_slot(
            fig,
            fx(x_px),
            fy(y_px + index * line_height_px),
            line,
            size_px,
            None,
            f"{gid}--line-{index + 1}",
            FOOTER_COLOR,
        )


def draw_slot(
    fig, x, y, text: str, size_px: float, line_height_px: float | None, gid: str, color=TITLE_COLOR, ha="left"
):
    """Fill one of the template's text slots, at the size and line height the template gives it."""
    fig.text(
        x,
        y,
        text,
        ha=ha,
        va="top",
        fontsize=size_px * POINTS_PER_PIXEL,
        linespacing=(line_height_px / size_px) if line_height_px else 1.2,
        color=color,
        gid=gid,
    )


def license_runs() -> list[tuple[str, bool]]:
    """The license row, as (text, bold) runs: the license itself and each name it credits are bold.

    Every space rides at the *end* of a run, never at the start: a leading space is invisible to
    `TextPath`, so a run beginning with one gets laid out flush against the run before it.
    """
    runs: list[tuple[str, bool]] = [("Licensed under ", False), ("CC-BY ", True), ("by ", False)]
    for index, author in enumerate(AUTHORS):
        last = index == len(AUTHORS) - 1
        if index:
            runs.append(("and " if last else ", ", False))
        runs.append((author if last else f"{author} ", True))
    return runs


def run_row_width(runs: list[tuple[str, bool]], size_px: float) -> float:
    """Width of a row of runs: every run's step, but only the last one's ink."""
    fontsize = size_px * POINTS_PER_PIXEL
    placements = [place_run(text, fontsize, bold) for text, bold in runs]
    return sum(step for _, _, step in placements[:-1]) + placements[-1][1]


def fits_slot(measured_px: float, slot_px: float, ratio: float = LATO_SLOT_SLACK) -> bool:
    """Whether text this step measures at `measured_px` fits `slot_px` once the template sets it.

    The question is about the frame, so the step's own width is divided by how much wider its font is
    than the template's.
    """
    return measured_px <= slot_px * ratio


def draw_run_row(
    fig, runs: list[tuple[str, bool]], size_px: float, x_px: float, y_px: float, gid: str, fx, fy, align="left"
) -> None:
    """Draw one row of mixed-weight runs, laid out left to right from `x_px` (or back from it).

    matplotlib has no rich text, so a row that changes weight mid-line is several text objects — which
    is also what Figma wants, since a single node whose weight varies has to be re-ranged by hand.
    """
    fontsize = size_px * POINTS_PER_PIXEL
    placements = [place_run(text, fontsize, bold) for text, bold in runs]
    cursor = x_px - run_row_width(runs, size_px) if align == "right" else x_px
    for index, (drawn, ink_px, step_px) in enumerate(placements):
        fig.text(
            fx(cursor + ink_px / 2),
            fy(y_px),
            drawn,
            ha="center",
            va="top",
            fontsize=fontsize,
            fontweight="bold" if runs[index][1] else "normal",
            color=FOOTER_COLOR,
            gid=f"{gid}-{index}",
        )
        cursor += step_px


def wrap_to_slot(text: str, slot_px: float, size_px: float, slack: float = LATO_SLOT_SLACK) -> str:
    """Wrap text into one of the template's slots, at the template's own size.

    `slack` converts the slot into this step's font: a Lato slot holds a little more than this step
    measures and a serif slot a little less, so the two faces pass different figures.
    """
    return wrap_to_width(text, slot_px * slack, size_px * POINTS_PER_PIXEL)


def lines_in(text: str) -> int:
    """Line count of already-wrapped text."""
    return text.count("\n") + 1


def place_run(text: str, fontsize: float, bold: bool = False) -> tuple[str, float, float]:
    """A run's drawn text, the width to centre it on, and the step to the next run.

    A run's trailing space belongs to the layout, not to its glyphs — so it is dropped from the text
    and kept in the step. Centring the space along with the ink puts the ink half a space off, which
    is invisible here but not in Figma: it trims trailing space out of a text box, so a separator dot
    ends up hugging the name after it.
    """
    drawn = text.strip()
    return drawn, text_advance_px(drawn, fontsize, bold), text_advance_px(text, fontsize, bold)


def text_advance_px(text: str, fontsize: float, bold: bool = False) -> float:
    """Width of text *including* any trailing space, in template pixels.

    `TextPath` measures ink, so a trailing space contributes nothing to its extents — laying runs
    out by that measurement butts each one against the last (`study:Paid work`). Measuring with a
    sentinel glyph on the end and subtracting it back gives the advance instead.
    """
    sentinel = "|"
    return text_width_px(text + sentinel, fontsize, bold) - text_width_px(sentinel, fontsize, bold)


def wrap_to_width(text: str, max_px: float, fontsize: float, bold: bool = False) -> str:
    """Wrap text greedily against measured glyph widths, in template pixels."""
    lines: list[str] = []
    current = ""
    for word in text.split():
        candidate = f"{current} {word}".strip()
        if current and text_width_px(candidate, fontsize, bold) > max_px:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return "\n".join(lines)


def format_hours(minutes: float) -> list[str]:
    """Hours-and-minutes candidates, longest first: '8 hours 28 mins', '8h 28m', '508'."""
    hours, mins = divmod(round(minutes), 60)
    hours_word = "hour" if hours == 1 else "hours"
    if mins == 0:
        return [f"{hours} {hours_word}", f"{hours}h", f"{round(minutes)}"]
    mins_word = "min" if mins == 1 else "mins"
    return [f"{hours} {hours_word} {mins} {mins_word}", f"{hours}h {mins}m", f"{round(minutes)}"]


def value_candidates(group: dict, minutes: float, with_suffix: bool) -> list[str]:
    """In-bar label candidates for a segment, longest first.

    Every drawn segment is worth hours rather than minutes, so all four set `as_hours`; `unit_suffix`
    puts the unit on the leftmost segment of a row where the values are minutes.
    """
    if group.get("as_hours"):
        return format_hours(minutes)
    if with_suffix and group.get("unit_suffix"):
        return [f"{round(minutes)} mins", f"{round(minutes)}"]
    return [f"{round(minutes)}"]


def value_label(group: dict, minutes: float, form: int, available_px: float, layout: dict) -> str | None:
    """A segment's label in its column's chosen form, or nothing where that form does not fit.

    One column, one form, and no shorter fallback: `format_hours`' last candidate is the bare minute
    count, and a row printing "162" among rows printing "2h 42m" does not read as a narrow bar — it
    reads as a different unit, with nothing on the frame to say which. The mobile frame has 388px of
    plot and two segments too narrow for the compact form, so it is the frame that made this visible;
    the rule is the one `value_label_columns` already states for choosing the form in the first place.
    Leaving those two unlabelled costs the reader nothing: the bar carries the value, and the row
    still visibly adds to a day.
    """
    candidates = value_candidates(group, minutes, layout["with_mins_suffix"])
    return fit_text(
        candidates[form : form + 1], available_px - layout["value_inset_px"], font_pt(layout, "value_font_px")
    )


def fit_text(candidates: list[str], available_px: float, fontsize: float) -> str | None:
    """The longest candidate that fits the available width once the frame sets it in Lato, or None."""
    for candidate in candidates:
        if fits_slot(text_width_px(candidate, fontsize) + VALUE_PAD, available_px):
            return candidate
    return None


def slugify(name: str) -> str:
    """Layer-panel-friendly id: lowercase, hyphens for spaces and underscores."""
    return name.lower().replace(" & ", "-").replace(" ", "-").replace("_", "-").replace(":", "")


def build_note(ages: dict[str, str], layout: dict) -> str:
    """Compose the Note row: the age-of-reference exceptions, if any, then what the averages cover."""
    described = {
        "15 and more": "15 and over",
        "15-74": "15 to 74",
        "20-64": "20 to 64",
    }
    exceptions = ", ".join(f"{country} ({described.get(age, age)})" for country, age in sorted(ages.items()))
    # Only the exceptions, because the subtitle already says 15 to 64 and the Note has two lines to
    # spend on things said nowhere else. With the 2010 cutoff there are no exceptions left, so this is
    # normally empty — it exists for a release that adds an older survey back.
    ages_sentence = f"Estimates cover people aged 15 to 64, except in {exceptions}. " if exceptions else ""
    text = f"{NOTE_LEAD} " + ages_sentence
    # The Note's lines go to what a reader needs to read a bar right, and only that.
    #
    # First, what the averages are over, and what that does to paid work. A reader who sees 2h 57m of
    # paid work in Italy reads it as a short working day; it is the average across everyone aged 15 to 64,
    # working or not. "Everyone" is not stated in the workbook but follows from the data: each country's
    # categories add up to the whole day, which averages over participants only would not. The age is
    # left to the subtitle, and how the zeros are counted goes unsaid, as obvious once a reader knows the
    # averages include people who don't work. "Work or study" because the chart adds the two up: someone
    # who only studies still counts toward the bar. "Weekends" is all the source supports: the workbook
    # says "both weekdays and weekends", and neither the dataset page nor its Data Explorer metadata says
    # how the days are weighted (the metadata notes that "the number of diary days sampled" differs by
    # country). So no "all seven days", nor "weekdays and weekends alike", which hints at equal weight.
    #
    # Then what the green segment holds beyond unpaid work: the source's code 5, folded in here (see
    # `MAIN_CATEGORY_GROUPS`). Per the workbook's activity sheet, 5.1 is religious/spiritual activities and
    # civic obligations, and 5.2 "other (no categories)" is whatever the OECD did not assign elsewhere,
    # which differs by survey: diary filling and residual minutes; waiting, "doing nothing" and travel to
    # leisure activities (Canada); all travel except commuting (Japan, per the footnote on the Total
    # sheet — its mapping column still describes the 2016 survey); and unspecified travel (HETUS 2020
    # countries, UK, Germany, Italy), which Belgium, Hungary and Luxembourg count under personal care
    # instead. Hence "some travel", without naming a kind.
    #
    # No generic comparability sentence: it named no comparison a reader could act on. The one country
    # the OECD flags as not comparable is left off the chart (`NOT_COMPARABLE`).
    text += (
        "Averages cover weekends and people who don’t work or study. Unpaid work also includes religious "
        "and civic activities, and time the OECD doesn’t assign to another category, including some travel."
    )
    # Against the narrower of the Note's own slot and the content width — the slot is the template's,
    # but a mobile frame's content is narrower than it.
    template = layout["template_text"]
    content_px = layout["size"][0] - 2 * layout["margin"]
    # The lead-in is drawn bold and bold is wider, so its extra width comes off the wrap's budget
    # here rather than being discovered as an overhanging first line. Taken off every line, not just
    # the first: it is under 2px at this size, and both frames wrap to the same break points either
    # way, so the simpler rule costs nothing and cannot leave the first line short of room.
    note_pt = template["note_px"] * POINTS_PER_PIXEL
    bold_extra = text_advance_px(NOTE_LEAD, note_pt, bold=True) - text_advance_px(NOTE_LEAD, note_pt)
    slot_px = min(template["note_slot_px"], content_px) - bold_extra
    wrapped = wrap_to_slot(text, slot_px, template["note_px"], LATO_NOTE_SLACK)
    # Two lines on the desktop frame, whose footer grows DOWNWARD from a fixed top (see
    # `note_bottom_px`), so a third eats the template's bottom margin rather than the chart's band.
    # The mobile frame has no Note slot at all and draws this above its footer rows, where a line costs
    # a line of chart and nothing else — which is why its cap is its own number.
    cap = template.get("note_max_lines", 2)
    assert lines_in(wrapped) <= cap, (
        f"The Note wraps to {lines_in(wrapped)} lines and this frame holds {cap} — shorten it, or "
        f"re-pin the frame's footer and raise `note_max_lines` together."
    )
    return wrapped
