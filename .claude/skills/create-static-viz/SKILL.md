---
name: create-static-viz
description: >-
  Build or refresh an OWID static visualization end to end — resolve what data it needs from an old
  static viz image, an indicator, or a grapher chart; check both the ETL catalog and the producer's own
  site for a newer release and route to /create-dataset or /update-dataset when one exists; write the
  viz://static matplotlib step that emits Figma-ready SVG and PNG at the static-chart templates'
  proportions; then hand off to /owid-staff:create-figma-chart. Sketch (draft) mode: prototype from a
  CSV/Excel/parquet file or a data pull in a gitignored scratch dir, iterate in matplotlib and Figma,
  then finalize it into a viz://static step; with no mode named, it asks: sketch first or full flow. Trigger when the user asks to "refresh
  this static viz", "remake this chart as a static image", "create a static viz", "sketch a static viz
  from this CSV", "brainstorm a chart from this data", pastes an old static viz image or filename and
  asks for a better version, or picks up a viz from the static-viz refresh queue.
metadata:
  internal: true
  owner: paarriagadap
---

# Create or refresh a static visualization

Joins the three halves of a static-viz refresh that are otherwise separate: getting the data into
ETL at a current vintage, drawing it in an `viz://static` step whose SVG a designer can
actually pick up, and getting that SVG into the Charts file.

**Model check:** the session context names the running model. On **Fable**, recommend re-running on
**Opus** (or **Sonnet** for a mechanical re-render) before starting, and continue only on the user's
say-so — same rule as `/owid-staff:create-figma-chart`.

> **Paired skill — an update here may oblige an update there, and the reverse.**
> `/owid-staff:create-figma-chart` owns everything that happens inside Figma,
> and this skill hands off to it at Step 7. The two share a contract that lives half in each file, so
> **when you change something on this list, check the other skill in the same session and update it
> too — or state explicitly that you checked and no change was needed.** Neither side may drift
> silently; a stale cross-skill fact is how a later run re-derives geometry by trial and error.
> That skill lives in `owid/skills-private` (the `owid-staff` plugin, auto-installed here via
> `.claude/settings.json`); invoke it as `/owid-staff:create-figma-chart`.
>
> | Shared fact | Owner | Consumed by |
> |---|---|---|
> | Template geometry — node ids, sizes, band top, footer starts | [`TEMPLATES.md`](TEMPLATES.md) | both |
> | The content box and the band a chart is fitted into | TEMPLATES.md | both |
> | Node naming (`gid`s) this step emits, and frame proportions | this skill | that skill's Steps 1/3/7–8 |
> | Which text slots this step fills vs. leaves to the template | this skill | that skill's Step 6 |
> | Type and palette — this step sets neither | that skill | this skill defers to it |
> | The design vocabulary (per chart type, labeling, colors) | that skill's `GUIDELINES.md` | both |
> | The sketch dir `ai/static-viz-sketches/<slug>/`, what its SVG carries, and the `Figma handoff` docstring section that records the page | this skill ([reference/SKETCHING.md](reference/SKETCHING.md)) | that skill's sketch mode, its `local-svg` stage |
> | A sketch frame's render size: the `W×H px` its band leaves, reported by the `local-svg` stage and recorded as `Render size` in the `Figma handoff` | that skill measures it (`SKETCH-AND-FINALIZE.md` §2.6) | this skill renders at it ([reference/SKETCHING.md](reference/SKETCHING.md) §5) |
> | A year axis opens on the data's first year and closes on its last, each as a tick; a date axis takes grapher's calendar grid for its `display.timeInterval`; either is a 1px `#999` line with 5px `#999` marks | this skill draws it ([reference/WRITING-THE-STEP.md](reference/WRITING-THE-STEP.md)) | that skill's restyle warns when it does not |
> | The sketch marker — page `… [sketch]`, frame `<slug>--sketch`; no sketch carries the bare website slug | that skill | this skill reports it |
> | Finalize mode as the re-entry point once a sketch has its `viz://static` step | that skill | this skill's Sketch mode, §8 (its own finalize hands off to it) |
> | The finalize split for a sketch with no step: both halves, the ETL steps only, or the Figma checks only, asked by whichever skill the finalize starts in | the Figma-checks-only rules: that skill (`SKETCH-AND-FINALIZE.md` F1); the ETL half: this skill ([reference/SKETCHING.md](reference/SKETCHING.md) §7) | both |
> | The desktop + mobile pair as the default, offered once more when desktop-only, and the outcome reported | that skill (`reference/MOBILE-VERSION.md`) | both; this skill draws the mobile layout |
>
> The asymmetry worth remembering: **this skill owns the data, the geometry and the proportions; that
> one owns the type and the palette.** A change that crosses that line belongs in both files. In
> particular, if you change what the step emits — node naming, frame proportions, which text slots it
> fills — check whether that skill's Step 1/3/7 notes on local SVGs still hold.
>
> Its **`GUIDELINES.md`** is where the visual vocabulary this
> skill defers to actually lives — the per-chart-type rules, direct labeling in place of legends, the
> OWID palette, the annotation and reference-line conventions. Read the section for your chart type
> before choosing a form or deciding what to label: the point is not to style anything here, it is to
> avoid emitting a structure the Figma pass then has to undo (a legend that should have been direct
> labels, a category count that cannot be labeled in place). That file also indexes the design team's
> **DI Chart Library** (`pltrHXyVLg2XaNq4AvxPaK`, **read-only**) — finished charts filed by chart
> type (`GUIDELINES.md` keeps the current per-page counts), which is the closest thing to precedent for whatever you are about to draw.

**Log problems with this skill in `lessons.md`**, beside the sketch or in `ai/static-viz-sketches/<slug>/`, as you hit
them: what you expected, what happened, the rule.

Two companions in this directory:

- **[`TEMPLATES.md`](TEMPLATES.md)** — the static-chart template geometry, measured off the Charts
  file. Read it before laying anything out; don't re-derive it through MCP calls.
- **`scripts/verify_static_viz.py`** — mechanical check that the emitted files honor the Figma
  handoff contract. Run it before showing anyone the chart.

The step-by-step detail lives in [`reference/`](reference/) and is read *at* that step:

| Read | When | Covers |
|---|---|---|
| [reference/WRITING-THE-STEP.md](reference/WRITING-THE-STEP.md) | Step 4 | The handoff contract, grapher's axis and tick treatment, encoding diagrams, desktop/mobile pairing, text slots, labelling many categories, Figma-surviving anchors, the assertions to write. |
| [reference/GOTCHAS.md](reference/GOTCHAS.md) | Its **Data** section at Step 1, before any column is used; the rest on an error, or grep by symptom | Data, layout and workflow pitfalls. |
| [reference/FINALIZING.md](reference/FINALIZING.md) | Step 8b, and before any review request | The fact, style and Figma checks on the final texts of every frame. |
| [reference/SKETCHING.md](reference/SKETCHING.md) | Sketch mode, instead of Steps 1–4 | Data pull, scaffold, render, verify, the Figma sketch handoff, iterating, finalizing into a step. |

**Size budget, enforced by `--structure`: this spine under 41 KB, TEMPLATES.md under 25 KB.** Both are read on every
run, so a paragraph added here costs every future viz — new detail belongs in the reference file for
its step. After editing any doc in this skill:

```bash
.venv/bin/python .claude/skills/create-static-viz/scripts/verify_docs.py --structure
# and after moving text between files, prove nothing was dropped:
.venv/bin/python .claude/skills/create-static-viz/scripts/verify_docs.py --against <ref>
```

**When you do make a Figma MCP call, batch it.** A call costs twice — the network hop to the hosted
connector **and the model turn around it**. The hop is environment-specific and **the cloud is the
faster side of it**: `get_screenshot` 7.8–9.9 s from a sandbox against 12.5–20.5 s locally,
`use_figma` 0.70 s against 3.5–5.8 s. The **turn** is not environmental — it tracks the work in it,
and identical light probes measured 2.8 s in a sandbox against 3.7 s locally; a turn doing real
chart work costs about 12 s either side. Either way, a handful
issued one at a time is the difference between seconds and minutes. Batching pays about the same in
both: the connector serves concurrent calls — about **4× faster than serially in both
environments** — and admits about four or five
at once, so **put independent calls in one message, 4–6 at a time.** A batch's wall is
`first call + rate × (n−1)` — measured at **9.2 s + 0.75 s** per extra screenshot in a cloud session
and **11.7 s + 2.1 s** locally — and that marginal cost is the stopping rule. Those are screenshots;
batching `use_figma` never compresses its calls (one plugin context per file) and pays only by
collecting turn gaps — still worth it, and worth *more* in the cloud, where the cheap call makes the
turn 80% of the cost rather than 46%.
Reads always; writes only when they target different pages. If the Figma tools arrive deferred —
a harness setting, not an environment — load the ones you need in a single `ToolSearch`, taking the
prefix from your own session's tool list rather than assuming one; skip that where
they are already loaded. Before the first file call, `create_session` (its UUID goes as `sessionId`
on every later call) and load Figma's current `figma-use` with `get_figma_skill`, both in one message;
a render you need right after a write goes inside that write as `node.screenshot()`.
`/owid-staff:create-figma-chart` → `reference/ROUND-TRIPS.md` has the full rule and the list of what is
genuinely serial. It also says when to use subagents instead: when the time goes into the model's
own writing or research rather than into waiting for Figma, as in Step 2's two sides.

**What this skill does not decide:** colors, fonts, background, the logo, and any visual treatment
the template provides. Those are applied in Figma. The ETL step owns the *data*, the *structure*
(which text slots exist, in what order), the *proportions*, and the *axis conventions*. Setting a
cream background or a serif title in matplotlib is work that will be thrown away.

## The project's rules

Policy, quoted from the parent issue (`owid/owid-issues#2459`). These are not this skill's inventions and are not negotiable here.

**Scope.** A refresh is either a *data update plus light visual tweaks* (the common case) or
*visual polish only* (when the data is already current).

> We should not do deep redesigns. Aim to reproduce the same visualization with the same broad
> design choices.

So the default is to rebuild the same chart, better — not to redesign it. **When the existing
design has a real defect** — an encoding that misleads, overlapping translucent fills that produce
a color meaning nothing, a caption that misstates what the data shows — a departure can be the
right call. But it then stops being a refresh, and needs naming as such: say plainly that it
exceeds the scope rule, say which defect justifies it, and get design sign-off on the departure
rather than letting it pass as polish.

**Quality bar.**

> - All numbers match the source.
> - As much as possible, make visualizations reproducible so future updates are easier (and transparent).
> - Design consistency: Marwa should sign off on every new static viz.
> - Mobile: discuss with Marwa whether a mobile version is feasible; otherwise, make the desktop
>   version as readable as possible on mobile.

The second line is why this skill exists: an `viz://static` step *is* the reproducibility
requirement, met. The third is not optional — @mrwbkrm signs off on every new viz, and on a refresh that
changes the design (one that exceeds the scope rule). A data refresh that keeps the published design,
with light tweaks only, needs no design review: say so in one line in the report and the PR. The fourth means
every viz is proposed as a **desktop + mobile pair**, unless the chart would not survive at 540 wide,
which you then say, with why; the rule, the shape read and the one late offer are
`/owid-staff:create-figma-chart` → `reference/MOBILE-VERSION.md`.

**Pace.** Work in progress stays at roughly one or two open child issues. Don't start a new
refresh to avoid finishing one.

## Author credit

The license line carries the credit, and who appears on it depends on how much changed:

| What changed | Credit |
|---|---|
| Data updated, design broadly preserved | **the original author, and whoever is doing the refresh** |
| Design changed considerably | **whoever is doing the refresh, alone** |

**"Whoever is doing the refresh" is the person running this skill — not a fixed name.** Resolve it
from `git config user.name` and confirm it at the Step 3 checkpoint, following the repo convention
of crediting the human directing the work and asking when it is ambiguous. Never carry a name over
from a previous run of this skill, or from the `AUTHOR` constant of another step you copied from.

The original author is not always recorded anywhere obvious; `static_viz_popular.csv` carries
`viz_authors` / `viz_authors_source`, and the old image's own footer usually states it. When the
call between the two rows is genuinely close, ask — it is someone's credit.

This is also a useful test of whether the scope rule above has been crossed. If the honest credit
drops the original author, the design changed considerably, and that is the case needing the
sign-off conversation rather than a quiet ship.

## Inputs

Any one of:

- **An old static viz** — the image, its filename, or the page it appears on.
- **An indicator** — a catalogPath, or a description of one.
- **A grapher chart** — live URL, staging URL, admin edit URL, bare slug, or chart id.
- **Just a description** of the chart wanted, plus a source.
- **A data file** — CSV, Excel or parquet, usually for a **sketch** of a new viz: see Sketch mode below.
- **"Sketch", "draft", "brainstorm" or "prototype" plus an indicator or chart** — pull its data to a
  CSV first, then Sketch mode.

Optionally: the article or topic page the viz belongs to, and a reference page in the Charts file
to work like (`/owid-staff:create-figma-chart` has a whole mode for that).

## Sketch mode — a data file in, no ETL until the visuals settle

**Settle the mode first, from the words, before Step 1 and before any branch:** "sketch / draft /
brainstorm / prototype" is a sketch; "full flow" or "full build" is the full flow (Steps 1–9);
"finalize" on a sketch that already exists skips the question and goes straight to §7 of
[reference/SKETCHING.md](reference/SKETCHING.md), which asks its own: both halves of finalizing,
the ETL steps only, or the Figma checks only. Any other ask — an old viz, an indicator, a chart, a
bare data file — gets **one question**: sketch first (a scratch folder, no ETL and none of the full
flow's gates while the visuals settle, only the emitted-file verifier and a look at the PNG; you
finalize when they do) or the full flow now (an ETL step in a PR, and every check before Figma).
Recommend the sketch for a new viz or a refresh that changes the design, the full flow for a refresh
that only needs the new data. A full flow from a data file starts with `/create-dataset` (Step 2). **For
a sketch, read [reference/SKETCHING.md](reference/SKETCHING.md) and follow it instead of Steps 1–4.** A
Data Insight image is not a static-viz sketch — it is sketched in that skill directly, from the grapher
chart.

## Step 1 — Resolve the input to data

Reuse the existing resolver rather than writing another one:

```bash
.venv/bin/python .claude/skills/edit-faust-metadata/scripts/resolve_target.py <reference> [--json] [--no-db]
```

It takes a live/staging/admin URL, a bare slug, a chart id, or an indicator catalogPath, reports
the chart's variables **with their catalogPaths**, and names the candidate ETL step files —
including a warning when the grapher catalogPath's version differs from what is on disk.

**In a cloud session, run it with `--no-db` first — only the DB half is unavailable.** Parse-only
mode never calls `read_sql`, so it works in a sandbox: it identifies what the reference *is*,
preserves the dimension query params, and names the candidate ETL step files for an indicator or
MDim catalogPath. Do that before reaching for anything else. What `--no-db` cannot give you is the
DB half — a bare slug stays `chart-or-mdim (needs DB)`, and the chart's variables and their
catalogPaths need MySQL.

**For that half, don't wait on staging.** A cloud sandbox has no MySQL and staging is on Tailscale,
so the DB path reports *"Staging server … is not reachable. Run `etl pr` first or wait for the
staging build to finish"* — which invites waiting for something that will never arrive here. Don't
wait, and don't run `etl pr` for it. Fall back to the read-only routes in
[cloud-sandbox.md](../../docs/cloud-sandbox.md) —
`https://ourworldindata.org/grapher/<slug>.config.json` for a published chart, public.duckdb
for `variables` and `chart_dimensions` — or ask the user to run the resolver locally and paste the
output. This is a fallback for one environment, not a replacement: use the resolver with its DB
wherever MySQL is reachable, since it does strictly more than the fallbacks do.

**From an old static viz image**, two routes, neither of which the popularity CSV can do alone:

1. The grapher `static_viz` table carries a **`grapherSlug`** column. That gives a slug, and the
   slug goes through the resolver above. Note this table is **not** in the internal Datasette or public.duckdb,
   so query a staging DB or the local dev DB (see `/query-grapher-db`) — which means a
   cloud session cannot reach it either, and the slug has to come from the user.
2. `ai/static_viz_popularity/static_viz_popular.csv` gives rank, the pages it appears on, views,
   authors and tags — useful context, but it has **no slug or indicator column**, so it cannot
   reach the data by itself.

If neither resolves it, ask. Guessing which dataset an old hand-drawn image was built from is how
you rebuild the wrong chart.

The project tracks which viz is claimed, parked or already done in a shared tracker — the
**Tracker** column of the [static viz popularity report](https://claude.ai/code/artifact/03d7947f-9c7e-450e-a81b-ee0c68509af9)
— and this skill deliberately does not read or write it — **ask instead**. If the user has not
already said where this viz stands, ask before doing any work, and give them that link so they can
check: a viz someone else is mid-way through, or one already finished, is worth an interruption
rather than a duplicate.

**Read [reference/GOTCHAS.md](reference/GOTCHAS.md) → Data before you use a single column.** Those
checks are pre-flight, not post-mortem: a column whose name means something other than what it
holds, an unasserted splice, a framing that stops holding partway through a series, and an
over-claim repeated across the metadata each render as a plausible chart with nothing to grep for.
They are how a run that raises no exception still publishes wrong numbers.

Then report what you found: which dataset, which version, and how many charts use it.

## Step 2 — Check for newer data. Always, even when it is already in ETL

Two sides, and both are needed. The ETL side tells you whether a newer *version in our catalog*
exists; only the producer side tells you whether newer *data* exists at all. **Run them as two
subagents, launched in one message**, on the session's model: they need nothing from each other,
and the producer side's web research is the slow half. Each one's brief is its paragraph below;
read both reports before routing.

**ETL side.**

```python
from etl.version_tracker import VersionTracker
df = VersionTracker().steps_df   # update_state, update_period_days, days_to_update, n_charts
```

`update_state` is one of `Unknown` / `No updates known` / `Outdated` / `Minor update possible` /
`Major update possible` / `Not yet used`. **`Outdated` means a newer version of that step already
exists in the DAG** — the viz is pointing at a stale vintage. Also read each garden dep's snapshot
`.dvc` for `date_published` and `date_accessed`, and the garden `.meta.yml` for
`update_period_days`.

Be clear about what this is: `days_to_update` is `step version date + update_period_days`, a
proxy. `VersionTracker`'s own docstring says so. It is DAG version arithmetic, not knowledge of
the producer's release calendar.

**Producer side — this is the part that needs the internet.** Fetch the origin's `url_main` and
search for the current release. Report what the producer publishes *now* against what the snapshot
captured.

> **Version labels prove nothing.** Producers replace the published file — and the codebook —
> without bumping a stated version and without a changelog. Compare the hosting platform's
> file-modification dates or hashes (an OSF API `date_modified`, an HTTP `Last-Modified`, a
> checksum) against the previous snapshot's `date_accessed` and md5. An unchanged version label is
> not evidence of unchanged data.

Two more traps worth carrying from `/update-dataset`:

- **`date_published` and the year inside `citation_full` never update themselves.** `etl update`
  clones the previous `.dvc` verbatim except `date_accessed`. Re-check both against the source.
- **Producer prose can lag the producer's own tables.** Trust the data over the landing page.

Then route, and **never do the ingest or update inline**:

| Finding | Action |
|---|---|
| Not in ETL at all | hand off to [`/create-dataset`](../create-dataset/SKILL.md) |
| In ETL, newer release exists upstream | hand off to [`/update-dataset`](../update-dataset/SKILL.md) |
| In ETL, `update_state` is `Outdated` | a newer ETL version exists — repoint the viz at it |
| In ETL and current | say so explicitly, and proceed |

"In ETL and current" is a real, reportable finding — say it rather than staying silent, so the
user knows the check happened.

## Step 3 — One checkpoint, before writing anything

Put the whole proposal in front of the user at once, and get an explicit go-ahead:

- the dataset and its vintage, plus what Step 2 found upstream
- what the viz shows, and how it differs from the image it replaces
- which template(s): **desktop + mobile, recommended**, each with its shape (wide or tall) and why,
  or desktop only with the reason the chart would not survive at 540 wide
- **the author credit and the license line** — the templates leave
  `Licensed under CC-BY by the author [Name of author]`. Propose the name(s) per the Author credit
  rules above, resolving the refresher from `git config user.name`, and say which of the two cases
  you think applies — that is also the moment to say out loud if the design change looks big enough
  to have crossed the scope rule. Whether CC-BY is correct cannot be inferred either: a source
  under CC BY-NC-SA is not automatically redistributable as CC-BY, so ask rather than filling the
  slot.

This mirrors `/owid-staff:create-figma-chart`'s single-checkpoint rule, for the same reason: everything after
here is expensive to redo.

## Step 4 — Write the `viz://static` step

> **Read [reference/WRITING-THE-STEP.md](reference/WRITING-THE-STEP.md) for this step.**

## Step 5 — Render, verify, and look at it

```bash
.venv/bin/etlr viz://static/<ns>/<version>/<short_name>
```

A static step only writes the PNG and SVG next to the recipe, so named by its URI it runs fully
without `--grapher` (a pattern such as `etlr population` would select it only with the flag).

**From a fresh worktree, give it its own `.venv` before rendering.** A worktree starts without one,
and borrowing the main checkout's is a trap: `etl` is installed there editable via a `.pth` holding
the *main* checkout's path, so `paths.BASE_DIR` resolves to the main checkout whatever your cwd is.
`etlr` then loads the main checkout's copy of the step and writes the PNG/SVG next to *it* — the run
reports `Finished`, your worktree's files never change, and that reads exactly like a no-op render.

```bash
make .venv                             # uv sync --frozen --all-extras --group dev; the pre-commit hook also does this
.venv/bin/etlr viz://static/...
```

Confirm before trusting a render: `.venv/bin/python -c "from etl import paths; print(paths.BASE_DIR)"`
should print the worktree, and the log's "Saved chart to" path should too. Compare output mtimes
against the step's own — an output older than the source means you are reading a stale file.

Editing the step's `.py` is enough to trigger a rebuild on its own, so you rarely need to force
anything. For the narrow case where nothing in the repo changed but you still need to re-run, use
**`--force --only`** — never `--force` alone, which would also re-run every upstream dependency.
`--only` is safe here because the deps are already on disk from the run you are repeating.

Then, in this order:

1. Run the verifier, and **always pass the data layers** (why: WRITING-THE-STEP.md → `gid=`):

   ```bash
   .venv/bin/python .claude/skills/create-static-viz/scripts/verify_static_viz.py <step-dir> \
       --template <name> --require-named-marks --expect-gid <data-layer> [--expect-gid <data-layer> ...]
   ```

   A frame laid out off its template's size on purpose (WRITING-THE-STEP.md → template size) adds
   `--size <stem>=<W>x<H>`, which checks that frame against its own size instead.
2. **Read the PNG.** The verifier cannot see a collision, a widow, or a label sitting on a curve.
   Every layout bug in [this skill's Gotchas](reference/GOTCHAS.md) was found by looking.
3. **Check every reader-facing string before the Figma handoff**:
   `.venv/bin/codespell --ignore-words=.codespell-ignore.txt <step-dir>`,
   `/check-metadata-style` and `/fact-check-dataset` against the title, subtitles, labels and note
   (the fact check's chart-texts context: its `prepare.py` takes the strings as a file). Start both
   as background agents in one message and read the PNG meanwhile.
   Each wording fix after the import costs a re-import, the colour bindings again and a full Step 8c
   pass.

## Step 6 — Iterate with the user

Show the render. When a design choice is genuinely open, **measure the options and offer the
numbers**, not adjectives — see the [panel-aspect gotcha](reference/GOTCHAS.md) under Layout for why.
An edit that changes a text undoes its Step 5 check: say so in the reply. Step 8b checks it again.

**Feedback from anyone other than the user** — a Figma comment, a Slack thread, a colleague's PR
review, a note the user relays — goes through the feedback ledger (`/owid-staff:create-figma-chart` →
`reference/FEEDBACK.md`): first a table of their suggestions with your proposal for each, confirmed
before you change anything; then the same table with ✅ done, ❌ not done and why, or ⏳ open, per
row. An accepted change made in Figma is also ported into the step
([WRITING-THE-STEP.md](reference/WRITING-THE-STEP.md) → *Porting a designer's rework*). The ticked
table goes in the PR body without Slack links or who said what internally — this repo is public.
Codex and other bot reviews stay outside the ledger: the `/babysit-pr` round in Step 9 judges and
fixes those without a confirmation step.

## Step 7 — Hand off to `/owid-staff:create-figma-chart`

**A desktop-only step: offer the mobile layout once before handing off**, with its shape, since here it is
another `LAYOUTS` key and after the handoff a second import (WRITING-THE-STEP.md → *Keep the desktop
and mobile versions paired*). Give it the local SVG path and say **full build**: this flow has already chosen it, so that skill skips
its sketch-or-full-build question. Its `figma_step.py local-svg --mode build` takes each frame's SVG in
one call, then its gate runs; a change goes into the step and in again with `reimport`. There is nothing to
export, and none of the `.metadata.json` text sourcing applies because the text is already in the
file.

The one adaptation: its Steps 7–8 look up grapher's node names (`connectors`,
`horizontal-grid-lines`, `datapoints__<Entity>`). Ours are the `gid`s from Step 4 — hand over the
naming scheme along with the file.

**On a refresh, hand over the published original too, to sit leftmost on the page.** Reviewers judge
the new chart against what readers see now, not against the step's last render. Fetch it with
`.venv/bin/python .claude/skills/create-static-viz/scripts/fetch_original_image.py <filename>`.
It reads the `images` table and saves whatever format Cloudflare serves, usually JPEG. Upload it as a raster, set it to the desktop frame's width, and give it
the layer name the script prints. It stays when old versions are cleared.

**Three of that skill's geometry rows only mean anything once the import is cropped — and then they
mean everything.** `box-alignment`, `gap` and `margins` read the chart frame's box, and an import
arrives the size of the SVG canvas, which *is* the artboard: uncropped they report left −16 / right
+16, negative insets and the canvas rectangle, every time, on a page that is correct.
`restyle_static_import.js` removes both causes — it strips matplotlib's frame-sized background patch
(which paints nothing but sets the bbox) and crops the frame to its painted ink, snapping a side that
lands within a pixel of the content column. **After that, treat those rows as live**: `box-alignment`
must be exact and `margins` must pass — a failure there is real, not this route's noise.

`gap` is the one to read rather than chase: it measures against the header frame's bottom and the
footer frame's top, which a band derived from line-box arithmetic misses by a few px, so a page
asserting a 14 px inset can read a few px above the 12–16 target. Report both numbers and
name the datum the step used — [TEMPLATES.md](TEMPLATES.md) has the measurements and which to prefer.
To make it exact rather than explained, reserve each block that opens or closes the band from its ink
(WRITING-THE-STEP.md → Anchor and baseline). The crop takes a text node's top and bottom from its ink
too, so the frame's box then is the ink.

**On a refresh whose geometry changed, `reimport` sets the job's `inheritStyles: true`.** The script then
binds every colour to the style the existing frame bound it to, renamed and new nodes included, and
refuses any colour the old frame never used. No hand-kept table of style ids is needed in the step's
docstring. A step whose docstring gives its own repaint recipe follows that recipe instead.

**Use grapher's OWN names for the data layers wherever the shape matches, because that skill's Step 8c
checks key off them and skip when they are absent.** On a correct frame drawn by a local generator
without those names, **most rows skip for want of a name** — `series-weight`, `furniture-weight`,
`polylines`, `label-contrast-on-background`, `colour-vision` and `grayscale-seams` — and the palette
reads the chart as a **single-colour** palette of the panel fill, never seeing the series colour.
Nothing fails and nothing is silently passed — each row names what it could not find — but the
coverage behind "no mechanical row failed" is far thinner than the same sentence on a grapher import. So emit `gid="line__<Entity>"` for a series line,
`label__<Entity>` for a direct label, and `horizontal-grid-lines` for the gridline group, rather than
inventing a scheme. These are **prefixes**, load-bearing as such — see [GOTCHAS.md](reference/GOTCHAS.md). Renaming in Figma afterwards works but does not survive a re-import; the `gid`
does.

Note what a `gid` actually produces: matplotlib writes `<g id="label__Ghana"><text/></g>`, so Figma
imports a GROUP named `label__Ghana` holding a TEXT named `Ghana` — the name lands on the wrapper,
never on the painted node, and a series arrives with Figma's own "Clip path group" wrappers between
the named group and the vector. That is fine and expected; `/owid-staff:create-figma-chart`'s rows resolve
through the naming ancestor. Set the `gid` on the artist and don't try to name the glyph itself.

## Step 8 — Record the Figma handoff in the step's docstring

Once the Figma page exists, write the handoff back into the step's module docstring. **The bar is that a
later session can redo the whole thing from this file alone** — a different person, months on, with none
of this conversation and no memory of the run. Not notes on what was done: a recipe.

That bar is the point of the step. Everything about the handoff lives in one of two places — this file,
or a session transcript that vanishes. Whatever is only in the transcript gets re-derived by trial and
error at the next data update, which is how the numbers drift and how a deliberate design decision
quietly becomes an accident. So write it down even when it feels obvious today.

Record, concretely:

- **Where.** File name *and* key, the page name and where it sits in the page order, each frame's name,
  and the template node id and size it was cloned from. Names, not just a link: a `node-id` is stable
  but says nothing about what to reproduce.
- **The import mechanics that are not obvious.** How the SVG gets in (`upload_assets` + POST, never
  `createNodeFromSvg`), that the wrapper frame is binned and why, and **the scale factor with its
  derivation** — plus its self-correcting form, so a reader can check the number rather than trust it.
- **Every text slot**: what fills it and which parts are bold. A table, because setting `characters`
  flattens the mixed weights the templates ship.
- **Any position that is derived** rather than taken from the template's fixed y, with the arithmetic.
- **Every color**, as its library style *name and key*, plus how anything derived from it (band tints)
  is computed. A hex alone is unreproducible — nobody can tell whether it came from the palette.
- **The in-plot restyle**: each type rank with its size and weight, and the anchor rule per label family.
- **The fit**, and whether a rescale is wanted (usually not, and why not).
- **The audit numbers to expect**, so the next run can tell success from a near-miss.

Two things that belong here and are easy to leave out. The **order** operations must run in where one
depends on another settling — widths settle on the next call; a coordinate patch after a fit uses anchors
the fit has already invalidated. And any **deviation accepted on purpose** — an off-ladder size, a
grayscale seam that does not gate — with its reason, so a later audit reads it as a decision rather than
a defect.

Write it in the imperative, as the step's own reference. If you catch yourself writing "we changed X",
rewrite it as "set X to Y, because Z": the reader wants to reproduce the state, not the history.

**A designer's rework of the frame goes back into the step, not only into the frame**, or the next
re-import undoes it: [reference/WRITING-THE-STEP.md](reference/WRITING-THE-STEP.md) → *Porting a
designer's rework* has the round trip.

## Step 8b — Finalize: check the final texts again

> **Read [reference/FINALIZING.md](reference/FINALIZING.md) for this step.**

When the user says the chart is done, and before every review request. `scripts/chart_texts.py <step>.py`
lists the texts no check has seen since they changed, on every frame. Ask for no review while it lists one.

## Step 9 — PR and the review chain

The branch, worktree and draft PR already exist from Step 4. **Let the pre-commit hook run `make check`
when you commit** — the step is ordinary ETL code and has to be formatted, linted and typechecked like
any other. Then
commit the step plus its committed PNG/SVG, push, and fill in the PR body — whose **first line is the
attribution blockquote**, `> _Written by Claude <model name> — @<handle> at the wheel._`, because the
body goes out under a human's identity. It is required on every comment you post to the PR afterwards
too, replies to the review included. Then [`/babysit-pr`](../babysit-pr/SKILL.md) for the Codex
round. **Brief the babysitter with the deliberate decisions** (see the [babysitter gotcha](reference/GOTCHAS.md) under Workflow).

The code review is only the first of several. The project defines the rest, and they are people,
not checks — from `#2459`'s workflow, with the parts this skill touches in bold:

1. **Check for new data and identify where the image is used** — Steps 1–2 here, plus a
   [`/find-chart-references`](../find-chart-references/SKILL.md) sweep for every page that renders
   it. Static viz is classified `embed`, so **a URL redirect does not fix it**; each surface is a
   manual swap.
2. **Find dependencies** — other charts on the same page, or other charts on the same data, that
   would now disagree with the refreshed one.
3. **Consult the author** — required when the image sits on an *article*. Topic pages are
   evergreen: update directly, and update the surrounding text. For an article, whether to publish
   an updated version at all is the author's call.
4. Child issue opened (Bertha).
5. **Pull the data, rebuild, import to Figma** — Steps 4–7 here.
6. Review as needed (Bertha) → **design review with @mrwbkrm, mandatory for a new viz or a changed
   design** (a same-design refresh skips it: quality bar) → final edits →
   final review with @edomt. Each round's feedback goes through the Step 6 ledger. Ask for every
   round, the final one included, with the before-and-after comment template in
   [reference/PUBLISHING.md](reference/PUBLISHING.md) → *Ask for each review with the same template*,
   and publish nothing before the final reviewer approves in a reply.
7. **Upload the refreshed image under a new filename** and repoint the references. The API rejects
   a duplicate name, and the old file must stay reachable for anything still pointing at it.
   **Register it as a static viz** (`/admin/static-viz/`) and swap each `{.image}` block for a
   `{.static-viz}` one, so readers get its description and data link:
   [reference/PUBLISHING.md](reference/PUBLISHING.md) has the export, the fields and the swap.
8. Accompanying text edited (Bertha and the author). **Read the prose beside each placement against
   the new frames** ([reference/PUBLISHING.md](reference/PUBLISHING.md) → *Check the text around
   it*) and hand the author each sentence that no longer matches, with a proposed rewrite.
9. **Announce it in #data-updates-comms** once it is live: the dataset update's form when the data
   changed, a short before-and-after message when it did not
   ([reference/PUBLISHING.md](reference/PUBLISHING.md) → *Announce it*).

Report which of these are done and which are outstanding, and whether the viz has its mobile frame
(built, declined, or not worth it and why) — the surrounding prose in particular
tends to be forgotten, and a corrected chart under an uncorrected caption is worse than neither.

Finally, **remind the user to set the viz's status in the tracker themselves.** Give them the
[report link](https://claude.ai/code/artifact/03d7947f-9c7e-450e-a81b-ee0c68509af9)
and the PR link, and tell them to find the viz's row and, in its **Tracker** column, pick a status
(Propose, Tackle, On the bench, Blocked, Done) and add a comment with the PR link and where the
refresh stands. The column reads and writes through the viewer's own Notion connector, so the
first edit asks them to connect Notion in claude.ai. Skip the reminder when the user is this
skill's `metadata.owner`, who keeps the tracker current through their own flow. This skill never
reads or writes the tracker — it is a shared team database, the person running the refresh knows
the state of their own queue, and a status is a claim about human intent that an automated flow
should not be making.

Last, when `lessons.md`, or the Figma run's, holds a lesson that would change a future run, say so in one sentence with
its link and offer once to add it to the skill it is about. Don't edit the skill without a yes.
