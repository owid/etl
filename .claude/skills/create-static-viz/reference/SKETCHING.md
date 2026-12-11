# Sketch mode — a data file in, no ETL until the visuals settle

> Read when the ask says "sketch", "draft", "brainstorm" or "prototype" a static viz, or the person
> picked the sketch when asked. Part of [`/create-static-viz`](../SKILL.md); the spine has the step order this replaces.
> Lessons from a sketch run are folded in like any other run's — here when they are about sketching,
> into the step's reference file when they generalize.

A sketch is a `viz://static` step in everything but its home: the same constants-on-top, `run()`,
helpers-below shape, the same `LAYOUTS` registry, the same `export_frame` per frame — rendered from a
file next to it instead of a catalog dataset, in a gitignored `ai/static-viz-sketches/<slug>/`
directory. `SketchPaths(__file__)`
(`etl/viz/static.py`) stands in for `PathFinder(__file__)`, which refuses any file outside `etl/steps`.
The point is to settle the *visuals* — in matplotlib and then in Figma — before deciding the ETL
structure; finalizing (§7) is a two-line edit because the shape never changed.

**A Data Insight image is not a static-viz sketch.** DIs are sketched in `/owid-staff:create-figma-chart`'s
own sketch mode, straight from the grapher chart (occasionally a local SVG), onto `DI_Template`. This
file covers the four static templates only.

## Entering the mode

The words decide: "sketch / draft / brainstorm / prototype" is a sketch — from a CSV, Excel or parquet
file as given, or from `<indicator or chart>` after a data pull (§0); "full flow" or "full build" is the
full flow. **Any other ask gets one question first** (the spine's Sketch mode section), in plain words,
with a recommendation:

> *"Sketch first, or the full flow? A sketch renders the chart in a scratch folder and puts it into the
> Figma template quickly, with no ETL steps and only a quick check that the file imports cleanly, so we
> can iterate on the design; when it settles, say **finalize** and I create the ETL steps and run every
> check — or only one of those two halves, if you'd rather; I'll ask then. The full flow creates the ETL step in a pull request now and runs the checks before the chart
> reaches Figma. Since the design isn't settled yet, I'd sketch."*

Once it is a sketch, say so in one line, with what it skips:

> *"Sketching this from `<file>` in `ai/static-viz-sketches/<slug>/` — no branch, PR, DAG entry or
> newer-data check until the visuals settle; finalizing's ETL half runs all of them."*

The same message offers the mobile version, once: *"I'll sketch the desktop version first. Do you
want a mobile one too? I'd recommend it, since the desktop image is too small to read on a phone;
I'd build it once the desktop is settled."* Either way the scaffold takes the desktop template only,
and the answer goes in `sketch.py`'s docstring (`/owid-staff:create-figma-chart` →
`reference/MOBILE-VERSION.md` → *In sketch mode*).

A full-flow answer means the spine's Steps 1–9: data not in ETL goes to `/create-dataset` first, as
Step 2 says.

**Skipped, and said aloud every time:** the branch and worktree, the draft PR, the DAG entry, Step 1's
tracker question, Step 2's newer-data check (ETL and producer side), Step 8's docstring write-back
(the sketch keeps its own record instead, §5), and Step 9's review chain. **Not skipped:** the emitted-file
verifier and reading the PNG — both are seconds, and both are what makes the SVG importable and the
render honest.

## 0 — When the input is an indicator or a chart: pull the data first

One-off, into the sketch dir, and record where it came from in the sketch's docstring (the
`Provenance` line), so finalizing knows which dataset to point the step at. The scaffold accepts a
`--data` file that already sits in `ai/static-viz-sketches/<slug>/` and leaves it in place — an existing
directory is not an existing sketch; only an existing `sketch.py` asks for `--force`:

```python
from pathlib import Path
from etl.http import session   # a grapher chart's data; the shared session tags the traffic as ETL's
r = session.get("https://ourworldindata.org/grapher/<slug>.csv?v=1&csvType=full&useColumnShortNames=true")
r.raise_for_status()
Path("data.csv").write_bytes(r.content)   # every entity, whatever the URL's country=/time= say; filter in the sketch
```

```python
from owid.catalog import find   # an indicator by catalogPath
find(table="<table>", namespace="<ns>", version="<version>").load().reset_index().to_csv("data.csv", index=False)
```

## 1 — Scaffold

```bash
.venv/bin/python .claude/skills/create-static-viz/scripts/new_sketch.py \
    --slug <slug> --data <file> --template horizontal [--template mobile] \
    [--source "<Producer> (<year>)"] [--title "<title>"] [--author "<name>"]
```

It creates `ai/static-viz-sketches/<slug>/sketch.py` beside a copy of the data file, from a template that
already **runs**: a placeholder figure at the template's proportions, every text slot at the template's
position and size, a plot inside the band, the band outlined, the layers named. The first `--template`
is the unsuffixed frame; each further one gets the verifier's suffix (`<slug>_mobile`), so a
desktop/mobile pair is one directory. The slug follows the step rule (snake_case) because it becomes
the step's `short_name`; a slug ending in a template hint (`_mobile`, `_square`, …) is refused.

Keep the old chart you are refreshing under a name of its own (`old_<name>.png`). The frames are written
as `<slug>.svg/.png`, so if the directory already holds one of those names the scaffold refuses rather
than hand you a render command that would overwrite it — `--force` takes the names knowingly. The same
rule covers the data file: re-passing the copy that is already there (§0) is nothing to do, but a
*different* file under that name is refused. The scaffold owns a name only once it has written a sketch
here; nothing else in the directory is ever touched.

What the scaffold carries, and why (each line is a `# FINALIZE` marker `finalize_sketch.py` looks for):

| Line | Now | On finalizing |
|---|---|---|
| `paths = SketchPaths(__file__)` | writes next to the sketch | `paths = PathFinder(__file__)` — the script swaps it |
| `load_data()` reads `DATA_FILE` as a `Table(..., underscore=True)` | garden-style column names from day one | `paths.load_dataset(...).read(...)` — you swap it |
| `SOURCE = "<Producer> (<year>)"`, read once in `run()` as `source = SOURCE` | a CSV carries no origins | `source = source_citation(tb[...])` in `run()`, after `load_data()` — you swap it, then delete the constant |
| `LAYOUTS`, font stacks, grapher greys, `BAND_INSET` | transcribed from TEMPLATES.md and WRITING-THE-STEP.md | unchanged; re-verify the band against the live template (TEMPLATES.md's own rule) |

**The band is the chart's size; the frame keeps its template's.** In each `LAYOUTS` entry, `margin`
sets the chart's width (the template's width less a margin on each side) and `chart_top_y` /
`chart_bottom_y`, less `BAND_INSET` at each end, set its height. A render size the Figma hand-off
reports (§5) goes there and nowhere else, and when the docstring's `Figma handoff` already records a
`Render size` for a frame, lay that frame out at it from the first render.

Then write `build()`. Everything in [WRITING-THE-STEP.md](WRITING-THE-STEP.md) about the handoff
contract, grapher's axis treatment, `gid` naming and text measurement applies to a sketch exactly as to
a step — the file *is* the step. Read [GOTCHAS.md](GOTCHAS.md) → Data before using a column: a CSV
downloaded by hand has every trap a snapshot has, and no `.dvc` to say so.

## 2 — Render

```bash
.venv/bin/python ai/static-viz-sketches/<slug>/sketch.py
```

Plain Python, not `etlr` — there is no step to run. From a fresh worktree the `.venv` trap in the
spine's Step 5 applies just the same: confirm `from etl import paths; paths.BASE_DIR` is the checkout you
are in, or the sketch imports another checkout's `etl.viz.static`.

## 3 — Verify, and read the PNG

```bash
.venv/bin/python .claude/skills/create-static-viz/scripts/verify_static_viz.py ai/static-viz-sketches/<slug>/<frame> \
    --template <that frame's template> --expect-gid <data layer> [--expect-gid ...]
```

One **frame stem** per run — `<slug>`, `<slug>_mobile`, … — which is what `new_sketch.py` prints. Not the
directory: the verifier checks every SVG it is handed, and a sketch directory legitimately holds images
that are not this sketch's — the old chart you are refreshing, a reference export — which would fail on
gids, a missing sibling PNG or the frame ratio.

The scaffold passes with `--expect-gid line__placeholder`; once `build()` is real, pass the real data
layers (`line__<Entity>`, `label__<Entity>`, …). Then **read the PNG**, as in the spine's Step 5.

## 4 — Iterate, and try variants cheaply

A variant is another `LAYOUTS` key — a second template, a different band inset, a different label
placement — so several proportions render from one `build()` in one run. Data variants (a different
entity set, a different window) are a change to `load_data()` or a filter above `build()`. Keep the
spine's Step 6 rule: when a choice is open, measure the options and offer the numbers.

**The mobile frame is not a variant to try early.** It is added once the desktop is settled (§6), as a
`LAYOUTS` entry of its own (WRITING-THE-STEP.md → *Keep the desktop and mobile versions paired*).

## 5 — Hand off to the Figma skill's sketch mode

Give `/owid-staff:create-figma-chart` each frame's SVG and PNG and say **sketch**. It runs them through
its driver's `local-svg` stage (`scripts/figma_step.py local-svg`; the flags and their order are in its
`reference/SKETCH-AND-FINALIZE.md` §2.6), which clones the matching static template, fills the
template's slots from the texts the SVG carries, takes the chart in and fits it to the band, and
delivers a frame link (§2.7 there) — no checkpoint, no labeling proposals, no verification gate. Each
SVG is a run of its own, on its own page, so a desktop/mobile pair is two. Hand over, with the files,
what the stage cannot read off them:

- the template each SVG targets, and the creator and slug for the page;
- **the data's last year**, which the stage takes as `--last-year` to check that the time axis closes
  on it (WRITING-THE-STEP.md → A time axis ends at the data's last year);
- the `gid` scheme, as the spine's Step 7 says.

The page and frame carry that skill's sketch marker (`… [sketch]`, `<slug>--sketch`), so nothing on the
page reads as finished.

**Render at the frame's size when the hand-off reports one.** A chart of another shape than the band
comes back with the size it should have been drawn at, `W×H px`: in the stage's warning, and as a
`Render size` line in the record below. It is delivered as it is, with the band left short. Set
`TITLE` and `SUBTITLE` to the frame's own texts, since they set the header the band hangs from, and
lay the frame's `LAYOUTS` entry out at that size (§1): `W` is the template's width less `2 × margin`,
and `chart_bottom_y − chart_top_y − 2 × BAND_INSET` is `H`, with the chart's ink filling it. Then
re-render (§2), re-verify (§3), and run the `reimport --frame <name> --svg <new SVG>` the stage
printed. A retitle that changes the header's height changes the size, and the next import reports the
new one.

**Write the handoff into `sketch.py`'s docstring.** The stage writes the record to `figma_handoff.md`
in its run directory and completes it from the sketch call's result (its `--result` step): file key,
page name, each frame's name and node id, the template it was cloned from, the deep links, and any
`Render size`. Paste it into the `Figma handoff` section the scaffold left empty. This is the spine's
Step 8, done early: the sketch is the file that becomes the step, so the record travels with it, and
the frame name is the durable join.

## 6 — Iterate across both sides

Two kinds of change, two homes:

- **Data, geometry, proportions** — `sketch.py`. Re-render (§2) at the frame's recorded `Render size`
  if the docstring has one (§5), re-verify (§3), then replace the frame's `chart` group: the Figma
  skill's `reimport --frame <name> --svg <new SVG>` stage takes the new SVG into the same frame and
  refits it. **Ask first if the person has edited inside the chart in Figma** — a re-import replaces
  their work.
- **Type, palette, labels, annotations, finish** — Figma, by the person directly or by asking. That
  skill owns them; nothing here should try to reproduce them in matplotlib.

Nothing in this loop runs a gate. **Every reply in it ends by offering the next step in plain words**,
because the person may not know either exists — and **the first time, say what the steps are**:

> *"This is still a sketch: the chart lives in a scratch folder, nothing has been checked, and the
> data is not in ETL — so nobody else can rebuild this chart and it will not follow the data when the
> source updates. When the visuals are settled, say **finalize**. Finalizing has two halves, and I'll
> ask whether you want both or one. **The ETL steps:** the data gets steps of its own, so the chart
> re-renders whenever the data updates and anyone can see where its numbers came from; I also check
> whether the source has published anything newer, and verify the numbers, the source line and every
> piece of text against the data and our style guide. **The Figma checks:** type, layout, colours,
> lines and annotations, and that the frame still matches its template. With both done, the frame is
> renamed for the website."*

After that, one line is enough — *"Still a sketch and not in ETL: say finalize when you're happy with
it."* — but never none. **When they sound done** ("looks good", "that's it", "ship it"), don't wait
to be asked: propose finalizing now, and on a yes ask §7's question.

**The mobile version, while the sketch has a desktop frame only** (`reference/MOBILE-VERSION.md`
in the Figma skill has the shape and verdict read):

- **At the first delivery**, read the desktop SVG for what would keep it from carrying to a phone. If
  it would carry easily, say nothing; otherwise one sentence, no question, with the shape it would
  need, while the desktop design can still take it into account.
- **When the desktop sounds done and the person asked for mobile at the start**, the done message
  says *"Are you done with the desktop version? If so, I'll draw the mobile one from it."* On a yes,
  add its `LAYOUTS` entry, render `<slug>_mobile`, verify it, and hand it to the Figma skill's sketch
  mode as its own page (§5); iterate on it, then propose finalizing, which covers both.
- **When they did not ask for it**, the propose-finalizing message offers it once, beside §7's
  question: a mobile version first, or finalize with desktop only. A decline goes in the docstring
  and is not asked again.
- **When the chart would not survive at 540 wide**, even on the 540×824 template, say why in one
  sentence and finalize with desktop only, even if mobile was asked for at the start. If the data is not in ETL at
all, say that the ETL half begins by adding the dataset (§7). The loop ends when they say yes.

## 7 — Finalize: ask which halves, then create the ETL step

**Ask first, unless the request already says** (a handoff from `/owid-staff:create-figma-chart`
carries the choice):

> *"Finalizing has two halves. I can do both: create the ETL steps, then run the Figma checks once,
> on the chart the steps draw. Or only the ETL steps: the frame stays a sketch, and the checks
> wait until you ask for them. Or only the Figma checks now, with the ETL steps later. Both is the
> usual choice, because checking first means checking again if the steps redraw the chart."*

- **Both:** this section, then §8 in full, ending with the Figma handoff.
- **ETL steps only:** this section and §8 without the Figma handoff; pass `--etl-only` to
  `finalize_sketch.py` below, so its closing checklist leaves the Figma checks out. The frame keeps its sketch
  names. Close by saying the checks are still to run, and that saying **finalize** on the frame in
  `/owid-staff:create-figma-chart` runs them.
- **Figma checks only:** skip this section and §8. Hand the sketch frame's link to
  `/owid-staff:create-figma-chart` with **finalize** and *Figma checks only*: its F1 runs the checks
  on the sketch as it is, keeps the sketch names, and records the result in `sketch.py`'s `Figma
  handoff` docstring. The ETL half comes later, from §7 again.

Now the ETL work, in a PR branch, per the spine's Step 4 preamble:

```bash
.venv/bin/etl pr "<title>" data --worktree --share-data   # --share-data symlinks ai/ into the worktree
```

If the data is not in ETL, `/create-dataset` first (Step 2's routing table), so there is a
`data://garden/...` step to depend on. Then, from inside that worktree:

```bash
.venv/bin/python .claude/skills/create-static-viz/scripts/finalize_sketch.py <sketch dir> \
    --step viz://static/<namespace>/<version>/<short_name> --dep data://garden/<ns>/<version>/<short> [--dep ...] [--etl-only]
```

It refuses to write on `master`/`main`, copies `sketch.py` to `etl/steps/viz/static/<ns>/<version>/<short>.py`,
swaps the `paths` line and the import, appends the DAG entry to `dag/static_viz.yml`, and prints the two
edits that need you: the loader (`paths.load_dataset(...).read(...)`, then delete `DATA_FILE`) and the
source (`source = source_citation(tb[...])` in `run()`, after the loader — `tb` exists only there, so the
swap never goes at module level; then delete the `SOURCE` constant). Without `--share-data`, pass the
sketch dir as an **absolute** path — it lives in the main checkout's `ai/`, which the worktree does not
have. `--dry-run` shows the plan from any branch.

## 8 — Then the normal flow

The step exists; everything the sketch skipped now runs, in the spine's order: **Steps 1–2** (resolve
the dependency; check for newer data on both sides — the CSV's provenance finally gets its real
answer), **Step 5** (`etlr`, the verifier with the real `--expect-gid`s, the PNG), **Step 8** (the
docstring already carries the Figma handoff — complete it with what the finalize pass changes), and
**Step 9** (the PR and the review chain). On the Figma side, unless the person chose the ETL steps
only, hand the sketch frame's link to
`/owid-staff:create-figma-chart` and say **finalize**: it reads the person's Figma edits as decisions,
proposes labels and annotations, runs the full verification gate, and renames the frame to the bare
slug. If the new step's SVG differs from the sketch's, that mode decides whether to re-import. If a
Figma-checks-only pass ran earlier, say so in the handoff: that mode decides whether its result still
stands or the checks run again.
