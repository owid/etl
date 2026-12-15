# Step 7: the audits after the indicator upgrade

Done when: checklist items `[7-years]`, `[7-entities]`, `[7-prose]`, `[7-images]` are closed with evidence (`scripts/progress.py check <short_name>`).

## 7) Audits after the indicator upgrade

- **All three step-7 audits below share one surface sweep.** `find-chart-references` enumerates every surface carrying the dataset's indicators (charts, MDim views, explorer views, narrative charts, article links/embeds, data insights, static viz, key-chart slots) and classifies each reference as `embed` / `render` / `link`. The `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py staging <short_name> verify` stage runs it once (`--dataset-id <new grapher dataset id> --transitive --json <out> --gaps-json <gaps>`, into `references.json` and `reference_gaps.json` in the workbench, and prints the commands of the two audits' scripts, `check-hardcoded-years/scripts/audit_pins.py` and `check-empty-entities/scripts/audit_entities.py`, which read that file) and let all three audits read that list, instead of each re-deriving its own joins. The second file is the sweep's own list of what it could not see (also printed as `COVERAGE GAP:` lines); an empty result on any of those surfaces means *unknown*, not *nothing references it*, so every audit's outcome names them. It is also the tool to reach for outside these audits, whenever the question is "what would this change touch".
- **Hardcoded-time-bounds audit (run the skill after all remaps).** A chart pinned to `maxTime: <old year>` keeps opening at the old year after the update ships — the new data is on the indicator but invisible by default, and its edit history shows a human bumping the pin every cycle. Run the **`check-hardcoded-years` skill** in dataset mode: it sweeps the same surfaces as the empty-entity audit (charts, map tabs, MDim views, explorer views, narrative charts, article `time=` embeds/links) for numeric `minTime`/`maxTime`/`timelineMinTime`/`timelineMaxTime`/`map.time` pins and grades each against the new indicators' latest time (metadata fetches share the empty-entity audit's cache when both run). It's cheap enough to run unconditionally. A pin **below** the new max = the update is invisible on that surface — propose setting it to `"latest"` before merge, with user sign-off (reader-facing default-view change): charts get fixed on staging so the edit rides Chart Diff, MDim/explorer pins get fixed in their ETL YAMLs + export re-run, article pins go to content follow-up. A pin **equal to** the new max goes stale next cycle — propose the same fix now. A pin the audit grades 🟡 partial sits at the last period every indicator of the chart reaches, while some go further: it is usually the guard of the tip below, so check each series' latest time and leave a guard in place. Deliberate pins (year in title/subtitle/slug, narrative charts, single-year comparisons) are listed, not fixed — they're coupled to FAUST text.
- **Referencing-prose audit (run after all remaps).** The other two audits check whether a
  surface still *renders* correctly. This one checks whether the words around it are still *true*. Our own
  metadata prose is covered separately (see the "Grep metadata prose for numbers carried from the old
  release" guardrail); this is about **published content that cites the dataset** — article paragraphs,
  data-insight bodies, and above all **titles**, which carry the most-read numbers and are the easiest to
  forget.
  **Take the surface list from `find_references.py --json` (the sweep above), never from a hand-rolled
  `posts_gdocs_links` join.** Two of the surfaces that matter most don't appear in that table at all: a data
  insight holds its chart in front matter (`content->>'$."grapher-url"'`), and a featured metric lives in
  `featured_metrics`. A join on `posts_gdocs_links` undercounts, and what it silently drops can be the
  data insight whose title carries the headline number. The script is
  the right source, not an exhaustive one: two of the coverage gaps it reports (see the sweep above) bite
  this audit in particular — a chart nested inside an
  article layout container may leave no `posts_gdocs_links` row, and a data insight that records its chart
  anywhere other than `grapher-url` (or its narrative chart anywhere other than `narrative-chart`) is invisible. Carry those gaps into the outcome: "no stale claims" is a
  verdict on the surfaces swept, never on the site, so record it as "none in the N surfaces swept; not
  swept: …". When a surface you know cites the dataset is missing from the list (an article the content
  team named, a post the chart's own page links to), read it by hand and say so. For each
  gdoc-backed row, fetch the doc by the row's `surface_id` (the Google Doc id) and read **both**
  `posts_gdocs.markdown` (the body) **and** `posts_gdocs.content->>'$.title'` — the title is stored in the
  content JSON, not in `markdown`, so a body-only read misses the headline, and a body can be correctly
  hedged while the title states the bare multiple — and the title is what readers see in feeds and social
  cards. `markdown` also leaves out the text of callouts, chart stories and prominent links to other
  documents: read those blocks in `content`. Read each document **in full**: a scan for sentences with
  numbers misses claims without digits.
  Then check every claim against the new data and the new chart configs:
  - **numbers**, re-derived from the new data;
  - **claims without numbers**: trends ("has doubled", "declined, then increased"), comparisons ("more women
    than men"), rankings, which countries a chart covers, what the source does ("harmonized data"), and what a
    chart lets readers do ("you can only choose one country");
  - **embed and link parameters** (`country=`, `time=`, `tab=`, `stackMode=`): each must still make sense on
    the chart as it now is. A chart that changes type or coverage in this update (a line chart turned into a
    single-year bar, a series gone) can turn a valid parameter into a near-empty view. For an embed or link
    with no `time=`, or with `latest`, name the period it now opens on, and read the sentence around it
    against that period: text written for one year next to a chart that opens on another is a finding.
  The distinction that decides whether there is anything to do:
  - **Time-bounded claims survive appended periods — but not revisions of the periods they name.** "In
    early 2023 it was around $4 billion; by late 2025 it had grown to $62 billion" is untouched by a new
    quarter, because it names the quarters it compares. It is *not* untouched by a revision: if this update
    changed the value or the date of a named period (a restatement, a corrected label, a moved period
    date), recompute it like any other claim. The exemption is for append-only updates; check
    the diff for touched periods before granting it.
  - **Unbounded or "latest-implied" claims do.** "has grown 1,300-fold", "now accounts for over 90%",
    "the biggest single segment" all silently re-point at whatever the newest data is. Recompute each one.
  - **A figure in constant prices moves with the price base alone.** When the update changes the base year,
    every such amount in the text changes without anything having happened: report those as a re-basing, with
    the old and new base, apart from the claims the new data makes false.
  Say for each finding whether this update causes it or it was already wrong on production: only the first
  kind waits on this PR. A draft gets the same read; say that it is a draft, since its author is still
  editing it.
  **Narrative charts carry claims of their own, and they go stale on staging, not later.** A narrative
  chart's pinned `title`/`subtitle` often restates the post's headline ("…has grown 5-fold since late
  2022"), but unlike a static image it renders live data: with `maxTime: "latest"` it draws the new months
  under the old claim the moment the remap lands. Read its merged config
  (`AdminAPI.get_narrative_chart(id)["configFull"]`) and recompute any claim in it. The fix belongs in this
  PR, with sign-off since it's reader-facing: either retitle it to the new figure, or pin its `maxTime` to
  the period the claim describes so it stays a dated snapshot. Decide one or the other, never both. Route a
  retitle through `/edit-faust-metadata` (it owns narrative-chart text and its blast radius); a `maxTime`
  pin goes straight to staging. When the parent is a chart, either edit reaches production with it once
  the parent's Chart Diff is approved. Chart-sync only carries narrative children of synced *charts*, so a
  narrative chart parented to an MDim view (`parentMultiDimXChartConfigId`) never syncs: make the same
  edit on production in the admin after merge, and keep it in the PR's open items until it's done. The
  data insight that embeds it is still the author's call.
  **A static image changes the remedy, not the finding — and the sweep's `kind` cannot tell you which you
  have.** `kind=embed` means the surface *holds* the chart by slug (a data insight's front-matter
  `grapher-url`, an announcement's `cta` button); it says nothing about what the reader sees, and both of
  those can sit above a static picture. Read the doc body instead — `posts_gdocs.content->'$.body[*].type'`:
  an `image` block is a static picture, a `chart` block is a live grapher that picks new data up on its own.
  Where the picture is static, prose and image must agree — editing one sentence desyncs them and is worse
  than leaving both consistent-but-dated — so the honest options are "refresh image and text together" (a
  separate static-viz job) or "leave it, and record why". Say which you are recommending. Featured metrics
  and key-chart slots carry no prose, so they can't go stale this way; list them only so the surface count
  is honest.
  Route findings to content follow-up with the recomputed number attached, and **never edit published prose
  yourself** — it is reader-facing copy owned by whoever wrote it. Record the outcome (fixed / deliberately
  left, with the reason) in the PR's open items, so the next updater doesn't re-flag it — and say whether the
  update was append-only or revised named periods, since that decides whether bounded claims were in scope.
  The PR body alone doesn't tell the user: list each unsettled finding in your reply as waiting on their
  decision, with the current and proposed text, and repeat it in every report until they settle it.
  **Link every finding, so content can act on it without searching.** For each claim give the live page,
  the Google Doc (`https://docs.google.com/document/d/<surface_id>/edit`), a scroll-to-text link that lands
  on the sentence itself (`<live url>#:~:text=<url-encoded claim>`), and the chart whose numbers it cites. A
  table of quotes and recomputed numbers without links sends the reader back to search for every row. The
  sweep's `--markdown` report already builds the doc and scroll-to-text links; carry them into your own table
  rather than dropping them. The same applies to every other reference list you hand to a person — empty
  entities, hardcoded years, Codex follow-ups: name the surface *and* link it.
- **Static images built from the dataset.** A static image placed in a post keeps showing the old data. Run `scripts/find_static_images.py` on the new grapher dataset to list the ones on posts carrying the dataset's topic tags (data insights and /latest posts excluded; it searches by the dataset's own source names, and names the shared inputs such as population that it left out), offer to refresh each, and propose a pipeline for the ones the user wants refreshed: [reference/static-images.md](static-images.md).
- **Empty-entity audit (run it in the background after the indicator upgrade).** An upgrade can leave a view pinned to entities that have no data in the new indicators — it renders with those series missing (or empty) and no error anywhere. The **`check-empty-entities` skill** audits charts (entity selections + map `columnSlug`), MDim views, explorer views, narrative charts, and published-gdoc `country=` references, and grades every finding against production. Its automated pass always covers every surface; on widely charted datasets, scale only the follow-up (start with changed data, most-viewed charts, and views most likely to break) and report unchecked surfaces as coverage gaps. When it runs: a pinned entity that had data on production and lost it on staging is a **regression from this update — fix it before merge** (remap the view or restore the entities); a gap identical on production is pre-existing — it still needs fixing (chart-config edit or content follow-up on the gdoc), just not necessarily in this PR, so list it in the PR body with a planned fix.

## Guardrails and tips

- **Partial-year preliminary releases: sweep per-series max years and guard single-time views.** When a producer's preliminary release adds a new year to only *some* series, check each charted indicator's latest year rather than the dataset's (`metadata.json` → `dimensions.years`). Stacked **time-series** charts self-protect — grapher drops a time point whose stack is incomplete — but a **single-time discrete view** (`minTime: "latest"` + StackedDiscreteBar) happily renders the partial year, and `display.tolerance` backfills the missing series with *prior-year* values, so the bar looks complete while silently mixing vintages (for shares, mixing denominators). Never conclude "the chart has all the data" from the render — check the series' own max years. Guard such views with **`timelineMaxTime: <last complete year>`**, not `maxTime` (a `maxTime` pin only moves the default; the slider still reaches the bad year), and remove the clamp at the detailed release.
