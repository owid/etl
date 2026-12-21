# Final QA hand-off and the gates before merging

Done when: checklist items `[approve]`, `[qa]`, `[producer-message]`, `[release-check]`, `[production]`, `[articles]`, `[lessons]` are closed with evidence (`scripts/progress.py check <short_name>`).

## Final QA hand-off — Anomalist, Chart Diff, Metadata Diff and data-diff

**Run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py handoff <short_name>`.** It runs the `--before handoff` check, and writes the four links below, owidbot's data-diff summary and the 5 most-viewed pages to `workbench/<short_name>/handoff.md`.

This is the **last step** of the pre-review work, and it comes **before the announcements** (steps 8, 9 and 9b): wait for the user's sign-off here before drafting either one. Every check that can lead to a decision is finished by now (the fact check, the audits, the Anomalist pass, the consumers of the old version), so this one message carries all the decisions, numbered, each with your recommendation; then what changed in each chart; then the links.

**While the user reviews:**
- Apply each answer uncommitted, rebuild, and report what the edit changed (`compare <short_name> garden --rebuild-new`). Don't push, re-run audits or start Codex: those run once, on the final version.
- Do the lookups that don't depend on the review: the /latest cooldown (step 9b), earlier reports and the contact for the producer message, and `producer_issues.py check`, which reads the figures in its entries again from the raw files.
- **Make this the place to compact.** Every later turn re-reads the whole conversation, and by now it is long. Before sending the hand-off, write to the workbench what isn't there yet (decisions, what background agents found), and say in the message that this is a good moment to run `/compact`. Afterwards, write decisions down as they come: a long session is also compacted without warning. The old step files are still on disk at this point (deleting them is the final commit after review sign-off; see "Removing the old version & reordering the DAG"). These pages are for the user's own judgment: hand off the four links so the user can review and click through, together with the 5 most-viewed data pages (see "The 5 most-viewed data pages" below). The Anomalist pass of step 7 has already fact-checked Anomalist's top candidates; the Wizard page is still worth the user's look, because it shows every flagged series on a chart.

- **Anomalist** — flags variables whose new values diverge from the old version beyond statistical thresholds. Catches accidental scale changes, base-year rebases that propagated the wrong way, and silent drops. Its coverage (missing or partial upgrade detectors) is settled in the Anomalist pass of step 7.
  ```
  http://staging-site-<container_branch>/etl/wizard/anomalist
  ```
- **Chart Diff** — shows side-by-side before/after thumbnails for every chart that uses an upgraded indicator. Catches visual regressions the schema-level checks miss (axis ranges, color steps, legend changes).
  ```
  http://staging-site-<container_branch>/etl/wizard/chart-diff
  ```
  An approval is tied to the chart's `updatedAt`. A later upload to staging of an indicator that carries a `presentation.grapher_config`, a metadata-only one included, re-renders every chart inheriting from it through the admin API, which bumps that timestamp: those charts drop back to pending and owidbot's `chart-diff` check fails. Batch such edits before asking for approval, and after one tell the user Chart Diff needs approving again. Uploads that don't touch an indicator `grapher_config` keep the approvals; review their text changes in Metadata Diff.
- **Metadata Diff** — the text counterpart to Chart Diff. Compares the *rendered* reader-facing texts (chart title/subtitle/footnote, `description_short`, WYSK/`description_key`) against the same baseline, across charts, MDim views and explorer views. Catches what a config diff structurally cannot: text the chart **inherits**, so a reworded `description_key` in a garden step changes dozens of charts while Chart Diff shows nothing.
  ```
  http://staging-site-<container_branch>/etl/wizard/metadata-diff
  ```
  Sections are deep-linkable — `?diff-type=blast` for the cross-surface blast radius, `?diff-type=charts` / `mdims` / `explorers` for one surface at a time. Rejections export as `metadata-rejections.md`, naming the edit, the garden `.meta.yml` it was authored in and the dataset owner; nothing here gates the merge, so an unactioned rejection is an open item. Full description in `/generate-metadata` ("Reviewing the change on staging (Metadata Diff)"). owidbot's PR comment links it too, once the `metadata-diff` service is enabled in the deploy config.
- **data-diff report** — dataset/indicator-level value comparison of the staging build against production, ranked by anomaly score (see "Silent-breakage check" for how to read it). Covers every dataset the update touched, including ones with no charts — the perspective Anomalist and Chart Diff don't have. Easiest access: the **full report** link in owidbot's data-diff PR comment. The direct URL keeps the branch name's dots and underscores and replaces only characters outside `[A-Za-z0-9._-]` (e.g. `/`) with `-` — unlike the staging subdomain, which does replace `.`/`_` (and it is not the truncated container name either):
  ```
  https://catalog.ourworldindata.org/diffs/<sanitized_branch>/data-diff.html
  ```

**With the Chart Diff link, say what changed in each chart (item `[approve]`).** The `handoff` stage runs `STAGING=<branch> .venv/bin/etl approve --report workbench/<short_name>/chart_changes.md`, which approves nothing. It compares every chart left to review, live against staging, over all its entities and times, plus its text and settings. The table is in the order Chart Diff shows them, so the user can read it next to the page (the report says so when that order is only approximate), and sorts the charts into three groups:

1. **Unchanged:** offer to approve them, and do it only on the user's yes: `STAGING=<branch> .venv/bin/etl approve --from-report workbench/<short_name>/chart_changes.json`. Each is compared again before it is approved.
2. **Changed only in what the chart doesn't show when it opens** (another country, year or tab): say so, with the entities and years.
3. **Changed in the opening view:** list them with the largest change of each, and say for maps whether a country changes color.

Give the user the table, whole, in the message or as a link, and name in the message the charts whose opening view changes. Before describing what a reader sees in one, open it live and on staging. Approve after the final push, once its staging build is green: an upload can put approved charts back to pending. When the report can't run, say why, and that every chart is still pending.

What the report can't settle goes in the third group with its reason: a map with automatic color bins, a table view, a chart with no selected entity, a new chart. It doesn't compare the source line or the "about this data" text, which Metadata Diff shows. A draft, and an unchanged chart whose map is fixed to a year, stay pending after the approval: say so.

**Where `etl approve` reads and writes.** It reads the pending diffs from, and writes approvals to, the branch's staging database, which it only targets when `STAGING` is set: without `STAGING=<branch>` (or `STAGING=1` from the branch checkout) it quietly works on your local dev database, finding no pending diffs or approving in the wrong place. Production is only read. Without a connection to it, the command compares against `staging-site-master`, a copy of production, checks each chart's config on the live site, and leaves pending any chart edited there since the copy, so a missing or locked production account doesn't block the report. To read production itself, set `ENV_FILE_PROD` to an env file whose `DB_HOST` is reachable: `.env.live` typically points at `127.0.0.1:3310`, an SSH tunnel that is often not running, while on Tailscale the production grapher DB is host `prod-db`, port 3306, with the same credentials. Either set `DB_HOST=prod-db` / `DB_PORT=3306` in `.env.live` once, or derive a one-off copy (gitignored by the `.env.*` pattern) and pass `ENV_FILE_PROD=.env.prod-db`:

```bash
sed -e 's/^DB_HOST=.*/DB_HOST=prod-db/' -e 's/^DB_PORT=.*/DB_PORT=3306/' .env.live > .env.prod-db
```

**On a dataset with many charts** (hundreds), most pending diffs exist only because the update changed nothing a person needs to look at: a version bump minted new variable IDs for the same values, or a source revision moved a handful of points by a negligible amount. Offer to clear those in bulk too, with the counts of the dry run, and run it only on the user's yes:

```bash
STAGING=<branch> .venv/bin/etl approve --dry-run                       # exact data match only: see the counts first
STAGING=<branch> .venv/bin/etl approve --dry-run --allow-small-changes  # also count tiny source revisions (see below)
STAGING=<branch> .venv/bin/etl approve --allow-small-changes            # apply, once the user has agreed to the counts
```

- Plain `etl approve` only approves a chart when every dimension's underlying data is byte-identical between staging and prod (it hashes each dimension's actual data, not the raw variable ID — so a version bump that changed no values still gets approved).
- `--allow-small-changes` additionally approves charts where the only remaining difference is a handful of small-magnitude value changes (typical source revisions) — tune with `--tolerance-pct` (default 1% relative change per point), `--tolerance-abs-floor` (default 1e-6, guards near-zero values), `--max-changed-points` (default 5 per dimension, above which it's sent to manual review regardless of magnitude), and `--max-new-points` (default 1000 per dimension — new-coverage points, e.g. a fresh year, are given a generous allowance since they're expected from a routine update, but an unexpectedly large coverage jump still gets sent to manual review). It still requires every other part of the chart's config (title, subtitle, everything but the dimension values) to be identical.
- `--show-data-diff` prints the actual before/after values for skipped charts (per dimension: y/x/size/color) instead of just a hash mismatch — useful to see *why* a specific chart didn't qualify, or to sanity-check whether raising `--tolerance-pct` would be safe. Combine with `--chart-id <id>` to inspect one chart.
- Whatever's left after `etl approve` is what's actually worth a human's attention in Chart Diff — genuine content changes, added/removed country-year coverage, or other config differences.
- **After an indicator upgrade, a saved config is thinner than production's.** The upgrader saves each chart without the fields that equal a default: grapher's schema defaults, and every dimension `display` field the new indicator already sets. `etl approve` fills both back in on each side before comparing, in this order: each dimension's `display` over its indicator's own display, then the schema defaults. Do the same before concluding by hand that a config changed: filling only the schema defaults turns a missing `tolerance` into the default 0 and reports a change wherever the indicator sets 5.
- **On a release that adds new observations, expect zero data-identical charts.** New survey-years or a new year touch every country-level indicator, so "approve where config and data are unchanged" is legitimately empty. The useful split is then *data changed, config unchanged* (quick to review in bulk) versus *config changed* (look at each); hand the user the second list with what changed in each.
- **Check for production edits made after the staging server was created — approving reverts them.** Staging copied production when the branch's server was built; a colleague's edit to the same chart on production after that point is absent from the staging copy, and the upgrade's save carries the old config forward. Approving the diff then syncs the stale config back and silently undoes their edit. The report names such charts and `etl approve` leaves them pending; restore the edit on staging before approving one.

**Important: derive `<container_branch>` correctly.** The staging hostname is **not** simply `staging-site-<branch>`. The container name is produced by `get_container_name(branch)` in `etl/config.py`:

1. Replace `/`, `.`, `_` with `-` in the branch name.
2. Strip a leading `staging-site-` if present.
3. **Truncate to the first 28 characters** (Cloudflare DNS limit).
4. Strip any trailing `-`.

Branches over 28 chars therefore get clipped. Example: `data-military-expenditure-2026` (30 chars) → container `data-military-expenditure-20` → hostname `staging-site-data-military-expenditure-20`. The simplest way to get the correct value is to call the helper:

```bash
.venv/bin/python -c "from etl.config import get_container_name; print(get_container_name('<branch>'))"
```

Include owidbot's data-diff summary in the hand-off so the user knows the scale before clicking: pull the `<summary><b>data-diff</b>: …</summary>` line from owidbot's PR comment (`gh pr view <num> --json comments`) — e.g. `❌ 21 changed · 2 new · 4 identical · 16 skipped`. If it reports removed datasets or errors, call those out explicitly.

Tell the user something like: "Final QA: please review **[Anomalist](http://<container_name>/etl/wizard/anomalist)**, **[Chart Diff](http://<container_name>/etl/wizard/chart-diff)** and **[Metadata Diff](http://<container_name>/etl/wizard/metadata-diff)** in the Wizard, and the **[data-diff report](https://catalog.ourworldindata.org/diffs/<sanitized_branch>/data-diff.html)** for the dataset-level view — owidbot's summary: *❌ 21 changed · 2 new · 4 identical · 16 skipped*. If anything looks off, let me know and I'll investigate."

These pages need a fresh staging build, so they're only meaningful after the PR's grapher upload to staging has completed and the staging server has rebuilt. Metadata Diff is the one that *tells* you when the server is behind — a 🚧 banner naming each stale dataset and the `etlr grapher://grapher/<dataset> --grapher` that fixes it. Read that banner before trusting any count: a stale dataset reports its diffs backwards, showing its older text as this branch's change.

**The 5 most-viewed data pages — a human read, not a check you run.** Most readers meet this dataset through a handful of pages, so those few deserve a person's full attention before the update ships. Find the 5 published charts and MDims using the new indicators with the most views over the past year. Count MDims too: a chart migrated to an MDim is unpublished and redirects there, so its readers now land on the MDim. Run it against the branch's staging DB after the indicator upgrade, so the charts already point at the new version. Escape literal underscores in the path as `\_`, as in step 7. "Published" means the `charts.published` column: `charts.publishedAt` is the first-publish date and stays set after a chart is unpublished. Run:

The `handoff` stage runs this ranking (`top_pages` in `scripts/stage_handoff.py`), finding the MDims by every slot of their views' configs, since `multi_dim_x_chart_configs.variableId` records only a view's first y indicator.

Give the user the 5 staging links (`http://<container_name>/grapher/<slug>`), most-viewed first with their yearly views, and ask them to open each page and read it the way a reader would: is this the best version of this page we can produce? Can anything be fixed, improved, rewritten or made clearer, so it introduces our readers to this data as well as it can? Don't pre-review these pages or offer your own verdict on them — the point is a person looking with fresh eyes, and an AI summary next to the links invites a skim. Then **wait** until the user says they've read all 5, make the changes they ask for, and only then close the hand-off. If the dataset has fewer than 5 published pages, hand over the ones it has.

In the same message, remind the user in one sentence that when the dataset is important and the update isn't urgent, it helps to ask a colleague, ideally one who isn't an expert in the topic, to read the WYSK ("What you should know") of these 5 pages and say what was unclear, what they had to read twice, and what they expected to find but didn't. The user decides whether that applies; it's a suggestion, so the hand-off doesn't wait for the colleague's feedback.

**Close every hand-off with an explicit list of what's still open, in the PR body** (chat scrolls away; the PR is what the reviewer and future-you actually read). The message links to it, and names only what waits on the user and what nobody checked. This is one of the two cases where the list is worth writing out formally rather than as a sentence; see `.claude/docs/open-items.md` for what tends to get dropped. An update generates far more loose ends than it closes; this workflow's usual danglers: published articles with outdated text (named one by one, until each is fixed or the user drops it), producer reports from the producer-issue log (drafted but not sent, or sent and unanswered) and any Metadata Diff rejection still unactioned (handed off — `metadata-rejections.md` is addressed to the dataset owner and nothing in the merge enforces it), reader-facing config changes held for sign-off (awaiting a decision), audits skipped at the user's request and anything the staging build didn't cover (nobody checked it) — plus a **fourth category, deferred to a follow-up PR**, where the two-PR pattern is in play (downstream consumers to repoint, old-version archiving, charts on retired indicators): that list is the follow-up PR's scope, so losing it means redoing the analysis.

**Before the QA hand-off, run `.venv/bin/python .claude/skills/update-dataset/scripts/progress.py check <short_name> --before handoff`, before saying the update is ready to merge, the same with `--before merge`, and after the merge, with no flag.** It must report nothing open: every item due by that checkpoint, including the checks you told the user you'd run, closed with its evidence, and every item that names a skill closed by that skill, background audits included, with their findings handled. An item done in part (a skill's script without the rest of the skill, one case tested where the item asks for all) is ticked with `--partial "<what wasn't done>"`: the check lists it, and it goes under "Still open" in the hand-off message and the PR body. Run anything missing now, and wait for any audit still running. The after-merge run also asks GitHub whether the tracking issue is closed, and fails while it's open.

**After the sign-off, offer the message to the producer** when the producer-issue log has ready entries ("Producer issues"). When a fuller release is expected soon, ask whether the message and the announcement should wait for it. It comes before the release check below, so that a newer release can still change what goes in it.

**Right before merging, check that the producer hasn't published a newer release since the snapshot.** Updates take days, and some producers release monthly. Read the current release date where the snapshot got `date_published` (the API's publication-date attribute, the dataset page's stamp) and on the producer's newest channel, which may not be the URL the snapshot downloads (step 3, "An identical file isn't no new data"), and spot-check a few values against the snapshot. A newer release goes back to the user before the merge.

**Merging needs the user's explicit word.** Tell them when the PR is ready: the sign-off given, the checks green, no thread open, no newer release. An earlier yes to a commit, a push or the hand-off isn't a yes to the merge.

**A draft PR is merged only after its Codex round on being marked ready,** which is the one round of step 10. `gh pr ready` starts an automatic Codex review of the head, so wait for that verdict (it can arrive as only a 👍 on the PR, see step 10), and merge only when it is clean on the head you merge.

When the update is review-heavy and you need iterative back-and-forth with a topic owner over staging, see the [`report-indicator-changes`](../../report-indicator-changes/SKILL.md) skill for drafting the message.

## After the merge: production

A merged PR isn't a published update: the production ETL run can fail, the chart sync can fail on its own, and a chart can stay on the old period. Nothing else in the workflow looks, so do this first after the merge, before any announcement, and also when the announcements are postponed.

`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py handoff <short_name> production` reads the merge commit's `etl-deploy-master` statuses (`build-etl`, `sync-charts-to-production`) and compares the last period of each page the hand-off listed with its dataset's. It exits with 1 until the deploy has finished; run it again then. Close `[production]` with `workbench/<short_name>/production.md`.

- **A failed deploy step:** open its Buildkite build from the merge commit's statuses and tell the user; don't announce the update.
- **A chart that ends before the data:** fine when its indicator stops earlier. Otherwise look for a pinned end time, a chart whose change wasn't approved in Chart Diff, or a cached page.
- The check reads the data of the chart's default view, not its drawing: a bar chart can draw the newest period without labeling it, so a missing label proves nothing.

## After the merge: the articles

Readers see the outdated figures in our articles as soon as the live charts move, so do this once `handoff production` is clean (item `[articles]`). The list is the referencing-prose audit's, kept in the PR's open items. Articles and topic pages come first. Data insights are dated posts with a lower priority: keep their year, and suggest only fixes for errors and broken links.

1. **Sort the findings.** An error that holds whatever the year (a wrong definition, a claim the data never supported) can be fixed now. A figure that is only out of date depends on the next question.
2. **Ask the user which year the articles should move to,** before suggesting anything: the latest complete year, or wait for a fuller release that is expected soon. Say which arguments would change with each. Readers expect the latest data, so that is the default to recommend. Keep an article in its original year, with the figures updated, when moving it would change its argument or leave a figure without data; a short callout pointing to the topic page can say that newer data exists. A suggestion made for the wrong year has to be rejected by hand in the Doc: the connector can't withdraw it.
3. **Calculate every figure again from the live data,** not from the audit's table. Before pinning a chart link or embed to one year (`time=YYYY`), check the chart's default type (`chartTypes` in `https://ourworldindata.org/grapher/<slug>.config.json`): a line chart shows one year as a lone point, so add `tab=discrete-bar`, or use a range when the text describes a trend.
4. **Put the edits in the Google Doc as suggestions,** with the Google Docs connector (`writeMode: SUGGEST`), each covering only the words and digits that change. Save the `read_doc` result to disk, list the edits in `workbench/<short_name>/article_edits/<page>.yml`, and `.venv/bin/python .claude/skills/update-dataset/scripts/article_edits.py build <doc.json> <edits.yml>` writes the `update_doc` call: it finds each text, works out the positions, and refuses an ambiguous edit or text with someone's suggestion on it. Then read the Doc again and run `article_edits.py pending <doc.json>`: an edit it doesn't list was made directly, so tell the user. A figure in a static image changes together with the image: list it and leave the text until the image is refreshed. Without the connector, give the user the current and proposed text.
5. **Give the user each Doc's link, with what changes and why.** The user accepts or rejects. Never accept a suggestion, edit the text directly or republish a page, however obvious the fix, and never touch a suggestion someone else made.
6. When the user says they are done, check that no suggestion is left (`article_edits.py pending`) and that the live page shows the new text (`article_edits.py live <page> <edits.yml>`): accepting a suggestion doesn't republish the page.

## The last step: the lessons

The run ends with one reminder (item `[lessons]`), because `lessons.md` isn't in git: it goes when the worktree is deleted, and no other update reads it.

1. Read `lessons.md` and keep the lessons that would change what a future run does. With none, close the item and say nothing.
2. Otherwise tell the user in one sentence how many there are and what they are about, with the file's link, and offer to add them to the skill. It's an offer: most people won't want a pull request out of an update. Ask once, and take silence as a no.
3. On a yes, follow SKILL.md, "Persistence": a table of the lessons first (covered already or not, which skill, what you recommend), the edits once they agree, in a pull request of their own. For each lesson, **re-read the target skill on `master` first**. If existing text already covers the point, sharpen that text in place. Add new text only when nothing covers it: one or two sentences stating the rule and its condition (CLAUDE.md, "Write skills and this file as rules, not history"), with anything longer (a procedure, a query) in a reference file next to the skill.
