# Steps 8, 9 and 9b: update context and the announcements

Done when: checklist items `[8]`, `[9]`, `[9b]`, `[9-post]`, `[8-close]` are closed with evidence (`scripts/progress.py check <short_name>`).

Contents:

- 8) Update context for public announcement
- 9) Slack announcement
- 9b) Data update post (for OWID /latest), optional

## 8) Update context for public announcement

- **Steps 8, 9 and 9b run only after the user has signed off the final QA hand-off.** An announcement describes the data, and the review can still change it.
- **After the merge, post the Slack announcement** (step 9).
- **After the merge, close the tracking issue in owid-issues** — the `Tracks:` link in the PR body doesn't close it, and an open issue reads as a pending update until the next one is scheduled. Check it's still open, then offer to close it with `gh issue close <N> -R owid/owid-issues --reason completed --comment "<body>"`, where the body is the attribution line (CLAUDE.md, "Team"), a blank line, and `Updated in owid/etl#<pr_number>.` If the PR had no tracking issue, the item is N/A with that reason.
- In `workbench/<short_name>/update-context.yml` (kept up to date as facts are discovered, see Assumptions), record at minimum:
  ```yaml
  dataset:
    namespace: <namespace>
    old_version: <old_version>
    new_version: <new_version>
    short_name: <short_name>
    title: <public dataset title, if known>
    producer: <producer, if known>
  source:
    release_date: <snapshot origin date_published, if known>
    next_release: <best-effort, or null>
    url_main: <source page, if known>
    citation_full: <citation, if known>
    scheduled_issue_workflow: <owid-issues update-*.yml filename, or null (from 6d)>
    tracking_issue: <owid/owid-issues#NNNN from the PR body's `Tracks:` line, or null when there is none>
  coverage:
    year_min: <garden min year>
    year_max: <garden max year>
    countries: <distinct countries/entities>
    includes_regions: <true/false>
    sparse_recent_year_note: <note, or null>
  charts:
    published_count: <published chart count>
    size_qualifier: <handful|moderate|large|massive>
    explorers: <list of published explorer slugs using this data, or []>
    mdims: <list of MDim slugs using this data, with published flag, or []>
    selected_views:
      - title: <chart title>
        slug: <chart slug>
        rationale: <why this represents the dataset>
  announcement:
    prior_posts: <list of {slug, type, published} for OWID posts already covering this data, or []>
    last_public_post: <date of the most recent announcement or data-insight, or null>
    eligible_from: <last_public_post + 6 months, or null if never posted>
    decision: <drafted | declined (cooldown) | skipped (user) | n/a>
  update_summary:
    pipeline_structure: <"unchanged" | "changed — <what and why>"> (from 0b, re-confirmed at step 4)
    snapshot_diff: <short summary or artifact path>
    meadow_diff: <short summary or artifact path>
    garden_diff: <short summary or artifact path>
    notable_changes: []
    sanity_check_findings: []
    resolved_workarounds: []
  editorial_context:
    why_it_matters_snippets: []
    caveat_snippets: []
    interesting_update_snippets: []
  ```
- Query the staging DB for **published** charts using the new dataset (filter on `c.publishedAt IS NOT NULL`). Draft/unlisted charts must not be counted in the announcement:
  ```sql
  SELECT c.id, cc.slug, cc.config->>'$.title' as title, cc.config->>'$.type' as type, cc.config->>'$.hasMapTab' as hasMapTab
  FROM charts c
  JOIN chart_configs cc ON cc.id = c.configId
  JOIN chart_dimensions cd ON cd.chartId = c.id
  JOIN variables v ON cd.variableId = v.id
  WHERE v.catalogPath LIKE '%<namespace>/<new_version>%'
    AND c.publishedAt IS NOT NULL
  GROUP BY c.id
  ```
- **Charts are not the only surface — also count the explorers and MDims that use this data.** Many datasets feed published OWID explorers and multi-dimensional collections, which the grapher-`charts` query above misses entirely. Run the viz steps first (step 7) so these point at the new variables, then query both:
  ```sql
  -- Explorers (note isPublished — only published ones count for the announcement)
  SELECT DISTINCT ev.explorerSlug, e.isPublished
  FROM explorer_variables ev
  JOIN variables v ON ev.variableId = v.id
  JOIN explorers e ON e.slug = ev.explorerSlug
  WHERE v.catalogPath LIKE '%<namespace>/<new_version>%';

  -- MDims (note published flag — drafts are published=0)
  SELECT DISTINCT mdp.slug, mdp.published
  FROM multi_dim_x_chart_configs mx
  JOIN variables v ON mx.variableId = v.id
  JOIN multi_dim_data_pages mdp ON mdp.id = mx.multiDimId
  WHERE v.catalogPath LIKE '%<namespace>/<new_version>%';
  ```
  Chart-based explorers can also attach via `explorer_charts.chartId` (join through `chart_dimensions`) rather than `explorer_variables` — check that table too if the variable-based query comes up empty but the DAG shows an explorer step. Record published explorers/MDims under `charts.explorers` / `charts.mdims` in `update-context.yml`, and fold them into the "How many charts did this update affect?" answer (e.g. "10 published charts, 3 explorers, plus 3 draft MDims"). **Only count published surfaces** (`isPublished=1` / `published=1`) toward the public announcement; note unpublished ones for QA.
- Map the published **chart** count to `size_qualifier`: 1–9 = `handful`, 10–49 = `moderate`, 50–199 = `large`, 200+ = `massive`.
- Pick 1–3 `selected_views` using these criteria (in order of preference):
  - **Map views** — immediately visual, readers can find their own country
  - **Charts with punchy, standalone headlines** — titles that make a clear claim work best for social sharing
  - **Global trend charts** (StackedArea / World) — show the big picture over time
  - **Skip**: population-weighted variants (harder to read quickly), within-regime breakdowns (too niche), country-specific views
- Add snippets for the editorial prompts from source metadata, garden/grapher metadata, resolved sanity-check/workaround notes, and non-routine PR changes. Keep these as snippets/facts, not polished Slack prose.

## 9) Slack announcement

- Run the `draft-data-update-slack-post` skill with `workbench/<short_name>/update-context.yml` as input. `draft-data-update-slack-post` is the canonical owner of the post's format (the short main post and the form in its thread), the editorial framing, the chart PNGs, the search URL, the posting procedure, and any standalone fallback gathering. Do not duplicate that logic here.
- Save the rendered draft to `workbench/<short_name>/slack-announcement.md`, with the PNGs next to it. Download them from staging while drafting, since production shows the new data only after merge.
- If `draft-data-update-slack-post` reports missing mechanical fields, gather them, update `update-context.yml`, and re-render rather than inventing values. Ask the user if a missing field requires judgment.
- Show the draft to the user and get their approval right after the QA sign-off, so that posting after merge is only sending.
- **Post after the merge**, following the skill's "Posting" section: first check that the Slack connector works; with it, save the main post as a draft in #data-updates-comms for the user to add the PNGs and send, then post the form as a thread reply. Without it, hand over the file for the user to post by hand.
- **Do not put the announcement in the PR at all** — no embed and no pointer. Comms drafts are internal and are kept out of the public data-update PR.
- When you hand the draft over, give a **markdown link to the saved file**, so the user can click through to open it: `"Slack announcement drafted at [workbench/<short_name>/slack-announcement.md](workbench/<short_name>/slack-announcement.md)."` Always render the path as a markdown link `[…](…)`, not as inline-code — the chat UI renders it as clickable that way. **In a git worktree, link by absolute path** (`/…/.claude/worktrees/<name>/workbench/<short_name>/slack-announcement.md`): a relative link resolves against the editor's workspace root, i.e. the main checkout, whose gitignored `workbench/` can still hold the previous update's draft, so the user reads stale text. The same goes for every workbench or `ai/` artifact you hand over, including the PNGs and 9b's draft.

## 9b) Data update post (for OWID /latest), optional

- **This post is optional.** Suggest it to the user; don't draft it unasked. First run the prior-coverage check of `/owid-staff:draft-data-update-post` (its step 2), which looks at what OWID has already published about this data. When the last announcement or data insight is less than six months old, don't suggest the post: say so in one line with the date it becomes eligible, and record the prior post(s) and that date under `announcement:` in `update-context.yml`.
- Otherwise, ask once, with a yes/no question (`AskUserQuestion`), whether to draft a /latest post, with one line on what it is: a short post for OWID readers on [https://ourworldindata.org/latest](https://ourworldindata.org/latest), separate from the internal Slack post of step 9. When the user says no, or doesn't answer, record `decision: skipped (user)` under `announcement:` and move on. A skipped or ruled-out post is a finished item, not an open one: leave it out of the PR's open items and the closing report.
- When the user says yes, run the skill in **Mode A**, with `workbench/<short_name>/update-context.yml` and `workbench/<short_name>/slack-announcement.md` as input. That skill is the canonical owner of the CMS format, the house style, the CTA link rules, the Google Doc creation and styling, and the handoff wording. Do not duplicate any of it here.
- The skill drafts **two versions** for the user to choose between, saves the chosen one to `workbench/<short_name>/data-update.md`, and only then creates the Google Doc. Don't create the Doc yourself, and don't shortcut the sign-off: the Doc's text can be fixed later with the Google Docs connector, but the Doc itself can't be trashed from the shared `/Data updates` drive.
- If the skill reports a missing fact, gather it (snapshot `.dvc`, garden `.meta.yml`, `url_main`), **persist it back** to `update-context.yml`, and re-run rather than inventing a value.
- **Do not put the post in the PR at all** — no embed and no pointer. Like the Slack draft, it stays in `workbench/`.
