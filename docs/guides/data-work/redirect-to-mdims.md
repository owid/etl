---
tags:
  - Data Workflow
icon: lucide/signpost
---

# Redirecting explorers and charts to MDIMs

When an MDIM replaces an explorer or a set of charts, the old URLs must keep working. This
is the order of operations. Two skills do most of the work, and this page is the guide for both:
`/map-explorer-to-mdim` for [explorers](#explorers) and `/map-charts-to-mdim` for
[charts](#charts).

!!! warning "Redirects are created in production, and there is no bulk undo"
    Redirects are removed one row at a time, and the chart CLI unpublishes the source
    charts in the same transaction. The step that is hardest to undo comes last, on purpose.

## First: the MDIM has to be ready

Publish it, and **add the MDIM views you want as featured metrics by hand**. Nothing propagates charts and explorers here — and the reverse matters just as much, so it has its own section below.

Note that a topic page's *All charts* won't show a redirected MDim, because the block is built from charts only. Have that in mind if you are redirecting charts touching multiple topic pages.

An unpublished MDIM is refused as a redirect target, and even if a row existed the baker filters on publication, so the redirect would serve nothing.

## Featured metrics: swap them before you apply

A featured metric is an editorial slot on a topic page, and at the top of that topic's search
results. It is a row in `featured_metrics` holding a **URL** — with no foreign key to what it
names — so it turns up in no reference table and no reference count.

**A redirect does not cover it.** The row is resolved only when Algolia indexes, matching
pathname *and* exact query params against **published** records, following no redirect. So
unpublishing the source (the chart or the explorer) empties the slot silently. The one signal is
an *"Algolia Featured Metric Indexing Failures"* post in Slack after the next index.

!!! warning "Swap before the source is unpublished"
    Until someone swaps the row, the topic page is missing that metric. If you find one late, you
    can still fix it: the old row stays in the admin list with its ranking, and the MDIM view can
    be added at any time. Don't delete the old row before adding the new one, because an
    unpublished source can't be added back.

The mapping skills list the affected rows in `references.md`.

### The swap, per row

At [`/admin/featured-metrics`](https://admin.owid.io/admin/featured-metrics). Nothing is
scripted — these are editorial slots, so it is worth asking whoever owns the topic first.

1. Note the old row's tag, income group, ranking, and whether *boost in search* is on.
2. The new URL is `…/grapher/<mdim-slug>?<dimension params>` — the **complete** dimension set,
   and **no reader params** (the admin strips `country`, `tab`, `time`, … and an explorer's
   `pickerSort`/`pickerMetric`/`hideControls`).
3. Add it under the same tag and income group. It lands at the bottom of that group.
4. Drag it to the old row's position.
5. Delete the old row — the ranking gap closes on its own.
6. Re-apply *boost in search* if it was on; it does not carry over. Once is enough: it applies to
   every row with the same URL.

Repeat per row. The key is (URL, tag, income group), so one chart may hold several.

!!! warning "The featured-metric URL is not the redirect target"
    A redirect target carries the source's own parameters — a featured metric must be the bare
    view. The admin accepts either, because creating a row **never validates the query params**,
    only the slug. So the mistake surfaces months later, in the Slack report.

Two collisions to expect: several charts mapping to one view yield only one row (keep the lowest
ranking, and note which slots collapsed); and an explorer row must carry a query string, while an
MDIM URL without one means the default view.

**Verifying:** after the next index, the new URL is absent from the Slack report and the metric
is visible on the topic page — browsing the topic with an **empty query**, since a free-text
search filters featured metrics out.

## References in articles: suggest the new links in the Google Docs

Update every article that links or embeds the old chart or explorer, **even where the redirect
would cover it**. The redirect is a safety net for links we don't control, not a replacement for
fixing our own.

Make the changes as **suggestions in each Google Doc**, never as direct edits, so that the author
accepts or rejects each one and republishes the article. The skills list the references and can add
the suggestions for you: `/map-explorer-to-mdim` and `/map-charts-to-mdim` both use the Google
Docs connector in suggestion mode. They never accept a suggestion or republish a page. Wait until
the MDIM is live, so nobody publishes a link that doesn't work yet.

What happens to a reference nobody updated, once the redirect is live:

| Reference | What readers see |
|---|---|
| Text link | The redirect takes them to the MDIM view |
| Embedded **chart** | With the next deploy, the MDIM view it redirects to, with the article's own `country`, `time` and `tab` settings |
| Embedded **explorer** | With the next deploy, the MDIM's **default view**, whichever view the article had picked |
| Narrative chart | No change: it keeps its own saved chart |
| Featured metric | [It disappears](#featured-metrics-swap-them-before-you-apply) |

So an embedded explorer loses the view the author chose, and an embedded chart changes without
anyone having checked it. That is why embeds (the 🔴 sections of `references.md`) have to be swapped
**and republished** before you apply.

## Explorers

Steps 1–3b are reversible; step 4 is not.

### 1. Run `/map-explorer-to-mdim`

The skill reads the explorer's views and the target MDIM's views, then asks you to write the
routing rules: which explorer view corresponds to which MDIM view. That is the only manual
part, and it is per explorer.

**Review the matches before applying.** Step 4 of `/map-explorer-to-mdim` builds an HTML page
showing each explorer view beside the MDIM view it would redirect to, with approve/flag
controls; decisions persist in the browser and export to JSON. You can let Claude know about
these corrections in the matches. When one MDIM replaces a whole explorer and should show the
same thing, the skill has a fuller review page, which also compares the data and settings of every
view and lists every link to swap.

It writes one **`mapping.json`** per explorer. That is the file you paste in step 4.

The skill also sweeps the site for everything pointing at the explorer, which is step 2.

### 2. Replace the references in articles

Ask Claude to add the swaps
[as suggestions in the Google Docs](#references-in-articles-suggest-the-new-links-in-the-google-docs),
then accept them and republish each article.

The list is in **`references.md`** (and `references.csv`, the same rows for sorting and filtering).
Each row gives you:

- the page holding the reference, and a link straight into its **Google Doc**;
- the **text to search for** in that doc, so you land on the right block;
- the **replacement URL**, and which MDIM view that link will actually resolve to;
- a per-explorer summary: how many references are embeds, how many are just links, and whether
  anything blocks the redirect.

Start with the 🔴 sections: those are the embeds, which lose their view. The report also flags links whose parameters
no longer match any view: those land on the MDIM's default view, so they need a deliberate
choice rather than a straight swap.

### 3. Clear site redirects involving the explorer

A `/explorers/<slug>` that is already a site redirect's **source**, or its **target**, makes
the bulk endpoint reject the redirect — and it caches per-source checks, so one row fails
*every* entry for that explorer. Fix at `/admin/site-redirects`:

- **source** `/explorers/<slug>` → delete the row. The explorer URL is being redirected to
  the MDIM instead.
- **target** `/explorers/<slug>` → **repoint it rather than deleting it.** Delete the row,
  then re-create it with the MDIM URL as the target.

  The reason to repoint: that row's *source* is usually a URL readers still follow — an old
  chart slug, or a renamed explorer. Deleting it without re-creating turns that URL into a
  404. `references.md` gives you the MDIM URL to use for each one.

  Deleting outright is fine only when nothing links to the source. The live example is
  `/poverty-explorer-launch`, a one-off announcement URL from when the explorer shipped:
  nothing points at it, so it can simply go.

Either action re-bakes automatically.

### 3b. Swap the featured metrics

The featured-metric rows in `references.md`, using
[the procedure above](#featured-metrics-swap-them-before-you-apply). Do it now, so the topic pages
never lose the metric when the explorer is unpublished in step 5.

### 4. Apply

At `/admin/multi-dim-redirects`, use **Bulk-create redirects from JSON**, once per explorer, and
paste that explorer's `mapping.json`.
Rehearse on staging if you like, but the real redirect is created **in production**.

Before you paste:

- Build `mapping.json` against production. The skill's preflight (step 6) has to pass: it runs the
  same checks as the admin, and stops if embeds are still waiting to be swapped.
- Open `https://ourworldindata.org/grapher/<mdim-slug>` and check that it loads. An MDIM published
  a few minutes ago can still be a 404, and then every explorer URL would lead to it.

If you want, you can verify in the terminal:

```bash
curl -sI "https://ourworldindata.org/explorers/<slug>?<one view's params>" \
  | grep -i "^HTTP/\|^location:"   # expect 302 + a /grapher/... Location
```

Allow a few minutes for the deploy.

!!! note "The redirect darkens the explorer with the next deploy"
    Once the deploy the paste queues goes out, it is checked on *every* `/explorers/*` request,
    before the explorer page is served. So
    creating it is what retires the explorer — you cannot stage the two separately.

Other websites may embed the explorer too. Their iframes keep working through the redirect, but it
is worth telling them the new link: the skill can list those sites and draft the message.

### 5. Retire the explorer and its ETL step

**Unpublish the explorer in the admin first, by hand.** Unpublish it rather than deleting it, so it
can be brought back. Removing the ETL step does not unpublish anything: the explorer row stays in
the DB, so it keeps appearing in listings and search. Flipping `isPublished` in the step's config and re-running is *not* the route.

Then remove the ETL footprint. **Never delete a step without archiving it** (see `CLAUDE.md`):

1. Delete the step's `.py` **and** its `.config.yml` — leaving an orphaned config has
   happened before.
2. Remove the `dag/*.yml` entry and **commit**.
3. Run `.venv/bin/etl archive-dag` and commit `dag/archive/*.yml` separately — it reads *committed*
   history. `git checkout` anything unrelated it sweeps in.
4. Archive anything now orphaned upstream (a garden step that only fed this explorer) in a
   second round. If one of those steps is a **migrated/backport dataset**, also delete its
   now-orphaned `snapshots/backport/latest/dataset_<id>_*` mirror files — archiving the DAG
   entry leaves them behind, and nothing else will ever point at them again.

!!! danger "Grep before deleting a shared step"
    Some explorer data steps are read **off-DAG**, by scripts fetching their published CSVs
    by URL. `.venv/bin/etl archive-dag` cannot see those, so the step looks archived when it
    is not. Search for its catalog URL first, and keep it until every consumer is retired.

## Charts

### 1. Run `/map-charts-to-mdim`

It matches charts to MDIM views by indicator ID, and writes **`references.md`** — the file you
work from before anything is applied (plus `references.csv` for sorting and filtering). Same
shape as the explorer one: the page holding each reference, a link into its Google Doc, the
text to search for, and the replacement URL.

Ask Claude to add the swaps
[as suggestions in the Google Docs](#references-in-articles-suggest-the-new-links-in-the-google-docs),
then accept them and republish each article. Start with the 🔴 sections: those are embeds, which
switch to the MDIM by themselves once the redirect is live, so check them before that happens. 🟡
rows are text links, which the redirect covers but which we update too. It also lists the topic-page *All charts* entries, which need nothing — they drop out on their
own — and any narrative charts, which are step 2.

**Review the matches before applying.** The skill also builds an HTML page showing each
chart beside the MDIM view it would redirect to, with approve/flag controls; decisions
persist in the browser and export to JSON, so the skill can read and adjust the matches.

### 2. Re-create any narrative charts

There is no way to repoint one, so each is re-created from the MDIM view and the article
pointed at the new name. The entity selection, other controls, and any overridden
title/subtitle/footnote do **not** carry over.

### 2b. Swap the featured metrics

Same procedure, [above](#featured-metrics-swap-them-before-you-apply). Do it before the handoff: the
CLI unpublishes the sources in the same transaction that creates the redirects.

### 3. Hand the CSV to a Grapher developer

You get a `;`-delimited CSV plus a handoff note. **They run the migration, not us.** Ask
Martin first — he wrote the CLI; any Grapher developer can run it otherwise.

### 4. They run the CLI

`createMultiDimRedirectsFromCsv` creates the redirects, unpublishes the source charts, and
migrates their old slugs in one transaction.

!!! warning "Don't unpublish a chart before its redirect exists"
    Most charts have old slugs that redirect to them, and unpublishing a chart deletes those, so
    its old URLs become 404s. The CLI points the old slugs at the MDIM first, then unpublishes.

!!! note "One or two charts can go through the admin instead"
    The admin's bulk form takes explorers only, but the MDIM's own page in the admin has a
    **Create a redirect** form for one source at a time. Pick the view, enter `/grapher/<slug>`,
    and, when it lists the addresses that redirect to the chart, choose **Redirect them too**.
    It does **not** unpublish the chart, and the redirect only works once you do: unpublish it by
    hand right after. Everything else on this page still applies, including the review and the
    reference swaps.

!!! note "The CSV takes bare chart paths only — no query strings, no explorer sources"
    A source is `/grapher/<slug>` and stops there. A query string is everything from the `?`
    onward, which on a chart URL is what picks the view (`?tab=map`, `?country=~FRA`); a
    source carrying one validates and then never matches an incoming URL, so the redirect
    silently never fires. Sending different parameters to different views would need a change
    to the script (ask a Grapher developer). An `/explorers/` source also validates, then
    sends *every* view of the explorer to one MDIM view — use the explorer route above.

## Why the two differ

| | Explorers | Charts |
|---|---|---|
| Applied with | admin **Bulk-create redirects from JSON**, one `mapping.json` per explorer | `createMultiDimRedirectsFromCsv`, run by a Grapher developer |
| Redirect fires | every request — the source goes dark at once | only on a 404, so the source must be unpublished |
| Embeds in articles | switch to the MDIM's default view with the next deploy | switch to the matching MDIM view with the next deploy |
| Featured metrics stop matching | when the explorer is unpublished | when the chart is unpublished |
| Old slugs | n/a | pointed at the MDIM by the CLI, or by the admin form one chart at a time |
| Undo | delete the redirects, one row at a time | by hand: delete the redirect and republish the chart; its old slugs stay with the MDIM |