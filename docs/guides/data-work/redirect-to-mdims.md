---
tags:
  - Data Workflow
icon: lucide/signpost
---

# Redirecting explorers and charts to MDIMs

When an MDIM replaces an explorer or a set of charts, the old URLs must keep working. Two skills do
most of the work: `/map-explorer-to-mdim` for [explorers](#explorers) and `/map-charts-to-mdim` for
[charts](#charts). This page covers the order of the steps and what you do by hand.

In short:

1. Publish the MDIM.
2. Run the skill and review its matches.
3. Swap the old links in our articles, as suggestions in the Google Docs.
4. Swap the featured metrics.
5. Create the redirects. You do this for explorers, and a Grapher developer does it for charts.
6. Retire what was replaced.

!!! warning "Creating the redirects is hard to undo, so it comes late"
    Redirects are created in production and can only be removed one at a time. For charts, the same
    step also unpublishes the old charts.

## First: the MDIM has to be ready

Publish the MDIM before anything else. The admin refuses an unpublished MDIM as a redirect target.

Two things don't carry over from the old charts or explorer:

- **Featured metrics.** Add the MDIM views you want to feature by hand, and replace the old ones
  [as described below](#featured-metrics-swap-them-before-you-apply).
- **The *All charts* block on topic pages.** It only lists charts, so the MDIM won't appear there.
  Keep this in mind if you are redirecting charts from several topic pages.

## References in articles: suggest the new links in the Google Docs

Update every article that links to or embeds the old chart or explorer, **even where the redirect
would cover it**. The redirect is a safety net for links we don't control.

Make the changes as **suggestions in each Google Doc**, never as direct edits. That way, someone
reviews each change before the article is republished. Both skills can list the references and add
the suggestions for you. They never accept a suggestion or republish a page.

Wait until the MDIM is live before adding suggestions, so nobody publishes a link that doesn't work
yet.

If nobody updates a reference, this is what readers see once the redirect is live:

| Reference | What readers see |
|---|---|
| Text link | The redirect takes them to the MDIM view |
| Embedded **chart** | The matching MDIM view, with the article's own `country`, `time`, and `tab` settings |
| Embedded **explorer** | The MDIM's **default view**, whichever view the article had picked |
| Narrative chart | No change: it keeps its own saved chart |
| Featured metric | [It disappears](#featured-metrics-swap-them-before-you-apply) when the old chart or explorer is unpublished |

Embeds change with the next deploy, without anyone checking the result, and an embedded explorer
loses the view the author chose. So swap the embeds **and republish those articles** before you
create the redirects. They are the 🔴 sections of `references.md`, the list that the skills write.

## Featured metrics: swap them before you apply

A featured metric is a chart we pick to appear on a topic page and at the top of that topic's search
results. **A redirect does not cover it**, so you need to replace it by hand.

The reason is that each featured metric is stored as a URL. When the search index is rebuilt, that
URL has to match a **published** chart, explorer view, or MDIM view exactly, including its
parameters. Once the old chart or explorer is unpublished, nothing matches and the metric disappears
from the topic page. The only sign is an *"Algolia Featured Metric Indexing Failures"* post in Slack.

!!! warning "Add the new row before deleting the old one"
    You can't add back a row for something that is already unpublished. If you find a missed metric
    late, you can still fix it: the old row stays in the admin with its ranking.

### How to swap each row

`references.md` lists the affected rows. Check with whoever owns the topic first, because these are
editorial choices. Then, at [`/admin/featured-metrics`](https://admin.owid.io/admin/featured-metrics):

1. Note the old row's tag, income group, and ranking, and whether *boost in search* is on.
2. Build the new URL: `…/grapher/<mdim-slug>?<dimension params>`. Include **all** the dimensions, and
   leave out reader settings such as `country`, `tab`, and `time`.
3. Add it under the same tag and income group. It lands at the bottom of that group.
4. Drag it to the old row's position.
5. Delete the old row. The ranking closes the gap by itself.
6. Turn *boost in search* back on if it was on. Once is enough, because it applies to every row with
   the same URL.

The same chart can have several rows, one per tag and income group. Repeat the steps for each.

!!! warning "Don't paste the redirect target"
    A redirect target can carry the old link's own settings, but a featured metric needs the plain
    view. The admin only checks the slug, **never the parameters**, so it accepts a wrong URL and the
    mistake only shows up later, in the Slack report.

Two cases to expect:

- **Several charts map to the same view.** They become a single row. Keep the best ranking (the
  lowest number), and note which rows you merged.
- **A URL without parameters.** For an MDIM, it means the default view. An explorer row always needs
  its parameters.

**To check the result**, wait for the next index. The new URL shouldn't be in the Slack report, and
the metric should appear on the topic page. If you check in search, browse the topic with an **empty
query**, because a text search hides featured metrics.

## Explorers

You can undo everything before step 5.

### 1. Run `/map-explorer-to-mdim`

The skill reads the views of the explorer and the MDIM, then works with you on the rules that say
which explorer view goes to which MDIM view. These rules are different for every explorer.

**Review the matches before going on.** The skill builds a page that shows each explorer view beside
the MDIM view it would redirect to, where you can approve or flag each pair. Your decisions are saved
in the browser, and you can export them to JSON so Claude can correct the matches. If one MDIM
replaces the whole explorer and should show the same thing, ask for the fuller review page. It also
compares the data and settings of every view, and lists every link to swap.

The skill writes two files that you need later:

- **`mapping.json`**, one per explorer: the redirects you paste in step 5.
- **`references.md`**: everything that points at the explorer, which you need in steps 2 to 4.
  `references.csv` has the same rows, for sorting and filtering.

### 2. Replace the references in articles

Ask Claude to add the new links
[as suggestions in the Google Docs](#references-in-articles-suggest-the-new-links-in-the-google-docs).
Then accept them and republish each article.

Start with the 🔴 sections of `references.md`, which are the embeds. For each reference, the report
gives you:

- the page, and a link to its **Google Doc**
- the **text to search for** in that doc
- the **new URL**, and the MDIM view it opens

An embedded chart gets `hideControls=true` in its new URL, so the article shows the chart without
the MDIM's dropdowns. "Explore the data" still opens the full MDIM.

The report also flags links whose parameters no longer match any view. Those would open the MDIM's
default view, so choose the right view for each one instead of accepting the swap as it is.

### 3. Clear site redirects involving the explorer

If a site redirect starts or ends at `/explorers/<slug>`, the admin rejects **every** redirect for
that explorer. Fix these at `/admin/site-redirects`:

- **It starts at the explorer** (source): delete the row. The explorer will redirect to the MDIM
  instead.
- **It ends at the explorer** (target): delete the row, then create it again with the MDIM URL as the
  target. `references.md` gives you the URL for each one.

In the second case, remember to create the new row. Its source is usually a URL that readers still
follow, such as an old chart or a renamed explorer, and without the redirect it becomes a 404. Skip
it only if nothing links to that URL, as with a one-off announcement.

Both changes trigger a deploy by themselves.

### 4. Swap the featured metrics

Follow [the steps above](#featured-metrics-swap-them-before-you-apply) for the rows listed in
`references.md`. Do it now, so topic pages don't lose the metric when you unpublish the explorer in
step 6.

### 5. Create the redirects

Before you start:

- Build `mapping.json` against production, and make sure the skill's preflight passes. It runs the
  same checks as the admin, and stops if any embeds are still waiting to be swapped.
- Open `https://ourworldindata.org/grapher/<mdim-slug>` and check that it loads. A recently published
  MDIM can still be a 404, and then every explorer URL would lead to that 404.

!!! warning "This is what retires the explorer"
    Once the next deploy finishes, every visit to the explorer goes to the MDIM, even if the explorer
    is still published. You can't do one without the other.

Then, at `/admin/multi-dim-redirects`, use **Bulk-create redirects from JSON** and paste
`mapping.json`. Do this once per explorer. You can rehearse on staging, but the real redirects are
created **in production**.

Allow a few minutes for the deploy, then open a few old explorer links and check that they land on
the right view. You can also check in the terminal:

```bash
curl -sI "https://ourworldindata.org/explorers/<slug>?<one view's params>" \
  | grep -i "^HTTP/\|^location:"   # expect 302 + a /grapher/... Location
```

Other websites may embed the explorer too. Their embeds keep working through the redirect, but it is
worth sending them the new link. The skill can list those sites and draft the message.

### 6. Retire the explorer and its ETL step

**First, unpublish the explorer by hand in the admin.** Unpublish it rather than deleting it, so it
can be brought back. Until you do, it keeps appearing in listings and search. Removing the ETL step
doesn't unpublish it. Don't try to do it by changing `isPublished` in the step's config either.

Then remove the ETL step. **Never delete a step without archiving it** (see `CLAUDE.md`):

1. Delete the step's `.py` **and** its `.config.yml`, which is easy to leave behind.
2. Remove the `dag/*.yml` entry and **commit**.
3. Run `.venv/bin/etl archive-dag`, and commit `dag/archive/*.yml` separately. The command reads
   *committed* history, so step 2 has to be committed first. If it adds unrelated steps, undo those
   files with `git checkout`.
4. Do the same for any step that only fed this explorer, such as a garden step. If one of them is a
   **migrated (backport) dataset**, also delete its
   `snapshots/backport/latest/dataset_<id>_*` files, because archiving leaves them behind.

!!! danger "Search before deleting a shared step"
    Some scripts read an explorer's data directly from its published CSV, by URL. The DAG doesn't
    know about them, so the step looks unused when it isn't. Search for its catalog URL first, and
    keep the step until nothing uses it.

## Charts

### 1. Run `/map-charts-to-mdim`

The skill matches each chart to the MDIM view with the same indicators.

**Review the matches before going on.** The skill builds a page that shows each chart beside the MDIM
view it would redirect to, where you can approve or flag each pair. Your decisions are saved in the
browser, and you can export them to JSON so Claude can correct the matches.

It also writes **`references.md`**, which lists everything that points at the charts
(`references.csv` has the same rows, for sorting and filtering).

### 2. Replace the references in articles

Ask Claude to add the new links
[as suggestions in the Google Docs](#references-in-articles-suggest-the-new-links-in-the-google-docs).
Then accept them and republish each article.

- **🔴 sections are embeds.** Start with these, because they have to be done before the redirects
  exist. Their new URLs end in `hideControls=true`, so the article shows the chart without the
  MDIM's dropdowns.
- **🟡 sections are text links.** The redirect covers them, but we update them too.
- **Topic-page *All charts* entries need nothing.** They disappear by themselves.

### 3. Re-create any narrative charts

You can't point an existing narrative chart at an MDIM. Create a new one from the MDIM view, then use
its name in the article. Set the country selection, the other controls, and any custom title,
subtitle, or footnote again, because they do **not** carry over.

### 4. Swap the featured metrics

Follow [the steps above](#featured-metrics-swap-them-before-you-apply) before you hand over the
charts, because the next step also unpublishes them.

### 5. Hand over to a Grapher developer

The skill writes a CSV and a handoff note. **A Grapher developer runs the migration, not us.** Ask
Martin first, since he wrote the script, but any Grapher developer can run it.

The script is `createMultiDimRedirectsFromCsv`. In one go, it creates the redirects, points the
charts' old slugs at the MDIM, and unpublishes the charts.

!!! warning "Don't unpublish a chart before its redirect exists"
    Most charts have old slugs that redirect to them. Unpublishing a chart deletes those redirects,
    so its old URLs become 404s. The script avoids this by moving them to the MDIM first.

!!! note "For one or two charts, you can use the admin instead"
    1. Open the MDIM's own page in the admin and pick the view.
    2. Under **Create a redirect**, enter `/grapher/<slug>`.
    3. If it lists other addresses that redirect to the chart, choose **Redirect them too**.
    4. Unpublish the chart by hand right after. The redirect doesn't work until you do.

    The rest of this page still applies, including the review and the article references.

!!! note "Each source in the CSV is a plain chart path"
    - **No parameters.** Use `/grapher/<slug>`, without `?tab=map` or `?country=~FRA`. The script
      accepts a source with parameters, but the redirect never works. Sending different parameters to
      different views would need a change to the script, so ask a Grapher developer.
    - **No explorers.** The script accepts them too, but sends *every* view of the explorer to a
      single MDIM view. Use the [explorer steps](#explorers) instead.

## How the two differ

| | Explorers | Charts |
|---|---|---|
| Who creates the redirects | You, in the admin: **Bulk-create redirects from JSON**, one `mapping.json` per explorer | A Grapher developer, with `createMultiDimRedirectsFromCsv` |
| When the redirect works | Always, even if the explorer is still published | Only once the chart is unpublished |
| Embeds in articles | Switch to the MDIM's default view with the next deploy | Switch to the matching MDIM view with the next deploy |
| Featured metrics disappear | When the explorer is unpublished | When the chart is unpublished |
| Old slugs | Not applicable | Moved to the MDIM by the script, or by the admin one chart at a time |
| How to undo it | Delete the redirects, one at a time | Delete the redirect and republish the chart. Its old slugs stay with the MDIM |
