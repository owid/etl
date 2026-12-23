---
tags:
  - Data Workflow
icon: lucide/signpost
---

# Redirecting charts to MDIMs

When an MDIM replaces a set of charts, the old URLs must keep working. The `/map-charts-to-mdim`
skill does most of the work. This page covers the order of the steps and what you do by hand.

In short:

1. Publish the MDIM.
2. Run the skill and review its matches.
3. Swap the old links in our articles, as suggestions in the Google Docs.
4. Swap the featured metrics.
5. Hand over to a Grapher developer, who creates the redirects.
6. Retire what was replaced.

!!! warning "Creating the redirects is hard to undo, so it comes late"
    Redirects are created in production and can only be removed one at a time. The same step also
    unpublishes the old charts.

## First: the MDIM has to be ready

Publish the MDIM before anything else. The admin refuses an unpublished MDIM as a redirect target.

Two things don't carry over from the old charts:

- **Featured metrics.** Add the MDIM views you want to feature by hand, and replace the old ones
  [as described below](#featured-metrics-swap-them-before-you-apply).
- **The *All charts* block on topic pages.** It only lists charts, so the MDIM won't appear there.
  Keep this in mind if you are redirecting charts from several topic pages.

## References in articles: suggest the new links in the Google Docs

Update every article that links to or embeds the old chart, **even where the redirect
would cover it**. The redirect is a safety net for links we don't control.

Make the changes as **suggestions in each Google Doc**, never as direct edits. That way, someone
reviews each change before the article is republished. The skill can list the references and add
the suggestions for you. It never accepts a suggestion or republishes a page.

Wait until the MDIM is live before adding suggestions, so nobody publishes a link that doesn't work
yet.

If nobody updates a reference, this is what readers see once the redirect is live:

| Reference | What readers see |
|---|---|
| Text link | The redirect takes them to the MDIM view |
| Embedded chart | The matching MDIM view, with the article's own `country`, `time`, and `tab` settings |
| Narrative chart | No change: it keeps its own saved chart |
| Featured metric | [It disappears](#featured-metrics-swap-them-before-you-apply) when the old chart is unpublished |

Embeds change with the next deploy, without anyone checking the result. So swap the embeds **and
republish those articles** before the redirects are created. They are the 🔴 sections of
`references.md`, the list that the skill writes.

## Featured metrics: swap them before you apply

A featured metric is a chart we pick to appear on a topic page and at the top of that topic's search
results. **A redirect does not cover it**, so you need to replace it by hand.

The reason is that each featured metric is stored as a URL. When the search index is rebuilt, that
URL has to match a **published** chart or MDIM view exactly, including its
parameters. Once the old chart is unpublished, nothing matches and the metric disappears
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
- **A URL without parameters.** For an MDIM, it means the default view.

**To check the result**, wait for the next index. The new URL shouldn't be in the Slack report, and
the metric should appear on the topic page. If you check in search, browse the topic with an **empty
query**, because a text search hides featured metrics.

## The steps

You can undo everything before step 5.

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
    - **No `/explorers/` addresses.** The script accepts them too, but sends *every* link to that
      retired explorer to a single MDIM view.

## When things change, and how to undo them

| | |
|---|---|
| When the redirect works | Only once the chart is unpublished |
| Embeds in articles | Switch to the matching MDIM view with the next deploy |
| Featured metrics disappear | When the chart is unpublished |
| Old slugs | Moved to the MDIM by the script, or by the admin one chart at a time |
| How to undo it | Delete the redirect and republish the chart. Its old slugs stay with the MDIM |
