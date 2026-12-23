---
name: map-explorer-to-mdim
description: >-
  Take (soon-to-sunset) OWID explorers to redirected MDIMs, end to end. Maps each
  explorer's views to the views of one or more replacement MDIMs, writes ONE
  apply-ready JSON payload per explorer for the admin bulk-redirect endpoint, audits
  every article that links or embeds each explorer (with the view each link will land
  on) plus the featured metrics pointing at it, preflights every validation the endpoint
  performs — including site redirects that would block it — and covers retiring the
  explorer's ETL step afterwards.
  Also covers the review page that checks every explorer view against the MDIM view replacing
  it, the exhaustive list of links to swap (with Google Docs suggestions), and the order of the
  production cut-over.
  Use when an explorer is being retired in favor of MDIMs that already exist and its views need
  mapping or redirecting to theirs, or when someone needs to review or sign off such a mapping.
  To build the replacement MDIM itself, use create-chart.
metadata:
  internal: true
  owner: paarriagadap
---

# Map an explorer's views to MDIM views (redirect proposal)

When an explorer is being retired in favour of one or more MDIMs, every explorer
view needs a redirect to the equivalent MDIM view. This skill produces the input
for that: a CSV of explorer views, a CSV per target MDIM, and a **joint proposal**
mapping each explorer view to a target MDIM view (the suggestion is for human review).

The mapping itself is **explorer-specific** (how the explorer's dimensions translate
to MDIM dimension slugs, and — when there are multiple MDIMs — which MDIM each view
routes to). The skill automates everything mechanical (pulling views, the join, the
shared-target accounting, validation) and leaves only the per-explorer rules for you
to write, seeded with auto-suggested matches.

The team's guide to the whole migration is [Redirecting explorers and charts to MDIMs](https://docs.owid.io/projects/etl/guides/data-work/redirect-to-mdims/)
(source: `docs/guides/data-work/redirect-to-mdims.md`): what people do by hand, in which order, and
why. Give the user that link when you start. When a step changes here, change it there too.

## Inputs

- **Explorer slug** — matches `explorers.slug` in the grapher DB (e.g. `natural-disasters`).
- **One or more MDIM catalogPaths** — as stored in `multi_dim_data_pages.catalogPath`,
  e.g. `natural_disasters/latest/deaths#deaths`. The MDIMs must be **published in the
  DB you connect to** (their fully-expanded views are read from `multi_dim_data_pages.config`).

## DB access (confirm this *before* running)

Both the explorer and the MDIMs are read from the grapher DB via `OWID_ENV`, so the
scripts only work where that DB actually contains both the explorer and the published
MDIMs. There are three ways to point `OWID_ENV` at such a DB — **figure out which one
applies before running, and don't assume `.env.prod` exists:**

1. **Staging branch** (often easiest): prefix commands with `STAGING=1` to read the current
   branch's `staging-site-<branch>` prod-clone DB (`STAGING=<branch>` for another branch's).
2. **Production, read-only, via an env file**: prefix commands with
   `ENV_FILE=<prod creds> DATA_API_ENV=production`. Don't assume the file name — check
   what exists (`ls -la .env*`); on some machines it is `.env.prod`, on others `.env.live`.
3. **Some other credentials file**: the user may keep prod (or other) DB creds in a
   different env file — run with `ENV_FILE=<their file> [DATA_API_ENV=production]`.

**Preflight — check, then ask if needed:**

```bash
ls -la .env* 2>/dev/null          # which credentials files exist?

# Connectivity test (swap the ENV_FILE prefix for whatever applies; drop it on a staging branch):
ENV_FILE=<prod creds> DATA_API_ENV=production .venv/bin/python -c \
  "from etl.config import OWID_ENV; print('DB OK:', OWID_ENV.read_sql('SELECT 1 AS x').iloc[0,0])"
```

If no prod credentials file exists **and** you're not on a staging branch with the data,
**stop and ask the user which credentials / env file to use** (e.g. "which env file holds DB
credentials that can reach the explorer + MDIMs? Or should I run this from a staging
branch?"). Then use that file as the `ENV_FILE=` prefix for both
script invocations below. Don't hardcode credentials.

If the connection works but a query returns nothing, the scripts stop with a clear
message (explorer slug not found, or MDIM not published in this DB) — that means the DB
you reached doesn't have it, so re-check which DB you're pointed at.

## Workflow

### 1. Extract views + scaffold

```bash
.venv/bin/python .claude/skills/map-explorer-to-mdim/scripts/extract_views.py \
  --explorer <slug> \
  --mdim <ns/v/short#short> [--mdim <ns/v/short#short> ...] \
  --out ai/<slug>-mdim-mapping
```

Writes into the out folder:

- `explorer_views.csv` — `id` (1..N) + `dimension_1..M` (explorer **display** values).
- `multidim_<short>_views.csv` — one per MDIM; `id` is letter-prefixed by `--mdim` order
  (`A1…`, `B1…`, `C1…`) so ids are unique across MDIMs; columns are the MDIM dimension **slugs**.
- `_scaffold.md` — the explorer dimension legend (which `dimension_i` is which name),
  the distinct values per dimension, each MDIM's dims/choices, auto-suggested value
  matches (where a slugified explorer value equals a real MDIM choice slug), and a
  ready-to-edit `mapping_rules.py` template.
- `_sources.json` — machine-readable record of the explorer slug + dimension names and
  each MDIM's short/prefix/catalogPath/dim-slugs. Consumed by `build_mapping.py` to emit
  `mapping.json` (below); don't hand-edit it.

### 2. Write `mapping_rules.py`

Open `_scaffold.md`, then write `ai/<slug>-mdim-mapping/mapping_rules.py` defining:

- `EXPLORER_DIMENSIONS` — list naming `dimension_1..N` (copy from the scaffold; keep order).
- `MDIMS` — MDIM short names in the same order as `--mdim` (= prefixes `A`, `B`, `C`, …).
- `route(dims) -> str` — given a view's `{dimension name: value}`, return the target MDIM
  short name. For a single MDIM this is just `return "<short>"`. For several, it's a
  decision on some explorer dimension (e.g. natural-disasters routes on `Impact`:
  `Deaths`→deaths, `Economic damages (% GDP)`→economic_damages, the rest→affected).
- `translate(dims, mdim) -> dict` — return `{mdim_dim_slug: choice_slug}` for the target
  MDIM view, built from the `*_MAP` dicts. Only include slugs the MDIM actually has
  (e.g. economic_damages has no `metric` — single-choice dims are pruned from MDIM views).
- *(optional)* `DEFAULT_MDIM = "<short>"` — the catch-all target for the bare explorer URL
  (see `mapping.json` → `catchAll`). Omit it and the best-fitting MDIM is chosen automatically
  (the one receiving the most resolved views; tie-break = earliest in `MDIMS`). Set it only
  when the automatic pick isn't the MDIM you'd want a param-less explorer link to land on.

The scaffold seeds the `*_MAP` dicts with `slugify(value)` guesses. **Verify every entry** —
slugify won't catch label↔slug differences like `Decadal average`→`decadal`, `Injuries`→`injured`,
`Volcanoes`→`volcanic_activity`, or aggregate collapses like `All disasters`/`All disasters (by type)`→`all_stacked`.

### 3. Build the proposal

```bash
.venv/bin/python .claude/skills/map-explorer-to-mdim/scripts/build_mapping.py --out ai/<slug>-mdim-mapping
```

Writes `mapping_proposal.csv`, one row per explorer view:

| columns | meaning |
|---|---|
| `id`, `dimension_1..N` | the explorer view (same as `explorer_views.csv`) |
| `target_mdim`, `target_view_id` | the resolved target (`target_view_id` is the `A*`/`B*`/`C*` id) |
| `<mdim>_<dimslug>` … | wide block; only the **target** MDIM's columns are filled with the translated slugs |
| `shared_target_explorer_ids` | when >1 explorer view lands on the same MDIM view, the comma-joined list of all those explorer ids (e.g. `1,12`); empty when the target is unique |

It also writes **`mapping.json`**, the file you apply (one per explorer). The API exists:
`POST {admin}/api/multi-dim-redirects/bulk` (`handleBulkCreateMultiDimRedirects`), also
reachable from the *Bulk-create redirects from JSON* button on `/admin/multi-dim-redirects`.
This endpoint is the **only** way to apply an explorer redirect: the CSV CLI that
`map-charts-to-mdim` hands over (`createMultiDimRedirectsFromCsv`) accepts an
`/explorers/` source, but it writes no `sourceQueryParams` — so the row bakes as one
unconditional rule and every view of the explorer 302s to a single MDIM view,
per-view routing gone.
Its Zod schema deliberately mirrors this file's `catchAll` + `redirects` shape, ignores keys
it doesn't know (`sourceViewId`, `viewId`, `mdim`, `stats`, `targets`).

> **`mapping.json` has empty-valued source dimensions stripped out.** That is mandatory, not
> cosmetic: a condition is matched against the incoming URL's params, and an absent param is not
> an empty string — so a condition of `{"Period": ""}` can never match, and every view carrying
> one silently falls through to the catch-all instead of its intended target. The full view
> grid, blanks included, stays in `explorer_views.csv`. A `mapping.json` written by an older
> version of the skill kept the blanks (it came with a separate `admin_bulk_payload.json`);
> preflight blocks it until `build_mapping.py` is re-run.

Unlike the CSV (positional `dimension_N` columns, meant for a spreadsheet), the JSON carries
every identifier a redirect needs:

```jsonc
{
  "explorer": { "slug": "...", "dimensions": ["<name>", ...] },
  "targets":  [ { "mdim": "...", "catalogPath": "ns/v/short#short", "dimensions": ["<slug>", ...] } ],
  "stats":    { "total": N, "resolved": N, "unresolved": N },
  "catchAll": {                        // bare explorer URL (no query params) fallback
    "source": { "explorerSlug": "..." },
    "target": { "mdim": "...", "catalogPath": "ns/v/short#short",
                "viewId": null, "dimensions": {} }   // no params → the MDIM's default view
  },
  "redirects": [
    {
      "sourceViewId": 1,
      "source": { "explorerSlug": "...", "dimensions": { "<name>": "<value>", ... } },
      "target": {                       // null when unresolved
        "mdim": "...", "catalogPath": "ns/v/short#short",
        "viewId": "A2",                 // internal id, cross-references the CSVs
        "dimensions": { "<slug>": "<choiceSlug>", ... }
      },
      "sharedTargetSourceIds": [1, 29, 57],   // present only when >1 source shares this target
      "unresolvedReason": "..."               // present only when target is null
    }
  ]
}
```

The **source** view is identified by the explorer slug + dimension **name→display-value**
(the explorer URL query params); the **target** view by the MDIM catalogPath + dimension
**slug→choice-slug** (the MDIM URL query params). Unresolved views are kept with
`target: null` so the API can see the full picture; a consumer typically skips them.

> **An unresolved view is not a view left alone.** The endpoint reports `target: null` entries
> as `skipped`, so they get no rule of their own — and the catch-all constrains no params, so
> it matches them instead. Those URLs land on the target MDIM's **default** view, carrying the
> explorer's own params into the grapher URL, rather than on anything equivalent to the view
> that was asked for. Leaving views unresolved is a deliberate call (they may genuinely have no
> MDIM counterpart), never a no-op; preflight reports the count so it gets made on purpose.

**`catchAll` is always present**: it redirects the bare explorer URL (no query params) — and
serves as the sensible fallback for any view a consumer doesn't route individually — to the
best-fitting MDIM (see `DEFAULT_MDIM` in step 2) with **no query params**, which grapher renders
as that MDIM's default view (hence `viewId: null`, `dimensions: {}`).

> **The catch-all's destination is the only one nothing pins.** Its row stores
> `viewConfigId = NULL`, so it resolves at request time to whichever view the MDIM renders for
> an empty selection — the **first view in config order** (grapher's `filterToAvailableChoices`
> takes the first available view's choice at every dimension). Rebuilding the MDIM can reorder
> its views, or edit that view's config in place, and the bare explorer URL then lands somewhere
> nobody reviewed. Extraction records that view in `_sources.json` (not in the payload, which
> must stay byte-reproducible) and preflight **warns** when it moves. A warning, not a blocker:
> the destination is a moving reference by construction, so blocking would flip an approved
> catch-all to NOT READY on any unrelated MDIM rebuild. To pin it, give the catch-all an
> explicit target view instead.

The script prints a validation report: how many explorer views resolved, distinct MDIM
views hit per MDIM, how many rows share a target, and **FLAGS** for any explorer view that
didn't resolve to a real MDIM view (fix the rules and re-run until there are no flags).

### 4. Review

When one multidim takes over the whole explorer and should show the same thing, use the review page
in [reference/review-and-cut-over.md](reference/review-and-cut-over.md) instead: it checks every
view pair (indicators, data, config, rendered page), lists every link to swap and carries the
redirect JSON. The page below is for a topic owner approving a mapping pair by pair.

Sanity-check the flagged rows and the judgment calls (approximate type matches, aggregate
collapses, MDIM choices with no explorer source). For a topic owner's sign-off, build the
side-by-side review page: each explorer view on the left, the MDIM view it will redirect to on
the right, with approve/flag controls.

```bash
.venv/bin/python .claude/skills/map-explorer-to-mdim/scripts/build_review.py \
    --mapping-dir ai/<slug>-mdim-mapping \
    --explorer-slug <slug> \
    --mdim-slug <short_1>=<grapher_slug_1> \
    --mdim-slug <short_2>=<grapher_slug_2> \
    [--host https://ourworldindata.org] \
    [--output ai/<slug>_view_review.html] \
    [--no-coverage]
```

`--mdim-slug` maps each MDIM short name in `mapping_rules.MDIMS` to its published Grapher slug
(the `/grapher/<slug>` part of the URL, not the catalogPath). `_sources.json` records the slugs
extraction saw, and `multi_dim_data_pages.slug` has them if you have DB access; otherwise ask.
The default host is production; for MDIMs that only exist on a staging branch pass
`--host https://staging-site-<branch>`.

The script prints a coverage summary before writing the HTML: rows, distinct MDIM targets,
many-to-one collapses, unresolved rows, MDIM views never targeted. Read it; it is the fastest way
to spot a mapping gap the reviewer cannot see by eye.

What the reviewer gets: one pair at a time in iframes, the selection shown as chips above each
chart, Approve / Flag / Clear with an optional note, keyboard navigation (`←` `→`, `a`, `f`, `c`),
filters and live counts. Decisions auto-save to the browser's `localStorage`, can be mirrored to
a JSON file on disk (Chrome/Edge), and Import merges another reviewer's export. The file is
self-contained: send it directly, or publish it to vibe.owid.io with
`/owid-staff:create-vibe-app` (from the `owid-staff` plugin, auto-installed here) when the whole
team needs a link.

When the reviewer is done, ask for the exported JSON (or the auto-saved one): every row carries
`status` (`approved` / `flagged` / blank) and `note`. Approved rows are ready to wire up; flagged
rows need a second pass with the user. Corrections go through `mapping_rules.py` and a rebuild
(step 3), never through the HTML.

Gotchas:

- `localStorage` is per browser and per file path, so switching machine loses the decisions
  unless they were exported or mirrored to disk.
- Single-choice MDIM dimensions are pruned from the URLs, matching the wide block of
  `mapping_proposal.csv`; do not add them back by hand.
- Explorer URL parameters are display names (`Disaster Type=Floods`), which is what the
  `dimension_1..N` columns hold. `hideControls=true` is appended to both sides; "open ↗" shows
  the view with its controls.
- A mapping hand-made in another schema (for example a colleague's multi-block CSV) must be
  converted to `mapping_proposal.csv` plus `mapping_rules.py` first; a one-off adapter in `ai/`
  is fine.

### 5. Audit what references the explorers (ALWAYS offer; run when the user says yes)

```bash
ENV_FILE=<prod creds> DATA_API_ENV=production .venv/bin/python \
  .claude/skills/map-explorer-to-mdim/scripts/audit_references.py \
  --mapping ai/<a>-mdim-mapping --mapping ai/<b>-mdim-mapping \
  --out ai/<combined>-redirects
```

Writes `references.csv` + `references.md` across all the explorers in one pass. It resolves
each referencing URL through the rules the payload would create, so every row says which view
the reader lands on — and separates *the link had no params* from *the link names a choice the
explorer has since dropped*, which lands on the MDIM's default view and needs authoring
attention rather than a URL swap.

`scripts/scan_references.py` is the wider sweep, for the links to swap by hand: every text/JSON
column of the production DB plus the ETL and owid-grapher repos, which finds what the gdoc link
index misses (unpublished drafts, chart notes, site code). See
[reference/review-and-cut-over.md](reference/review-and-cut-over.md).

**Say this out loud:** once the redirect is live, an article that embeds the explorer shows the
catch-all target, the MDIM's **default view**, whichever view the author had picked: articles
resolve a redirected explorer by slug alone (grapher's `resolveGdocLinkTargets`). So the 🔴 rows are
swapped and republished *before* step 7, not after.

**Every article reference gets swapped, links included, as suggestions in the Google Docs**, never
as direct edits: the redirect is a safety net, not a reason to leave an old link. The procedure is
in [reference/review-and-cut-over.md](reference/review-and-cut-over.md), "Cut over on production".

**An embed shows the MDIM view without its dropdowns.** The replacement URL of a chart block
ends in `hideControls=true` (`embed_url` in find-chart-references' `reference_report.py` adds it,
replacing any other value, an old `hideControls=false` included). Text links and cards don't get it.

The report also carries a **⭐ Featured metrics** section — the one surface where this skill's
usual "a link survives the 302" reasoning inverts. A featured metric is a topic-page slot held by
URL, resolved only when Algolia indexes, matching pathname *and* exact params against published
records. So it does not survive: it empties silently once the explorer is unpublished. Hence step 5b.

### 5b. Swap the featured metrics (before the explorer is unpublished)

Work the ⭐ section of `references.md`, by hand at `/admin/featured-metrics`. These are editorial
slots, so ask whoever owns the topic before repointing their rail.

Per row — add the MDIM view under the **same tag and income group**, drag it to the old ranking,
delete the old row, then re-apply *boost in search* if it was on. One explorer view can hold
several rows: the key is (URL, tag, income group). Full procedure:
[the guide](https://docs.owid.io/projects/etl/guides/data-work/redirect-to-mdims/#featured-metrics-swap-them-before-you-apply).

**Why here and not after step 8:** from the first index after the explorer is unpublished, the topic
page is missing the metric, and nothing on the page shows it. A late swap still works, since the old
row stays in the admin with its ranking, but an unpublished explorer's row can't be added back once
deleted. The replacement is the **bare MDIM view**, not the redirect target — the admin strips
reader params on paste and never validates the dimension params.

### 6. Preflight (read-only, gated)

```bash
ENV_FILE=<prod creds> DATA_API_ENV=production .venv/bin/python \
  .claude/skills/map-explorer-to-mdim/scripts/preflight.py \
  --mapping ai/<a>-mdim-mapping --mapping ai/<b>-mdim-mapping \
  --out ai/<combined>-redirects [--record ai/<combined>-redirects/bulk_redirects.json]
```

Mirrors every validation the endpoint performs, per explorer — because it memoizes its
source-side checks and re-throws the cached rejection, so **one source-level problem fails
every entry for that explorer**. Blockers: the explorer path is already a site-redirect
source, or the *target* of one (the chain case); the slug collides with a chart's old slug; a
target MDIM is missing or unpublished; the target `/grapher/<slug>` is itself a redirect
source; two views share a source condition; the view fingerprint no longer matches the live
explorer; the payload was not built from the extraction sitting beside it; redirects already
exist that differ from the payload; or embedded references are outstanding. A **missing**
`references.csv` is a blocker too — "never looked" must not read like "looked and found
nothing".

These checks exist because **nothing else ties `mapping.json` to the run that produced
it**, and a skipped or aborted rebuild leaves a stale one in place. `build_mapping.py` checks
for duplicate conditions before writing anything, so an abort leaves the previous
`mapping_proposal.csv` and `mapping.json` together — but beside a newer extraction, with the
fingerprint check none the wiser (it validates the extraction, not the rules). Preflight
therefore checks it three ways:

- the **source conditions** against `explorer_views.csv` + `_sources.json`, which catches an
  extraction re-run with no rebuild. Every source, the catch-all's included, must also name the
  extracted explorer, and the catch-all must carry no conditions;
- the **targets** against `mapping_proposal.csv`, the file the review page is built from, which
  catches a hand edit or a file from another run — including one where only the *targets*
  changed, invisible to any source-side check. It compares what the endpoint routes on
  (`catalogPath` and the target dimensions), not just the MDIM and view id: view ids are
  positional, so another build can reuse one for a different view;
- the **catch-all** against the MDIM `build_mapping.py` would pick from this run's
  `mapping_rules.py` (`DEFAULT_MDIM`, or else the MDIM with the most resolved views in
  `mapping_proposal.csv`). No reviewed file records the catch-all, so a changed `DEFAULT_MDIM`
  with no rebuild would otherwise go unnoticed. A `mapping.json` with no catch-all at all is
  blocked too, since the build always writes one.

The reference gate is bound to live state the same way. `audit_references.py` records a
`referenceDigests` entry per explorer in `references_manifest.json`; preflight re-runs the sweep
and compares. Without that, the gate reads a CSV from an earlier run and cannot see a page that
added an embed since, or an audit folder carried over from another migration — both of which
would read as a clean audit while the redirect is about to break something live.

It also records `mappingDigests`, binding the audit to the mapping its **advice** came from.
Every replacement URL in `references.md` is derived from the mapping, so rebuilding the mapping
with different targets invalidates that advice while the explorer's own references — and so the
reference digest — stay identical. This is the one staleness with no second chance: an operator
who repoints an embed at the wrong view leaves it no longer naming the explorer, so no later
sweep can ever surface the mistake. Preflight blocks on it before the reference gate reports.

!!! note "An audit folder predating a surface reads as drifted, and should"
    The digest hashes the findings, so **adding a surface to `find-chart-references` invalidates
    every recorded `referenceDigests`**. Preflight blocks on an audit folder from before such a
    change, which is correct: it really is missing rows. Re-run `audit_references.py` rather than reading it as a bug.

**Unverifiable is a blocker, not a warning**, in every case — no extraction pair, no
`mapping_proposal.csv` or `mapping_rules.py`, no reference digest. A warning does not reach the exit code, so `Ready` would
print over a report stating in plain words that the payload's provenance is unknown. Re-running
`extract_views.py` / `build_mapping.py` / `audit_references.py` is the cheap way to clear any of
them; posting an artifact nothing backs is not.

A retired explorer whose redirects are all live reports `DONE` and exits 0. That is the
finished state, not an error. But retirement does not retire the **target** side: an MDIM that
has since been unpublished, rebuilt, re-slugged or edited in place breaks redirects that are
already in the DB, and no explorer row is left to notice it. So every target check runs for a
retired explorer too, and a slug carrying any blocker is never reported `DONE`.

Non-zero exit means **do not post anything**.

### 7. Apply — the admin bulk endpoint (GATED, production)

The order of the whole cut-over (link swaps as Google Docs suggestions, site redirects, this paste,
external embeds) is in [reference/review-and-cut-over.md](reference/review-and-cut-over.md).

> [!WARNING]
> **Creating the redirect darkens the explorer as soon as the deploy it queues goes out.** The
> paste queues a deploy (admin *Deploys*) that bakes the redirect map; from then on the redirect is
> checked on *every* `/explorers/*` request, ahead of `env.ASSETS.fetch`, so it beats the baked
> explorer page and any `_redirects` entry, and fires while the explorer is still published. There
> is no staged rollout and no bulk undo — removal is one row at a time.

Preflight reads the DB, not the site: first confirm `curl -s -o /dev/null -w '%{http_code}'
https://ourworldindata.org/grapher/<mdim slug>` returns 200. A multidim published moments ago can
still 404 until the bake, and redirects created then send every explorer URL to a 404.

Paste each `mapping.json` into *Bulk-create redirects from JSON* at
`{admin}/multi-dim-redirects`, **one explorer at a time**. Read the response
**positionally**: every `results[i].source` is the same `/explorers/<slug>` string, so index 0
is the catch-all when present and index `i` is `redirects[i-1]`. Expect
`created + skipped + errors == entries`.

Then wait for that deploy to finish and verify:

```bash
curl -sI "https://ourworldindata.org/explorers/<slug>?<one view's params>" | grep -i "^HTTP/\|^location:"
# expect 302 + location: /grapher/<mdim>?<view dims>
```

### 8. Retire the explorer, then its ETL step

**The explorer is unpublished BY HAND in the admin** (unpublish it rather than deleting it, so it can
be brought back). Removing the ETL step does
not unpublish it — the `explorers` row survives, so it keeps showing up in listings and
search. Do not flip `isPublished` in the step's `.config.yml` and re-run hoping to achieve it;
that is not the route (and no explorer config in the repo carries `isPublished: false`).

Then remove the explorer's ETL footprint — and **never delete a step without archiving it**
(see `CLAUDE.md`). Delete the step's `.py` **and its sibling `.config.yml`** (the periodic archive sweep only knows `.py`, so a config left behind stays
on disk as an orphan), remove the `dag/*.yml` entry, **commit** (the pre-commit hook runs `make check`); then run
`.venv/bin/etl archive-dag` and commit `dag/archive/*.yml` separately, since it reads *committed*
history. `git checkout` anything unrelated it sweeps in. Archive anything now orphaned
upstream — a garden step that existed only to feed this explorer — in a second round. If any of
those is a **migrated/backport dataset**, delete its now-orphaned
`snapshots/backport/latest/dataset_<id>_*` mirror files too: archiving the DAG entry leaves them
on disk, and nothing will point at them again.

> **Grep before deleting a shared explorer data step.** Some are consumed **off-DAG**, by
> scripts fetching their published catalog CSVs by URL. Those consumers are invisible to
> `.venv/bin/etl archive-dag`, so the step looks like a safe leaf when it is not. Search for its catalog
> URL first and keep it until every consumer is retired.

Track these steps with `TodoWrite` in the chat. **Do not generate a checklist file**, and
there is no `HANDOFF.md` for this skill — unlike the chart path there is no cross-team
handoff, since the same operator pastes the payload.

## What each run writes

| file | written by | contents |
|---|---|---|
| `explorer_views.csv` | extract | `id` 1..N + `dimension_1..M` (display values) |
| `multidim_<short>_views.csv` | extract | one per MDIM, ids `A1…`/`B1…` |
| `_scaffold.md` | extract | dimension legend, distinct values, auto-matches, `mapping_rules.py` template |
| `_sources.json` | extract | slugs, catalogPaths, MDIM ids/slugs/published, **`viewsFingerprint`**, `configMd5` — don't hand-edit |
| `mapping_rules.py` | **you** | routing + value translation |
| `mapping_proposal.csv` | build | one row per explorer view, wide target block |
| **`mapping.json`** | build | **the apply unit** — one per explorer, paste into the admin modal (empty source dims stripped) |
| `references.csv` / `references.md` | audit | combined across explorers, in `--out` |
| `bulk_redirects.json` | preflight `--record` | combined record; **not postable** |
| `ai/<slug>_view_review.html` | review | self-contained side-by-side HTML with approve/flag controls, for the topic owner |
| `ai/<slug>-review/` | `compare_views.py`, `scan_references.py`, `build_review_page.py` | the review page of [reference/review-and-cut-over.md](reference/review-and-cut-over.md): view checks, screenshots, `references_full.json`, `index.html` |

## Notes & gotchas

- **MDIM views come from `multi_dim_data_pages.config`** (published, fully expanded). This
  already reflects code-generated views (`group_views` aggregates) and **pruned single-choice
  dimensions** — so e.g. a `metric` that has only one active choice won't appear as a column.
- **Many explorer views can redirect to one MDIM view** — that's expected (the explorer often
  splits a concept the MDIM merges, e.g. a single-line "All disasters" total and a
  stacked-by-type view both mapping to the `all_stacked` MDIM view). `shared_target_explorer_ids`
  surfaces these so the reviewer sees the collisions.
- **An MDIM may have choices with no explorer source** (e.g. an `…_excluding_extreme_temperature`
  aggregate). Nothing redirects to those — fine, just confirm.
- Explorer dimension columns stay `dimension_1..N` (compact, and joinable to the explorer CSV);
  the name legend lives in `_scaffold.md` and in `EXPLORER_DIMENSIONS`.
- Re-running `extract_views.py` overwrites the CSVs and `_sources.json` but **not** your `mapping_rules.py`.
- `mapping.json` needs `_sources.json`; if the out folder has no `_sources.json`, just
  re-run `extract_views.py` once, then `build_mapping.py`.
- **One payload per explorer is a correctness requirement**, not a convention: the endpoint's
  schema has a single `catchAll`, so a merged file would silently drop all but one.
- **There is no bulk delete** — only `DELETE /api/multi-dims/:id/redirects/:redirectId`, one
  row at a time. A large batch posted wrongly is expensive to undo, which is why the
  preflight exists.
- **Explorer redirects never reach `_redirects`** (`getRecentMultiDimRedirects` excludes
  non-`/grapher/` sources), so there is no static-redirect fallback and no one-week window —
  they live only in the baked redirect map.
- **Matched source params are deleted from the outgoing URL and unmatched ones leak through.**
  The target view's params win; `country=`, `time=`, `tab=` ride through untouched, which is
  what a reader following an old link wants.
- **An explorer view's id is positional row order** — a re-saved TSV renumbers every id that
  `mapping_proposal.csv`, the review HTML and `sourceViewId` key on. That is what
  `viewsFingerprint` detects; `configMd5` is only a secondary signal, since it flips on any
  FAUST edit and gating on it would force a needless re-review.
- **Algolia keeps indexing the explorer until it is unpublished** (the index reads published
  explorers and ignores redirects), so it still appears in site search after the redirect exists.
- **Retiring the explorer row itself is separate** from the redirect (step 8).
