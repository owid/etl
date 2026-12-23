# Review page and cut-over, for a multidim that replaces a whole explorer

`SKILL.md` covers the mapping, the reference audit, the preflight and the redirects. This file
covers what goes around them when one multidim takes over an explorer and has to show the same
thing: a review page that checks every view pair, the exhaustive list of links to swap, and the
order of the production cut-over.

The team's guide, with what people do by hand, is
[Redirecting explorers and charts to MDIMs](https://docs.owid.io/projects/etl/guides/data-work/redirect-to-mdims/).

All paths below are relative to this skill's `scripts/` folder.

## Never without the user's explicit approval

Ask first, every time, and wait for a yes that names the action:

- **Tagging or notifying anyone else**: requesting a PR review, assigning someone, or writing an
  `@handle` in a PR body, comment, commit message or issue. Write a suggested reviewer as a plain
  name until the user approves the tag.
- **Posting to Slack**, in any channel or DM, including drafts. Give the user the text, and they
  post it.
- **Anything on production**: redirects, featured metrics, gdoc edits, unpublishing the explorer.
  The one standing exception is the link swaps below: once the multidim is merged and published,
  add them to the Google Docs as **suggestions**, without asking. Never a direct edit, never
  accepting a suggestion, never republishing a doc.
- **Contacting anyone outside OWID**, such as the sites that embed the explorer. Draft the
  message; the user sends it.

Approval covers that one action. It does not carry over to the next explorer or the next step.

## A multidim that exists only on staging

A new multidim lands unpublished, and `/grapher/<slug>` on staging stays 404 until the site is
baked again (the next push rebuilds staging). Publish it on staging with `PATCH
<admin_api>/multi-dims/<id>` `{"published": true}` (assert the host is a staging one first), and
meanwhile review it at the admin preview URL that `etlr` prints. Run `SKILL.md` steps 1–3 against
the staging DB, since the multidim exists only there.

To preview the gdoc swaps on staging, edit the staging DB copy of each doc: `GET
<admin_api>/gdocs/<id>` (no `contentSource`, so it reads the DB, not Google), replace the URLs in
the JSON, `PUT` it back. Saving a published doc re-bakes its page on staging. Never edit the
Google Doc for a staging preview: it is shared with production. To try a grapher branch there,
`ssh owid@<staging host>`, check the branch out in `~/owid-grapher`, and `pm2 restart admin`;
the server stays on that branch afterwards.

## Explorer features a multidim doesn't have

- **Text below the explorer** (`wpBlockId`) and its **download link** (`downloadDataLink`): they
  go in `<short_name>.explorer.md` next to the multidim's step (see `/create-chart`, "Multidim
  shown as a data explorer"). Draft the file with `explorer_text_draft.py <slug>`, then cut what
  the multidim page already covers ("Explore more of our work" link lists: the page shows
  Research & Writing) and drop a download link that points at a stale copy of the data. Ask the
  user before cutting prose, and before dropping the file altogether.
- **Entity picker columns** (`pickerColumnSlugs`): no multidim equivalent. Ask the user how to
  handle it; don't drop it silently.

## Review page (the user signs off here)

One review page per explorer, served by a local app and updated at each later stage. Build it as
soon as the multidim is on staging:

```bash
S=.claude/skills/map-explorer-to-mdim/scripts
R=ai/<slug>-review M=ai/<slug>-mdim-mapping P=<prod env file>
.venv/bin/python $S/compare_views.py --mapping-dir $M --staging <branch> --prod-env-file $P --out $R
.venv/bin/python $S/scan_references.py --mapping-dir $M --prod-env-file $P --out $R --grapher-repo <owid-grapher clone>
.venv/bin/python $S/build_review_page.py --review $R --mapping-dir $M --payload-env staging --stage review [--notes $R/notes.json]
```

- `compare_views.py` checks every view pair: indicators and display names (TSV vs multidim
  config), `dataChecksum` and `metadataChecksum` (production vs staging), the full grapher config
  (production `/explorers/<slug>.config.json` vs the staging view's full config, schema defaults
  dropped), and what readers see (header, footer, tabs, active tab, map legend labels and colors)
  on both pages rendered headlessly, on the default tab and the other main tab, with screenshots.
- **The rendered pages are the ground truth.** The explorer's served config (and its
  `explorer_views` configs) are lossy: they drop or invent settings the page doesn't show (color
  schemes, stray bins, `hideAnnotationFieldsInTitle`). A config difference whose rendered check
  passes can be explained in `notes.json` (`{"config:<field>": "why"}`); a rendered, indicator,
  data or metadata difference gets fixed in the multidim, never explained away. Re-run until every
  view is "Match".
  Explorer features no view check covers (a text block, a picker, a related question) go in
  `notes.json` as `carried:<feature>` or `dropped:<feature>`; the page lists them under "What
  changes from the explorer". An unpublished multidim is compared on its admin preview
  (`/admin/grapher/<catalogPath>`), since grapher serves `/grapher/<slug>` only once published.
  It stops early if the multidim page or a view config isn't served yet: wait for the bake, or
  (config 404 right after a fresh staging server came up) re-run the upload with `--force --only`.
  After the merge, `--staging production` re-checks the multidim on production.
  When the multidim already existed on production, staging serves each view's config from
  production's file store, so the rendered pages show the old version: a rendered difference
  whose config is right in the staging DB waits for that post-merge re-check.
- `scan_references.py` is the exhaustive link list: every text/JSON column of the production DB
  (history and analytics tables skipped and listed), plus `git grep` of ETL and owid-grapher. It
  finds what the gdoc link index (`audit_references.py`) misses: unpublished drafts, chart notes,
  indicator metadata, site code. Each hit gets its new URL from the redirect rules and an edit
  link. It repairs old links that the live explorer already misreads (a value glued to the next
  param, a renamed dimension, a combination the explorer doesn't have, a dimension the link leaves
  out), so the new URL lands on the view they meant. Copy `references_full.json` to
  `references_baseline.json` before any swap: the page then marks each link swapped or still to do.
  A link whose suggested URL is wrong goes in `link_overrides.json` (a list of
  `{where, old_url, new_url, note}`): the page shows that row with the right URL. Add
  `"reopen": true` when the wrong URL was already swapped in, to show the row as to do again.
- Serve it with the local app, in the background, and give the user the link:

  ```bash
  .venv/bin/python $S/review_app.py   # http://localhost:8771/ lists every ai/*-review folder
  ```

  It embeds the production explorer and the staging multidim as live iframes (an artifact
  can't: it blocks iframes, and an https page can't frame the http staging server), with a switch
  to the screenshots. It rebuilds the page on every request, so re-running a script shows on
  reload. `build_review_page.py` also writes a static `index.html` with screenshots, for sharing
  with someone who can't reach staging. Rebuild with the new `--stage` at every later stage.
  The hub also lists explorers with no review folder yet, from `ai/migration_status.json`:
  `in_progress` entries (`status`: `queued`, `porting` or `awaiting-review`, plus `prs`, `views`,
  `note`), `on_hold` (`reason`, `link`) and `migrated_without_review`.

The page has: the checks summary, the explorer and multidim side by side with one set of
dimension controls, a matrix of every view, the links to replace, the dimension-by-dimension
mapping, and the redirect JSON. It reads the preflight verdict from `<review>/preflight.txt`:
save the output of `preflight.py` there, or the page says the JSON is not ready to paste.

## Announce and merge

If the user wants a Slack sign-off, draft it and hand it to the user, who posts it. It carries
the attribution line from CLAUDE.md, what readers see change, where the explorer shows up (from
the review page), what goes away, and the review page link. Put a terse summary, without internal
links, in the PR body (the repo is public). Request a review only once the user says so.

Merging creates the multidim on production **unpublished**: the user publishes it in the admin.
`/grapher/<slug>` then takes a few minutes to go live; poll until it returns 200.

## Cut over on production

In this order, because the redirects darken the explorer, published or not, as soon as the deploy
they queue goes out:

1. **Links.** Once `/grapher/<slug>` returns 200, re-run `scan_references.py` (docs change
   between the review and the merge) and rebuild the page with `--stage links`. Then add every
   Google Doc link from "Links to replace" to its doc as a suggestion, so the user keeps control of
   the text and of republishing. Per doc, with the Google Docs connector (if it isn't connected,
   ask the user to run `/mcp` and pick "claude.ai Google Docs"):
   - `read_doc` the doc (a large one is saved to a file);
   - `gdoc_suggestions.py --doc <that file> --references <review>/references_full.json
     --out <requests.json>` builds the requests: a URL written as text is replaced, a link
     target is restyled to the new URL with its text kept (a guided-chart `#guide:` link keeps its
     prefix). Unpublished drafts are included, since they publish whatever links they hold. It
     searches every tab with its footnotes, and lists what it can't swap: NOT FOUND (a reference
     not in the doc), SKIPPED (inside an open suggestion) and UNMATCHED (an explorer link the
     references don't cover, e.g. in a tab the site's copy lacks). ALL CHARTS lines (a chart in a
     topic page's All charts block) need nothing: the block drops unpublished charts. Tell the user
     about every SKIPPED and UNMATCHED line: those links stay on the explorer until someone swaps
     them by hand;
   - `update_doc` with those requests and `writeControl: {"requiredRevisionId": <from the
     file>, "writeMode": "SUGGEST"}`. A revision mismatch means the doc changed since the read:
     read it again. Never send without `"writeMode": "SUGGEST"`: the default edits the doc.

   Read one doc back to check the changes show as suggestions (`suggestedInsertionIds`,
   `suggestedTextStyleChanges`). Then give the user the table from
   `suggestions_table.py <every requests.json sent>` (`--exclude <documentId>` for a doc held
   back): "All N docs", a `Doc | Changes` row per doc linking to it, grouped by page type with the
   most changes first, and `(don't "Accept all")` on a doc that already had other suggestions. Below
   it, list the docs left alone and why. The user accepts the suggestions and republishes each doc. References that aren't Google Docs (site redirects, legacy
   WordPress, repo files) are not touched this way. Featured metrics go through `SKILL.md` step 5b
   with the topic owner. After the user has republished, re-run `scan_references.py`: no reference
   that loses its view on redirect may remain, and check the live pages (they re-bake a few minutes after
   the DB changes).
2. **Site redirects** that end on `/explorers/<slug>` (admin `/site-redirects`): repoint them to the
   multidim, so they don't chain.
3. **Redirect JSON.** Re-run `SKILL.md` steps 1–3 against production (the payload carries each
   view's config id, which differs from staging), then `audit_references.py` and `preflight.py`.
   Rebuild the page with `--payload-env production --stage redirects`: only that version of the
   JSON is pasteable. Then apply as in `SKILL.md` step 7, and poll a few views with
   `curl -s -o /dev/null -w '%{http_code} %{redirect_url}'` until they return 302, including one
   with a `country=` param to check it is carried over.
4. **External embeds.** Run the referrer query from [external-embeds.md](external-embeds.md) and
   give the user the sites, with the multidim embed that replaces each. Their iframes keep working
   through the redirect.

## After the explorer is retired

The user unpublishes the explorer in the admin (unpublish, don't delete, so it can be brought
back); its ETL footprint goes as in `SKILL.md` step 8. Then:

- Rebuild the review page with `--stage retire`.
- Refresh the count of links the migrations corrected (old explorer links that showed the wrong
  view): run `link_repairs_report.py --root ai` from the worktree whose `ai/` links every review
  folder, and republish `ai/link_repairs_report.html` to the same report page, so its link stays
  the same. Its "Dead links" section lists links that open a view other than the one meant, from a
  browser check: `check_link_landings.py --review <review> --multidim-url <multidim page>` opens
  each old link on the live explorer and its new link on the multidim, and compares the chart
  titles. Run it before the swap (the multidim's admin preview while it is unpublished): a link it
  still lists as dead after the swap needs a hand-made URL.

Close the report with what is still open: unchecked views, features handled by dropping
something, embeds or featured metrics not yet swapped, external sites not yet told, the
retirement PR, and anything you didn't verify.
