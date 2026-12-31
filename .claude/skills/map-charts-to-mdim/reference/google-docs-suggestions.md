# Swap the links in the Google Docs, as suggestions

Do this once the MDIM is live (`/grapher/<slug>` returns 200), with the `references.csv` of a fresh
`audit_references.py` run, since docs change between the review and the cut-over. Every Google Doc
link gets the new URL as a suggestion, so the user keeps control of the text and of republishing.

## What needs the user's approval

- Adding the link swaps as **suggestions** is the one standing exception: do it without asking, once
  the MDIM is published. Never a direct edit, never accepting a suggestion, never republishing a doc.
- **Anything else on production** (redirects, featured metrics, other gdoc edits, unpublishing a
  chart), **tagging or notifying anyone else**, **posting to Slack** and **contacting anyone outside
  OWID**: ask first, every time, and wait for a yes that names the action. Draft the message; the
  user sends it. Approval covers that one action. It does not carry over to the next chart or step.

## Per doc

With the Google Docs connector (if it isn't connected, ask the user to run `/mcp` and pick
"claude.ai Google Docs"):

- `read_doc` the doc (a large one is saved to a file);
- build the requests:

  ```bash
  .venv/bin/python .claude/skills/map-charts-to-mdim/scripts/gdoc_suggestions.py \
    --doc <read_doc output> --references ai/<...>-mdim-mapping/references.csv --out <requests.json>
  ```

  A URL written as text is replaced, a link target is restyled to the new URL with its text kept (a
  guided-chart `#guide:` link keeps its prefix). Unpublished drafts are included, since they publish
  whatever links they hold. It searches every tab with its footnotes, and lists what it can't swap:
  NOT FOUND (a reference not in the doc), SKIPPED (inside an open suggestion) and UNMATCHED (a link
  the references don't cover, e.g. in a tab the site's copy lacks). ALL CHARTS lines (a chart in a
  topic page's All charts block) need nothing: the block drops unpublished charts. Tell the user
  about every NOT FOUND, SKIPPED and UNMATCHED line: those links stay on the old chart until someone
  swaps them by hand;
- `update_doc` with those requests and `writeControl: {"requiredRevisionId": <from the file>,
  "writeMode": "SUGGEST"}`. A revision mismatch means the doc changed since the read: read it again.
  Never send without `"writeMode": "SUGGEST"`: the default edits the doc.

## Report

Read one doc back to check the changes show as suggestions (`suggestedInsertionIds`,
`suggestedTextStyleChanges`). Then give the user the table from
`suggestions_table.py <every requests.json sent>` (`--exclude <documentId>` for a doc held back):
"All N docs", a `Doc | Changes` row per doc linking to it, grouped by page type with the most changes
first, and `(don't "Accept all")` on a doc that already had other suggestions. Below it, list the docs
left alone and why. The user accepts the suggestions and republishes each doc. References that aren't
Google Docs are not touched this way. After the user has republished, re-run the audit.
