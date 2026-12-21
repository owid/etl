# Steps 6b and 6c: metadata quality, coverage and links

Done when: checklist items `[6b]`, `[6b-docs]`, `[6b-changelog]`, `[6c]` are closed with evidence (`scripts/progress.py check <short_name>`).

Contents:

- 6b) Metadata quality checks — run after all ETL steps are built
- 6c) Indicator metadata coverage, dataset block, and link verification
- Guardrails and tips

## 6b) Metadata quality checks — run after all ETL steps are built

Run all the checks below on the newly built garden and grapher datasets so every issue surfaces together. Each skill writes results to the terminal; fix what comes up before moving on. These read the text **as authored**; seeing it **as rendered**, on every chart, MDim view and explorer view each edit lands on, is Metadata Diff in the final QA hand-off below.

- **Typos** — `/check-metadata-typos` scoped to the current step. Run on each of the new `.meta.yml` files (garden first, then grapher) and the new snapshot `.dvc` files; give the skill that list, so it doesn't stop to ask for a scope. Accept or skip each suggested fix.
- **Jinja spacing and style guide** — `/check-metadata-style` on the grapher step. A mechanical pass first catches template artifacts like doubled spaces or stray newlines that only appear after Jinja rendering; then it audits user-facing fields (title, subtitle, description_short, display.name, presentation.*) against OWID's Writing and Style Guide. Rules live in `.claude/skills/check-metadata-style/STYLE_GUIDE.md`, so no Notion access is usually needed — the skill checks the file's `Last synced from Notion` date; when it is more than two weeks old, an update notes it as an open item and audits with the committed copy, since the refresh is a PR of its own. A sweep across a `.meta.yml` (a find-and-replace) leaves the producer's quotes alone: exclude every definition used in `description_from_producer` before it, and diff those definitions against the previous commit after it, restoring any change.
- **Clarity for a general audience** — read every user-facing field with non-specialist eyes. The other two skills enforce structure and style; this one judges whether the text is *understandable*.
- **Contrast the carried-over text with the new documentation** — `etl update` copies every `.meta.yml` and `.dvc` field verbatim, so read each indicator's text against the documentation found in step 3 (`workbench/<short_name>/producer_docs.md`; methodology, what's new) and propose a fix, citing the passage, for each claim that is wrong, stale or missing a caveat (`.claude/rules/producer-documentation.md`, "Contrast what's already written"). For the metadata you write or change, tell the user and the PR description which documentation each indicator's text rests on and where in it, or that it is inferred from the data (same rule, "Say what the metadata rests on"). Do the same for the FAUST, legend labels and links of every published chart on the dataset, read from the staging chart configs (`preflight` lists each one's own title, subtitle, note and time bounds), since admin-authored text never passes through the `.meta.yml`. These are proposals: list them with the passage they rest on, and apply them only once the user agrees. Ask in the hand-off message, which gathers such decisions (SKILL.md, "Messages to the user"), unless a fix changes what an earlier step should do. Make an agreed DoD (details on demand) fix on the PR's staging server, not in the production admin unless the user asks for that edit there, and list it in the PR body: the merge's chart sync copies it to production, skipping any DoD that production changed after the staging server was created.
- **Before changing a term** that repeats across indicators or charts, look for the decision behind it, and check which indicator each chart uses: `/edit-faust-metadata`, "Before rewording a repeated term".
- **Before rewriting what is measured,** open every document of the producer's that is still unread and bears on it (`producer_docs.md`, and the links of their resources page, not only those in our files), and test the claim on the entities that behave differently, not only on the largest.
- **Dimension sweep** (dimensional indicators only) — a sentence written for one breakdown renders on all the sibling views, where the view's own filtering can make it false: a caveat that the data doesn't control for X is wrong on the variant grouped **by** X, a scope word like "all employees" overclaims on a variant filtered to a subgroup, a sentence about a toggle is wrong on views that exist for only one choice of that dimension. Render the text per dimension value (the grapher channel already has it flattened) and read each output as a reader of that chart. Prefer qualifying the wording so it holds everywhere over adding a Jinja branch. Full version: check 5 of the canonical suite in `/generate-metadata`.

### Clarity checklist (do manually, no skill yet)

OWID readers are not domain experts. Walk each indicator's user-facing fields and flag anything that requires inside knowledge to parse.

| Field | Clarity check |
|---|---|
| `title` / `presentation.title_public` | A non-specialist should know what the indicator measures from the title alone. Expand acronyms unless universally known (skip GDP; expand GWIS, MFI, SDG, IHME). Don't cram units into the title. |
| `description_short` | One or two short sentences: what the metric is and what it covers. Plain words, per `.claude/rules/plain-writing.md`. The chart subtitle is short by design — no run-on or stacked clauses. |
| `description_key` | Free-form markdown prose (paragraphs; sub-lists only where they help). Each paragraph or bullet should land a distinct, useful fact. Skip filler ("this dataset is widely used"); prefer substantive caveats (coverage gaps, methodology limits, what counts/doesn't count). |
| `display.name` | Short legend label. Reads naturally on a chart axis/legend; doesn't restate the title. |
| `presentation.grapher_config.note` | Concise footnote, ≤1 sentence ideally. |
| `.dvc` `origin.description` | Shown in the Sources tab. `etl update` copies it verbatim from the previous version, so reread it on every update rather than trusting it. It should describe the data product in a few plain paragraphs (`.claude/rules/plain-writing.md`, and its guidelines in `schemas/definitions.json`). Producer text that is factual but badly written — long, citation-heavy, repeating the producer, carrying staff credits, legal disclaimers or stale counts — gets rewritten, not just trimmed. |

Flag and rewrite when you find:
- Acronyms or technical terms that aren't expanded the first time they appear
- Sentences that only make sense if you already know the data source
- Quantitative claims with no unit context (e.g. "burned area" without "in hectares" surfacing somewhere in the user-facing text)
- Inconsistent terminology between indicators in the same dataset (e.g. "wildfires" in one, "vegetation fires" in another)
- Wording that fails the talk test in `.claude/rules/plain-writing.md` (e.g. "anthropogenic emissions" → "human-caused emissions")
- Methodology-attribution claims ("following guidance from <agency>…") — open the cited link and confirm it actually says that. Agencies revise methodology, so a claim that was defensible when written can be stale now, the cited page may never have contained the guidance at all, and the 6c link check only proves the URL resolves, not the claim
- Coverage claims that describe our filters, not the source: check the years and entities in the raw file before describing them, and question filters that drop source data
- Scope qualifiers present in the origin title but absent from user-facing text — if the source is "**Private** Construction" / adults-only / market-exchange-rate-only, `description_short` and `description_key` must say so; the citation line alone doesn't reach readers
- Examples that can go stale: a country, year or figure named where the general case would do (`.claude/rules/plain-writing.md`, "No examples that can go stale")
- Text that repeats what the reader has already read — a `description_key` bullet restating another bullet, `description_short`, or the title at the same level of detail. Unpacking `description_short` in the first bullet (full definition, how it's measured, what's included) is exactly what the panel is for; saying it again in other words is padding. Propose merging it into the bullet that already covers the ground, or dropping it

When a phrasing is ambiguous, propose a concrete rewrite — don't just flag it. Rewording a `description_key` bullet in place is yours to do; deleting or merging one is a proposal. List each bullet you'd remove with the reason, in the reply and the PR body, and keep it until the user agrees.

If any skill rewrites a `.meta.yml`, re-run the affected step so the built catalog reflects the edits. **Add `--grapher` when the affected step is on the grapher channel** — without it the local catalog is updated but staging stays stale, so the step 7 indicator upgrade sees the old text.
```bash
# garden / meadow:
.venv/bin/etlr <channel>/<namespace>/<new_version>/<short_name> --force --only
# grapher:
.venv/bin/etlr grapher/<namespace>/<new_version>/<short_name> --grapher --force --only
```
Then re-run the relevant check to confirm zero remaining violations.

## 6c) Indicator metadata coverage, dataset block, and link verification

The other quality checks catch *content* issues; this step catches *missing fields* and *broken URLs* before they reach review.

**Snapshot DVC freshness.** `etl update` clones the previous snapshot's `.dvc` content verbatim except for `date_accessed`. Always re-check `date_published` and the year in `citation_full` / `attribution` under `snapshots/<ns>/<new_version>/*.dvc` — they will otherwise silently ship the old version's values. Set `date_published` to the producer's real release date when discoverable; otherwise copy `date_accessed`. Bump the year in `citation_full` and `attribution` to match. The license is cloned too: open the producer's terms page and confirm `license.name` and `license.url` still match it, since a label carried over from an earlier version can name terms the producer never granted. A license-only edit doesn't reach a grapher DB that already holds the origin (`Origin._upsert_select` in `etl/grapher/model.py` matches every field except `license`), so staging keeps the old license until another origin field changes.

- **Citation year vs `date_published` year.** After setting both, check whether the year inside `citation_full` / `attribution` matches `date_published`'s year. If they differ, confirm it's intentional before shipping: it's legitimate when the producer labels the release by *edition* rather than publish date (e.g. UN IGME's "2025 report" published `2026-03-17` → `citation_full` `(2025)`, `date_published` `2026`), but otherwise it's a stale citation. When the gap is deliberate, leave a one-line note for the reviewer so they don't re-flag it.

- **`Last-Modified` header as `date_published` source.** When the producer's page states no release date (common on fully JS-rendered sites like the IMF Datamapper), the download URL's HTTP `Last-Modified` header is a defensible source — it's the server's own timestamp for the file, not an inference. Corroborate it against a release-named filename (e.g. `…Dec 2025.xlsx` + `Last-Modified: Fri, 12 Dec 2025`) and note the provenance when reporting to the user.
- **Stale producer description on a JS-rendered page.** If the `.dvc` `meta.origin.description` is producer text that may have changed but the page is an SPA shell (static HTML empty, WebFetch 403s, Wayback archives only the shell), don't burn time probing API endpoints and don't rewrite the producer's text to match the data — the blurb can legitimately lag their own releases. **Ask the user to paste the page text from their browser**, then diff it against the existing `.dvc` text and apply only the substantive changes. Clipboard pastes flatten typography (curly quotes → straight, en-dashes → hyphens) — keep the existing typographic punctuation unless the words themselves changed.

**`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py preflight <short_name>` runs the mechanical half of this step:** the `.dvc` against its old twin, the mandatory fields below on the built grapher dataset, the links and anchors, numbers in prose carried from the old version, and the published charts' own text, whole. It leaves draft charts out and says how many. It writes `workbench/<short_name>/preflight.md`.

**Mandatory fields per indicator.** For every indicator in the garden `.meta.yml`, confirm these are set (either on `definitions.common` or per-indicator):

| Field | Notes |
|---|---|
| `title` | Per-indicator |
| `unit` | Common is fine |
| `short_unit` | Common is fine |
| `description_short` | Per-indicator |
| `description_key` | Non-empty (markdown prose, or legacy bullet list); usually common |
| `processing_level` | `minor` or `major` |
| `presentation.topic_tags` | At least one tag |
| `display.numDecimalPlaces` | Common is fine |
| `display.tolerance` | Common is fine — chart tolerance for missing years |
| `display.name` | **Per-indicator** legend label. The data page title is the first one set of `title_public`, `grapher_config.title`, `display.name`, `title`, so a short label (e.g. "Women") needs `title_public`. Check each `DisplayNameWarning` in the grapher build log; some datasets rely on it on purpose (IVS) |
| `presentation.attribution_short` | **Set explicitly** — does NOT inherit from the origin's `attribution_short` (MySQL `variables.attributionShort` stays `NULL` if it's only on the origin). Place under `definitions.common.presentation` for the common case. |

Conditional: if `processing_level: major`, every indicator with that level must also have `description_processing`. Keep `processing_level: minor` as the common default and override to `major` only on indicators that have a `description_processing` field — don't blanket-set `major` on the common block and then leave country-level proportions without their own processing note.

Not mandatory (skip if you don't need them): `presentation.title_public` (unless `display.name` is a short label, see above), `presentation.title_variant`, `presentation.attribution`.

**A per-indicator `display:` block replaces the common one instead of merging** (only `presentation` and `grapher_config` merge key by key; see `_merge_variable_metadata` in `lib/catalog/owid/catalog/core/yaml_metadata.py`). Repeat the common keys you need, e.g. `numDecimalPlaces` when adding `tolerance`.

**Dataset block.** Garden `.meta.yml` must include `update_period_days`:
```yaml
dataset:
  update_period_days: <N>
```
This controls the auto-update cadence. Even when the rest of the `dataset:` block is empty, **never strip `update_period_days`** — leave the block in place with just that field.

**Link verification.** Run a HEAD request on every URL in the new `.dvc` and `.meta.yml` files (all channels — meadow `.meta.yml` files matter when they exist). Anything non-2xx is a *signal*, not a guaranteed break — always double-check before acting:
`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py preflight <short_name>` checks every one, in parallel, from the files' non-comment lines (markdown and punctuation stripped from each URL), and runs a Wayback lookup on each failure as evidence.
The check sends `User-Agent: Mozilla/5.0`, which sometimes coaxes a real response out of Cloudflare-fronted hosts, but it doesn't always work — see the next note.

**`curl` non-2xx ≠ broken.** Cloudflare-fronted sites (notably `ourworldindata.org`) can return **404** to curl on URLs that work fine in a browser, depending on edge-node routing, IP geolocation, and cached state. Before treating a 4xx as a real failure:

1. **Re-check with `WebFetch`** (the built-in tool). It uses a different code path and a `Mozilla/5.0` UA that Cloudflare usually accepts. A `200` with a coherent page body is authoritative — trust it over curl.
2. **If `WebFetch` also fails**, sanity-check the Wayback Machine. `web.archive.org` is itself not fetchable by `WebFetch` — query the availability API with curl instead: `curl -sG "https://archive.org/wayback/available" --data-urlencode "url=<url>"` (the `--data-urlencode` matters: interpolating a raw URL truncates the lookup at the first `&` and can false-clear a broken link). **A capture is historical evidence, not a live-link check** — read the snapshot `timestamp`: a capture from the last few days supports the bot-blocking hypothesis; an older capture proves nothing about today (the producer may have retired the URL since).
3. **No automated check is decisive — a suspected-broken link always ends at flag-and-ask.** curl, `WebFetch`, and Wayback only accumulate suspicion: a missing Wayback capture is **non-evidence** (plenty of live URLs were simply never archived), and a double curl+WebFetch failure can be bot-blocking (hosts like BLS block both curl *and* WebFetch while serving browsers fine), so never clear a link on Wayback evidence alone. The only decisive test is a real browser — offer to open the URL in the user's Chrome through the Claude in Chrome extension, or ask them to open it — so report the evidence trail (statuses, capture date or absence) and **ask before rewriting any external link in metadata**. Replacing a working link with a "safer" alternative because of a false-positive is worse than leaving the original. Apply the same restraint here as the global "Checkpoints — when to pause" section.

Fix any genuinely-non-2xx hit on `url_main`, `url_download`, `license.url`, or URLs referenced from `description` / `description_key` before continuing. The check strips trailing markdown and punctuation (`)`, `.`, `,`, `;`, `:`, `>`, and the `_` or `*` of emphasis around a link) so URLs inside `[text](url)` or `_[text](url)_` aren't reported as broken because of a stray closing paren, and keeps a closing paren the URL itself opened.

**Links in chart configs.** The step files don't hold every link a reader clicks. For every published chart on the dataset, read `relatedQuestions` and the links in `note` and `subtitle` from the staging config (`AdminAPI.get_chart_config(id)`), and check that each one resolves and that its target is the chart its text describes (a "counted over a whole year" link must open the flow-count version of the same chart, not another indicator's). Fix a wrong target on staging, so it rides Chart Diff. If the staging server isn't up yet, read the same charts' production configs, and make any fix on staging once it is.

**Anchor fragments — HTTP 200 can't validate them.** Servers ignore everything after `#`, so `https://ourworldindata.org/poverty#key-insightsfdd` (broken anchor) returns the same 200 as the real `#key-insights`. For every checked URL that carries a fragment, run a second pass against the page *body*:
`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py preflight <short_name>` runs this pass, skipping non-DOM fragments and matching `id`/`name` attributes literally.
- **Skip non-DOM fragments** (the check does): anything containing `=` (scroll-to-text `#:~:text=`, Google Sheets `#gid=…`, PDF `#page=…`) or `/` (hash-route state, whether slash-prefixed `#/dashboard` or not — e.g. FAOSTAT's `#data/FBS`), plus `#!…` hashbangs — none correspond to an element `id` and all would false-alarm. Real anchors are heading slugs and never contain `=` or `/`.
- **`NO-ANCHOR` is a signal, not proof** — same epistemics as the curl false-404 note above. Two false-positive modes: the page renders its anchors client-side (the raw HTML lacks the `id`), or curl got a Cloudflare challenge page instead of the real body. Confirm before flagging: check the fetched body is the real page (grep for `</html>` and a plausible `<title>`), then ask `WebFetch` whether the page has a section/heading matching the de-slugged fragment (`key-insights` → "Key insights") — OWID heading anchors are slugged headings, so heading-text presence is the authoritative check.
- **On a confirmed missing anchor** the reader still lands on the right page, just at the top — fix the fragment (grep the body's `id="` values for the nearest real anchor) or drop it. Apply the same restraint as above: **flag and ask before rewriting** — the section may exist under a different slug, or the page may not have rebuilt yet.

**Verification.** After editing, re-run the affected step (with `--grapher` if grapher) so the catalog reflects the changes. Then confirm `presentation.attribution_short` actually landed:
`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py preflight <short_name>` checks it on the built grapher dataset, with the other mandatory fields.
Or after the staging upload:
```bash
.venv/bin/python -c "from etl.config import OWIDEnv; print(OWIDEnv.from_staging('<branch>').read_sql(\"SELECT shortName, attributionShort FROM variables WHERE catalogPath LIKE %(p)s\", params={'p': '%<ns>/<v>/<short_name>%'}))"
```

## Guardrails and tips

- **Programmatic metadata: still curate the charted indicator(s).** When a dataset's indicator metadata is generated in code (titles/units inferred from source names), the indicators actually used in charts deserve an explicit per-indicator block in the garden `.meta.yml` — `description_short`, `description_key`, `display` — layered on top (YAML merges per-field, so code-set fields like `description_from_producer` survive). Ground the bullets in the producer's codebook/methodology PDF rather than inferring from the data: the codebook yields the precise scope, the exact numerator/denominator, and caveats you won't guess (e.g. WWBI approximates the EEA 2004–2018 public sector from industry classifications). Leave a `# NOTE:` in the YAML explaining the programmatic/curated split for the next maintainer.
- **Grep metadata prose for numbers carried from the old release.** Validated fields are covered by checks; *prose* numbers in `description_key`/descriptions (country counts, category counts, year ranges) are not. After a revision that changes panel composition, `rg` the new `.meta.yml` for the previous release's counts. The mirror of this check for *published content* that cites the dataset is the referencing-prose audit in step 7.
- **Grapher `.meta.yml` only when it adds something**: the grapher step inherits everything via `default_metadata=ds_garden.metadata`, so drop the grapher `.meta.yml` if it only duplicates the garden values. Keep it only for genuine grapher-side overrides.
- **Per-indicator description_processing reads better than a generic shared note**: when an indicator is derived (combined-categorical buckets, regional aggregates, computed counts), spell out *that indicator's* derivation. Reusing named definitions for shared boilerplate is fine; just compose them into per-indicator sentences rather than dropping a single generic note across all indicators.
- **`description_key` in `definitions.common` propagates only to indicators without their own list**: if you want a bullet to appear on every indicator, either keep it on `common.description_key` and don't define per-indicator lists (it inherits), or prepend it explicitly to each per-indicator list (treats it as a "first bullet" pattern).
