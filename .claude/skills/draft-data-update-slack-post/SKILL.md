---
name: draft-data-update-slack-post
description: >-
  Draft and post OWID's #data-updates-comms announcement of a dataset update, using snapshot DVC +
  garden metadata + staging DB queries. The announcement is a short main post (a summary under 280
  characters plus 1–3 chart PNGs) with the detailed "Message about new data update" form as a
  thread reply. Use when the user wants to announce a dataset update to the internal
  #data-updates-comms channel, fill the data-update form, or post the update announcement after
  an ETL update. Mechanical fields (producer, dates, coverage, chart count, search URL) are filled
  directly; editorial fields (why it matters, caveats, what's interesting about this update) get
  snippets the user refines. With the Slack connector, the post goes out under the user's name
  once they approve it. This is the INTERNAL Slack post only — for the public reader-facing "Data
  update" post on ourworldindata.org/latest, use /owid-staff:draft-data-update-post
  (owid/skills-private) instead.
metadata:
  internal: true
  owner: pabloarosado
---

# Data update communications draft

Draft, and post with the user's approval, the #data-updates-comms announcement of a dataset update. The skill inspects the **current branch** of the ETL repo to fill the mechanical fields and seeds the editorial fields with context the user then rewrites in their own voice.

Each announcement has two parts:

- **The main post** is what colleagues see in the channel: a short summary in the user's voice, under 280 characters, with 1–3 chart PNGs attached. It lets people see what was updated at a glance, without reading a long post.
- **The thread reply** under it carries the detailed form (questions 1–8, see "Output format"). Ed and anyone who wants the details read it there.

## Why this channel exists (read before drafting)

OWID's #data-updates-comms channel is **not** an internal "FYI I did X" log. It gives information to Ed (OWID's Head of Data and Research), who turns this input into public-facing posts on social media (Instagram, LinkedIn, X) and in newsletters.

So the form's editorial fields are written for Ed _and indirectly for the general public_ — not for the data team. A big mistake is writing them in an internal/engineer voice.

**The reframing that matters most:**

> Don't tell Ed what you'd say to your colleagues ("I updated all the WDI charts").
> Tell him what you'd say to a friend who asks what you did this week ("I updated hundreds of our charts to the latest release of the World Bank's largest dataset, called the World Development Indicators. It's a core dataset with hundreds of indicators across global development. This update added new data up to 2025 for dozens of our most-viewed charts…").

What Ed needs from each field is a **reader-centric view**: what work was done, what it changes or enables, what's interesting about the source, what it helps people understand about the world, and why anyone should care that it's been updated.

**Apply this framing when you select and phrase the editorial snippets** (see "Editorial framing" below). It guides the draft and is not copied into the output file.

## When to use

- The user says "draft the data-update comms post for X", "fill out the Slack form for X", or similar.
- After an `update-dataset` run finishes (step 9 of that skill should delegate here with `workbench/<short_name>/update-context.yml` rather than re-implement).
- After a manual update where the user wants help drafting the announcement.

## Inputs

- Preferred after `update-dataset`: `workbench/<short_name>/update-context.yml` — reuse gathered facts first, and only gather missing fields directly.
- `<namespace>/<new_version>/<short_name>` — the updated dataset (garden path).
- Optional: `<old_version>` — for "what changed since last release".
- Optional: branch name — defaults to current branch (used for the staging-site hostname).

If the user only gives a branch or no input at all, infer the dataset(s) from `git diff master...HEAD --name-only` filtered to `etl/steps/data/grapher/**` or `snapshots/**`. If multiple new datasets are touched, ask the user which one(s) the announcement covers.

## What's mechanical vs. editorial

| Slack field                  | Source                                                                                                                                                                                                     | Skill output                                                 |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| Dataset name                 | `meta.origin.title` + `meta.origin.producer` from snapshot DVC                                                                                                                                             | filled                                                       |
| Release date                 | `meta.origin.date_published`                                                                                                                                                                               | filled                                                       |
| Next release                 | producer's page (web fetch of `url_main`) — best effort                                                                                                                                                    | candidate + `[verify]` tag                                   |
| Data source                  | `meta.origin.producer`, `attribution_short`, `citation_full`                                                                                                                                               | filled                                                       |
| Coverage (years + countries) | garden table: `year.min()..year.max()`, distinct `country` count, presence of regions                                                                                                                      | filled                                                       |
| Charts affected              | staging MySQL query on `chart_dimensions` joined to `variables.catalogPath` (filter `publishedAt IS NOT NULL`)                                                                                             | filled, with size qualifier (handful/moderate/large/massive) |
| Why this matters             | seeded from `meta.origin.description` + dataset `description` + top indicator `description_short`                                                                                                          | **prompt** with extracted snippets — user rewrites           |
| Caveats                      | seeded from indicator `description_key` bullets, sanity-check workarounds (`notes_to_check.md` from update-dataset workbench), `meta.origin.description` paragraphs that mention "limitations" / "caution" | **prompt** with extracted snippets — user rewrites           |
| Anything interesting         | seeded from PR commit messages, `notes_to_check.md` resolutions, snapshot diff summary if available in `workbench/<short_name>/`                                                                           | **prompt** — user rewrites                                   |
| Chart views (1–3)            | `update-context.yml` candidates OR query staging directly using the criteria below                                                                                                                         | filled with rationale, user confirms; their PNGs go in the main post |
| Search URL                   | `https://ourworldindata.org/search?datasetProducts=<urlquote(datasets.name)>` — value is the grapher `datasets.name` field; see step 6 | filled; linked on the dataset name in the main post          |

**The editorial fields are deliberately not auto-prosed.** Slack posts in the editorial voice ("Why we have this dataset on OWID") read flat when LLM-written; the value is in the human framing. The skill's job is to surface the relevant snippets so the user doesn't have to grep for them.

## Workflow

0. **Reuse update context if available.**
   - If `workbench/<short_name>/update-context.yml` is provided or exists, read it first and use its values for mechanical fields, chart count/views, and editorial snippets.
   - Continue with the steps below only for fields missing from that context.

1. **Resolve the dataset.**
   - Parse `<namespace>/<new_version>/<short_name>` or infer from git diff.
   - Locate snapshot DVC: `snapshots/<namespace>/<new_version>/*.dvc`.
   - Locate garden step: `etl/steps/data/garden/<namespace>/<new_version>/<short_name>.py` and `.meta.yml`.
   - Locate built garden dataset: `data/garden/<namespace>/<new_version>/<short_name>` (must have been run; see Critical rules).

2. **Extract mechanical fields.**
   - Read DVC origin block via `etl.files.ruamel_load` (preserves comments if we ever write back) or just `yaml.safe_load`.
   - Load the garden dataset to get coverage:
     ```python
     from owid.catalog import Dataset
     ds = Dataset("data/garden/<ns>/<ver>/<sn>")
     tb = ds.read("<table>", safe_types=False).reset_index()
     year_min, year_max = int(tb["year"].min()), int(tb["year"].max())
     n_countries = tb["country"].nunique()
     has_regions = tb["country"].isin(REGION_NAMES).any()  # use etl.helpers.regions
     ```
   - Year/country coverage: report the range, the distinct-country count, and whether OWID-defined regions are included. Flag if the most recent year has notably fewer countries than the overall median (sparse-recent caveat).

3. **Query staging for affected published charts.**

   ```bash
   make query SQL="
     SELECT COUNT(DISTINCT c.id) FROM charts c
     JOIN chart_configs cc ON cc.id = c.configId
     JOIN chart_dimensions cd ON cd.chartId = c.id
     JOIN variables v ON cd.variableId = v.id
     WHERE v.catalogPath LIKE '%<ns>/<ver>/<sn>%'
       AND c.publishedAt IS NOT NULL"
   ```

   - Map the count to a qualifier: 1–9 = "handful", 10–49 = "moderate", 50–199 = "large", 200+ = "massive".
   - **Only count published charts.** Drafts are excluded by design — the Slack audience cares about user-facing impact.

4. **Seed the editorial fields with snippet bullets.**
   For each of "why it matters", "caveats", "anything interesting": don't write prose, write 2–6 substantive bullets. Bullets are clean reader-facing prose — **no `Snapshot description:` / `Garden description:` prefixes** in the output. Use those as internal source pointers only.

5. **Pick chart views — rank by *actual data change*, not just our intuitions about which chart is "flagship".**

   The picked views show up in the public announcement under "Here's what changed". If the underlying data didn't actually change between the old and new release, the announcement misrepresents the update. So the primary ranking signal is: **for each published chart on the new dataset, how many of its y-variables have a different `dataChecksum` than the matching variable on the old dataset?** This is the same signal Chart Diff uses.

   Run on staging (which has both old and new variables side-by-side):

   ```python
   from etl.config import OWID_ENV
   from sqlalchemy import text
   import pandas as pd

   sql = """
   SELECT c.id AS chart_id, cc.slug,
          JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.title'))       AS title,
          JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.hasMapTab'))   AS has_map,
          JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.type'))        AS chart_type,
          SUM(v_new.dataChecksum <> v_old.dataChecksum)        AS n_changed,
          COUNT(*)                                             AS n_vars
   FROM charts c
   JOIN chart_configs cc        ON cc.id = c.configId
   JOIN chart_dimensions cd     ON cd.chartId = c.id
   JOIN variables v_new         ON cd.variableId = v_new.id
   LEFT JOIN variables v_old    ON v_old.shortName = v_new.shortName
                                AND v_old.datasetId = :old_dataset_id
   WHERE v_new.datasetId = :new_dataset_id
     AND c.publishedAt IS NOT NULL
     AND cd.property = 'y'
   GROUP BY c.id
   HAVING n_changed > 0
   ORDER BY n_changed DESC, has_map DESC
   LIMIT 30
   """
   with OWID_ENV.engine.connect() as conn:
       df = pd.read_sql(text(sql), conn, params={"old_dataset_id": OLD_ID, "new_dataset_id": NEW_ID})
   ```

   Resolve `OLD_ID` / `NEW_ID` from the `datasets` table by catalogPath.

   Then rank the data-changed subset by **chart views**. Among the charts whose data actually changed, prefer the ones readers actually look at — a chart with 246 views/day and 1 changed variable is a far better announcement candidate than a chart with 3 views/day and 18 changed variables:

   ```python
   from etl.analytics.data import get_chart_views_last_n_days
   views = get_chart_views_last_n_days(chart_ids=df["chart_id"].astype(int).tolist(), n_days=30)
   df = df.merge(views[["chart_id", "views_daily"]], on="chart_id", how="left").fillna({"views_daily": 0})
   df = df.sort_values(["views_daily", "n_changed"], ascending=[False, False])
   ```

   Apply secondary tie-breakers *within* the top of that ranked list:

   - Prefer `has_map = true` — readers can find their own country.
   - Skip population-weighted variants and country-specific cuts.
   - If two charts tie on views but one has many y-vars changed (e.g. `probability-of-dying-by-age` with 18/18), that's a slightly stronger signal than "1 of 1 changed".

   **A checksum change is not "gained the new year."** A base-year rebase or in-place revision marks *every* chart data-changed, including charts whose series still end at the previous year (recipient/sector tables that only update in the producer's detailed release, series absent from a preliminary file). For releases that add a partial year, additionally verify each picked view's indicators actually reach the new year (`metadata.json` → `dimensions.years`), and prefer the chart carrying the **release's headline measure** — the one where the announcement's own numbers are visible on open — even when its traffic is low (the announcement is how it gets discovered).

   Reuse `charts.selected_views` from `update-context.yml` only if it's already been built using this views-then-checksum process (views picked by intuition produce misleading recommendations: a chart announced as updated when its data is effectively unchanged, or one that gets ~3 views a day).

   Output 1–3 as **`[<chart title>](<grapher URL>)` — <rationale that names the change>**, linking each title to its production page, `https://ourworldindata.org/grapher/<slug>` (an MDim view keeps its query string). Link to production even while the PR is open: the post goes out after merge.

   **Download each picked chart's PNG from staging**, while drafting, as a square image at full definition:

   ```bash
   curl -fsS -o <draft folder>/slack-chart-<n>.png "http://staging-site-<branch>/grapher/<slug>.png?<the view's params>&imType=square&nocache"
   ```

   `imType=square` re-lays the chart out for a square and returns it at 2160×2160. Without it, the endpoint returns an 850×600 desktop layout, which looks blurry in Slack, and no other parameter raises its resolution. Check the size before offering a PNG (`file <png>` should say 2160 x 2160). Staging already shows the new data, while production only does after merge, and the staging server is removed some time after merge, so don't wait. For an MDim view, or a chart that isn't published, use the `/grapher/by-uuid/<chart_configs.id>.png` endpoint from [`/check-chart-preview`](../check-chart-preview/SKILL.md), with the same `imType=square`. Open each PNG and check it shows the new data (the latest year, the new values) before offering it.

   **A designed image replaces that chart's export.** When a picked chart has a designed version (the /latest post's Figma image, or one made for this post), attach it instead of the staging PNG, and list its absolute path in the draft.

6. **Build the search URL.**

   The `datasetProducts` query parameter matches against the grapher **`datasets.name`** field (the dataset row's `name` column in MySQL — same value visible in the OWID admin's dataset list).

   **An update that spans several grapher datasets gets one link covering all of them:** join each dataset's `datasets.name` with `~` (`?datasetProducts=<name 1>~<name 2>`, each part `quote_plus`-encoded). Resolve every name the same way as below — companion datasets often carry titles of their own that differ from the main one's.

   The resolution order is:

   1. Garden `.meta.yml` → `dataset.title` (if set as override). **This is the most common case** — most large datasets carry a curated title like `Global Health Observatory - World Health Organization` or `World Bank Poverty and Inequality Platform (PIP)`.
   2. Snapshot `.dvc` → `meta.origin.title` (fallback).

   Resolve the value programmatically rather than guessing — query the grapher DB or read the garden YAML directly:

   ```python
   # Most reliable: grab the literal value from the prod-mirror grapher DB
   make query SQL="SELECT name FROM datasets WHERE catalogPath = 'grapher/<ns>/<v>/<short>'"

   # Or from the garden YAML
   from etl.files import ruamel_load
   meta = ruamel_load("etl/steps/data/garden/<ns>/<v>/<short>.meta.yml")
   title = (meta.get("dataset") or {}).get("title")  # falls through if missing
   ```

   Build the URL with `urllib.parse.quote_plus(title)` so spaces become `+` and parens become `%28`/`%29`. NOT the bare `producer` field — that mismatches the index. And don't put the producer's homepage URL here, even as a fallback — the Slack template specifically wants this search URL form.

   **Important caveat: the search index bakes asynchronously after a PR merge.** A correctly-formed URL can still return zero results for a few hours post-merge while the index re-bakes. If the user reports "no results", double-check the URL value against `datasets.name` first; if it matches, tell them to retry in a couple of hours. When the post goes out right after merge, say so as you hand over its link.

7. **Best-effort next-release date.**
   - Fetch `url_main` (WebFetch) and extract any phrase like "next release", "annual update", "updated yearly" near the page header. Tag the answer `[verify]` so the user knows to confirm.
   - If nothing extractable, output `[unknown — please confirm with the producer's release schedule]`.

8. **Write the draft.**
   - Output path: `ai/data-update-comms.md` by default, or `workbench/<short_name>/slack-announcement.md` when invoked from `update-dataset` step 9. The PNGs go in the same folder.
   - Use the canonical format in the Output format section below. If a field can't be filled mechanically, write `[missing — <what's needed>]` under its heading and stop.

9. **Get the user's approval.** Show the main post (with its character count), the PNGs, and the thread reply in the session, and give the file's path. In a git worktree, give absolute paths: a relative link opens the main checkout's copy, which may be a previous update's draft. The user reviews the text, rewrites what they want in their own voice, and approves it. Show any later change again before posting.

10. **Post it once the PR is merged** (see "Posting"). Standalone, after a manual update, post once the new data is live on production.

## Output format

The draft file holds the two parts exactly as they will be posted: the main post, and the thread reply with the form's questions as headings.

**Keep the file lean.** No "E.g.:" example lines, no `[filled]` / `[prompt — user rewrites]` tags, no inline framing instructions, no `_Snippets to draw from:_` / `_Candidate caveats:_` / `_Context from this PR:_` label preambles, no `text` code fences around the answers. The skill keeps the framing reminders for itself (see "Editorial framing" below).

### The main post

- **First person, in the user's voice** ("I updated…"), leading with the most interesting finding of the update and a concrete number, checked as in "Basis discipline" below. Write it plainly (`.claude/rules/plain-writing.md`).
- **Under 280 characters of visible text.** A link's label counts, its URL doesn't: count `len(re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text))`.
- **One link only, on the dataset's name**, pointing to the search URL from step 6. No chart links: the attached PNGs show the charts, and their links are in the draft file.
- **1–3 chart PNGs attached**, the views picked in step 5.

For example: `I updated our [PISA](https://ourworldindata.org/search?datasetProducts=Programme+for+International+Student+Assessment+%28PISA%29) charts with the 2025 results: the OECD averages in reading, math, and science are the lowest ever recorded.`

### The thread reply

The thread reply answers questions 1–8 of the data-update form, with each question verbatim, in bold, on its own line, and its answer under it. The form's last two questions (chart views and search link) are left out, since the main post already carries both.

The verbatim prompt headings (do **not** rephrase, abbreviate, or change punctuation):

| #   | Prompt heading (verbatim)                                                                                                            |
| --- | ------------------------------------------------------------------------------------------------------------------------------------ |
| 1   | `What dataset(s) did you update?`                                                                                                    |
| 2   | `When was this data released? When is the next scheduled release / our plan for next update?`                                        |
| 3   | `Who is the data source(s)? Is there anything our users should know about them?`                                                     |
| 4   | `What's the coverage of the data in terms of years and countries/regions?`                                                           |
| 5   | `How many charts did this update affect?`                                                                                            |
| 6   | `What does this dataset help our users understand about the world, and why is it important they know that?`                          |
| 7   | `Any important caveats or pitfalls in interpretation that users should know about this data? (optional)`                             |
| 8   | `Anything interesting to note about this update, including what you had to do? Anything else you'd like to add? (optional)`          |

The table above is the single source of truth — if the form's wording changes, update it here and nowhere else.

### Basis discipline for every number (check before drafting the main post, #6–#8, and the chart views)

Producers headline figures on *their* basis — often current prices where our charts are constant, or a measure our headline chart doesn't carry. Verify every number and ranking in the snippets against **our own charts**: a producer claim our charts contradict ("X overtook Y", a total a few percent off ours) must be explicitly attributed to the producer, made basis-robust (rounded so both bases agree), or dropped in favor of chart-native numbers. Rankings especially: enumerate the measure × price-basis combinations first — a "first time in history" headline may hold on exactly one of them. Put the reconciliation (which basis says what, what social copy may safely echo) in the *caveats* field for Ed; keep reader-facing framing chart-native.

### Editorial framing (internal — do **not** copy into the output file)

Before drafting fields #6, #7, #8, apply the framing in "Why this channel exists", with a concrete number where possible. The agent uses this framing to _select_ and _phrase_ the snippets; the framing itself is never written into the output.

### Snippet selection per editorial field

- **Why does this matter (#6)** — pull 3–5 short bullets that, taken together, answer "why do we have this data on OWID at all?". Draw from `meta.origin.description`, garden dataset description, and top indicator `description_short`; rephrase into clean prose.
- **Caveats (#7)** — pull 2–4 bullets surfacing real interpretation pitfalls. Draw from indicator `description_key` bullets, sanity-check workarounds, and methodology notes. Skip if there are no load-bearing caveats.
- **Interesting (#8)** — pull 3–6 bullets describing concrete findings or noteworthy events captured in this update (new policies, reversals, changed countries). Draw from `editorial_context.interesting_update_snippets` in `update-context.yml`, commit messages, and resolved workarounds. Phrase them as reader-facing facts, not engineering notes.

### Exact draft file structure

```markdown
# Data update announcement — <dataset name>

Source: `<ns>/<new_version>/<short_name>` · Branch: `<branch>` · Generated: <iso datetime>

## Main post

<summary in the user's voice, with [<dataset name>](https://ourworldindata.org/search?datasetProducts=<urlencoded dataset title>)>

Characters: <n>/280

Attach, in this order:

1. `<absolute path>/slack-chart-1.png` — [<chart title>](<production grapher URL>) — <rationale that names the change>
2. `<absolute path>/slack-chart-2.png` — [<chart title>](<production grapher URL>) — <rationale that names the change>

## Thread reply

**What dataset(s) did you update?**
<Dataset title — Producer>

**When was this data released? When is the next scheduled release / our plan for next update?**
Released: <date_published>. Next: <best-effort or "unknown — …">.

**Who is the data source(s)? Is there anything our users should know about them?**
<producer>. <citation_full or attribution_short, trimmed>.

**What's the coverage of the data in terms of years and countries/regions?**
Covers <year_min>–<year_max>, <n_countries> countries<, plus OWID regions if applicable>. <Sparse-recent-year flag if applicable.>

**How many charts did this update affect?**
<N> published charts (<size qualifier>)<; if update-context.yml lists published explorers/MDims, fold them in too — e.g. "10 published charts (moderate), plus 3 explorers and 1 MDim">.

**What does this dataset help our users understand about the world, and why is it important they know that?**
- <substantive snippet>
- <substantive snippet>
- <substantive snippet>

**Any important caveats or pitfalls in interpretation that users should know about this data? (optional)**
- <caveat snippet>
- <caveat snippet>

**Anything interesting to note about this update, including what you had to do? Anything else you'd like to add? (optional)**
- <interesting snippet>
- <interesting snippet>

---

## Pending mechanical follow-ups

- <only if any — e.g. "next release date is best-effort", "verify producer's release cadence", source-of-truth caveats>
```

**Strict rules:**

- Do not paraphrase the prompt headings — they must match the form character-for-character.
- No code fences around answers — they sit as plain prose under each heading.
- Editorial fields (#6, #7, #8) carry snippet bullets, not paragraphs. They are what gets posted, so the user reviews and rewrites them in their own voice before approving.
- Snippet bullets must be substantive prose, not labelled quotes. Drop source prefixes like "Snapshot description:" — the user shouldn't see them.
- Optional sections (#7, #8) keep their `(optional)` suffix.
- Notes about scope corrections, source-of-truth caveats, or branch-version mismatches go **below the thread reply** under a `## Pending mechanical follow-ups` section, never inside the posted text.

## Posting

**When.** Post once the PR is merged, so readers who click through see the new data. Write the draft and get the user's approval earlier (for `/update-dataset`, right after the QA sign-off), so posting is only sending. Post only the text the user approved.

**Bring the draft up to date at merge.** Anything the draft describes as coming after merge ("will be retired and redirected") has now happened or not: check each one, then change its tense. For a retired chart, `curl -s -o /dev/null -D - https://ourworldindata.org/grapher/<old-slug>` should return a 301 or 302 whose `location` is the new chart. If it returns a 404, tell the user before posting, rather than posting that it redirects. Send a GET, as that command does, never `curl -I`: the site answers HEAD requests for grapher pages with a 404, live charts included.

**No attribution line, on either part.** The main post and the thread reply never carry the "Written by … at the wheel" line, whatever CLAUDE.md's "Team" section says about Slack posts in general. That rule exists so readers don't take an agent's words for a human's. Here the user reads both parts, approves them, and sends the main post themselves, so the words are theirs, as with the /latest post. The main post is a single short message for colleagues to skim, and a bot disclaimer would only make it look busy and cluttered. Don't add the line back, not even to the thread reply the agent posts.

**Check access first.** Call `slack_search_channels` with the query `data-updates-comms` (the channel ID is `C0A8P7H0HC2`). If the Slack tools aren't available, or the call fails because the connector isn't signed in, use the fallback below.

**With access:**

1. Save the main post as a draft in the channel: `slack_send_message_draft(channel_id="C0A8P7H0HC2", message=<main post>)`. The connector can't attach files, and Slack can't add images to a message once it's sent, so the user sends it: tell them to open the draft from the channel link the call returns, drag in the PNGs (give their absolute paths, in order), and send it. If the call fails with `attached_draft_exists`, the user already has a draft in that channel: ask them to send or clear it, and never write over it.
2. When the user says it's sent, find it: `slack_read_channel(channel_id="C0A8P7H0HC2", limit=10)`, the newest message from the user whose text matches the summary, and take its `ts`. If none matches, ask for the message's link (`p1234567890123456` → `1234567890.123456`).
3. Post the thread reply: `slack_send_message(channel_id="C0A8P7H0HC2", thread_ts=<ts>, message=<thread reply>)`. Slack caps a message at 5,000 characters. When the reply is longer, split it between two questions and post the parts in order.
4. If the update has a /latest post, post one more reply in the same thread with only a link to its Google Doc: `**Data update announcement** ([Google Doc](https://docs.google.com/document/d/<doc id>/edit))`. Don't paste the post's text: it lives in the Doc and keeps changing there.
5. Give the user the link to the post.

**Without access**, hand over the file and tell the user to post the main post with the PNGs attached, then paste the thread reply under it. Slack's message box doesn't render Markdown when text is pasted into it, so tell them to link the dataset name by selecting it and pasting the search URL onto it, and give the thread reply with plain question lines and `•` bullets, plus the /latest link line from step 4 when there is a /latest post. Add one line: once they connect Slack in their claude.ai connector settings, the agent can do the posting next time.

## Critical rules

- **Never invent dates, producer names, or chart counts.** If the source is missing or stale, mark `[missing]` and stop on that line — don't paper over a gap.
- **Published charts only** for the chart count. Same rule as `update-dataset` step 8 — and the same for the other surfaces it records: only explorers with `isPublished=1` and MDims with `published=1` (from `charts.explorers` / `charts.mdims` in `update-context.yml`) count toward the announcement. Note unpublished/draft ones under `## Pending mechanical follow-ups`, not in the answer.
- **Don't write the editorial fields as prose.** The user explicitly does not want LLM-voiced "Why we have this data" text — that's exactly the part the human wants to write themselves. Output snippets, not prose — and never generic prose ("This dataset offers important insights into…"), including in the optional caveats / interesting-notes fields.
- **Post nothing the user hasn't approved.** They approve the main post and the thread reply together, and they send the main post themselves (see "Posting"). The connector can't edit or delete a message once it's sent, so a wrong reply stays until the user fixes it by hand. When a request leaves a reply's content open ("add a reply with the announcement"), show its exact text and wait for a yes before sending.
- **Use `urllib.parse.quote_plus`** (not `quote`) for the search URL — the search page expects `+` for spaces in `datasetProducts`.
- **Always run from a green garden build.** If `data/garden/<ns>/<ver>/<sn>` doesn't exist, tell the user to run the garden step before retrying. Don't fabricate coverage from the snapshot alone — the garden output is what matters for the Slack post.

## Things to avoid

- Don't tout the dataset's full indicator count when OWID publishes only one or a few of its indicators. Size claims to what we actually chart — "302 indicators" reads as overselling when the update affects one published chart. Mentioning the count in internal-facing fields is fine only when it's genuinely load-bearing for Ed.
- Don't fold this skill into `update-dataset` — keep it standalone so users can invoke it after manual updates too. `update-dataset` should gather reusable facts in `update-context.yml` and step 9 should delegate here, not duplicate the Slack rendering logic.

## Related

- `.claude/skills/update-dataset/SKILL.md` step 9 — the orchestrator entry point that should call this skill.
- `/owid-staff:draft-data-update-post` (owid/skills-private, auto-installed here) — what happens **next**. This skill's Slack post is the input to the public "Data update" post on ourworldindata.org/latest; that skill either reads the Slack message directly or, inside `/update-dataset` (its optional step 9b), reads `update-context.yml` plus the `slack-announcement.md` this skill produced. Two different artifacts: an internal post with the form in its thread here, a reader-facing mini-post there. Don't draft the `/latest` post from this skill. Note that the `/latest` skill declines to post when OWID covered the same data publicly less than six months ago — **that cooldown does not apply here**. This Slack post goes out on every update regardless, because its audience is internal and its job is to tell colleagues, and Ed, what changed. The `/latest` post is optional: `/update-dataset` suggests it, and the user decides.
- `.claude/skills/edit-faust-metadata/SKILL.md` — reuses the same grapher-channel metadata patterns for chart-view selection.
