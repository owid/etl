---
paths:
  - "etl/steps/**/*.meta.yml"
  - "etl/steps/viz/**/*.yml"
  - "snapshots/**/*.dvc"
---

# Producer documentation behind metadata

This rule applies whenever you create, update or edit a dataset, and whenever you write, edit or verify its metadata: the snapshot `.dvc` origin, the garden `.meta.yml` (titles, units, `description_short`, `description_key`, `description_processing`, `description_from_producer`), and chart, MDim and explorer text. Every metadata skill follows it.

The documentation has two jobs: it fills the metadata you write, and it is the yardstick for the metadata that already exists.

## Find the latest documentation first

Before writing or judging a sentence, look for the producer's documentation of the release you are working with:

| Source | Often called | What it settles |
|--------|--------------|-----------------|
| Dataset page | the landing page (`url_main`): "about", indicator descriptions, notes | what the dataset is, coverage, cadence, often the definitions too |
| Methodology | methodology, technical notes, sources and methods, definitions | what each indicator measures, units, how it is estimated, coverage |
| Indicator definitions | indicator pages, metadata or "definition and measurement" boxes, glossary, series notes, notes under a table or figure | what exactly each indicator measures, its unit and caveats: the passage to cite for its `description_short` and `description_key` |
| Codebook | codebook, data dictionary, variable list, readme, a notes sheet inside the file | what each column and code means, how missing values are marked |
| Main report | flagship report, publication, paper | context, the producer's own reading of the data, the citation they ask for |
| What's new | release notes, changelog, revisions, "what's new in this edition" | what changed since the previous release: revisions, new or dropped indicators, method changes |

Where to look: start with `.venv/bin/python .claude/skills/fact-check-dataset/scripts/prepare.py <ns>/<version>/<short_name> --context claims` (`--context snapshot` before any step exists), which fetches every link in the `.dvc`, the metadata and the step code at once, plus the documents linked from the dataset page, and saves them as text under `ai/fact-check/<ns>/<version>/<short_name>/docs/`. Then look for what it lacks: the dataset page and the pages it links to; the data files themselves (readme or notes sheets, PDF metadata); the repository page (Zenodo, OSF, Dataverse, GitHub); the producer's publications page; a web search for the producer, dataset and year. Fetch with curl, then WebFetch, and read PDFs with the Read tool.

**When a page can't be read live, tell the user at once, with its link.** Then open it in their Chrome through the Claude in Chrome extension (or a headed Playwright Chrome, `channel="chrome"`), without waiting to be asked, all such pages in one batch. Chrome is also the way to a file that a script can't download. When Chrome can't open a page either, give the user the link so they can read it or download the file.

**Don't turn to the Wayback Machine on your own.** A copy can be older than the page, and reading it hides that nobody read the page itself. `prepare.py` doesn't look there unless it is run with `--archive`, which is for pages that nobody could open, once the user agrees. What it finds is marked `archived`, and text that rests on it stays "to confirm".

Save each page's text into the dossier with `.venv/bin/python .claude/skills/fact-check-dataset/scripts/fetch_docs.py <dossier> <link> <file>`, which says what differs from an earlier copy. The file is the page's text, or a document downloaded with the browser (PDF, Word, Excel); `--add` takes one the dossier doesn't list, such as a codebook. Do this before contrasting the metadata, not at the end. A real browser gets past a 403 or a bot check, renders JavaScript, can follow the page's links, and can read charts embedded in iframes (a Flourish chart's data is in its `flo.uri.sh/visualisation/<id>/embed` page).

**Make sure it is the latest.** The document's edition or year must match the data you are ingesting. A methodology labeled for an earlier edition, or dated before a revision of the method, is stale: look for the newer one. On an update, the links carried over in the old `.dvc` and `.meta.yml` point at the previous edition, so search again instead of reusing them.

**Record what you found**, one line per source: link and edition, or "not found", or "not accessible" with the reason. For the indicator definitions, say where each indicator, or group of indicators, is explained (page, section, box or sheet). A workflow that writes or edits metadata shows the list to the user as links in its first message, with what each document explains, a suggestion to read them, and the ones that couldn't be opened, so the user knows where to read up and which sources the text will rest on. It puts the list where it keeps its notes: the PR description for dataset work. A review or audit that only checks metadata records the list in its report instead (Part 0 of a `/fact-check-dataset` report, the review's findings), without a briefing of its own.

**Say what the metadata rests on.** When you hand over metadata you wrote or changed, say for each indicator (or field, where they differ) which source it comes from and where in it: the document and its section, table or page, e.g. "`description_key`: report, 'Definition and measurement' box, p. 164". Mark the rest as inferred from the data, or as unverified, so the reader knows which text to check. Before citing a passage, read your new text against it as you would existing text (next section): cite it only when it supports the claim.

**Snapshots need less.** A `.dvc` origin usually needs only what the dataset page says. When the page covers the fields you are writing, it is enough: look for the other sources only for what it leaves open, and note which ones exist for the later steps. The full search applies from the garden metadata onward.

## Contrast what's already written

Once the documentation is in hand, read the existing text against it, not only the fields you are filling: the `.dvc` origin, the `.meta.yml` fields, `description_from_producer`, chart, MDim and explorer text, and the Details on Demand (DoDs) that text links to. DoDs live in the grapher database, so no diff shows them: list them with `.venv/bin/python .claude/skills/fact-check-dataset/scripts/collect_dods.py <ns>/<version>/<short_name>`, and fix one in the admin's DoD editor on the branch's staging server, which chart-sync copies to production on merge (unless production edited that DoD after the server was created). Look for text that is:

- **wrong**: the documentation contradicts a definition, unit, scope or coverage claim;
- **stale**: it describes an earlier edition's method, or a "what's new" item has made it outdated;
- **missing**: the documentation gives a caveat or definition the reader needs, and the text leaves it out.

For each finding, propose a concrete rewrite and cite the passage it rests on. Make the fix through the skill's usual edit path (`/edit-faust-metadata` for shared or user-facing text, with its blast-radius check). Text you couldn't check against any source stays as it is, listed as unverified, not rewritten.

## When to ask the user

Ask the user before writing metadata that depends on a source, rather than filling the gap by inference, when:

- **you can't find it**: for example, no methodology that defines the indicator, or no codebook that says what a column means;
- **what you found is not enough**: too thin to fill the fields, an older edition than the data, silent on the indicators in scope, or contradicting the data;
- **you found it but can't open it**: a paywall, a login or registration form, a 4xx in Chrome too, a PDF that won't parse, a file behind a request form.

For a snapshot, ask only when a `.dvc` field depends on the missing source.

Ask once, in one message: for each source, what you found (link and edition), what is missing or inaccessible (with the URL and the error), and which fields it blocks. Ask the user to share the file or link, or to confirm that it doesn't exist. Where the skill already has a checkpoint with the user, put the question there instead of adding a stop, and keep working on whatever doesn't depend on the answer. A background agent that can't ask lists these items in its report for the caller to raise.

If the user confirms a source doesn't exist, write only what the data and the sources you have support, and flag the fields you had to infer in the review or PR description.
