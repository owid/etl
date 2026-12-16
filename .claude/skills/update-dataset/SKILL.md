---
name: update-dataset
description: End-to-end dataset update workflow with PR creation, snapshot, meadow, garden, and grapher steps. Use when user wants to update a dataset, refresh data, run ETL update, or mentions updating dataset versions.
allowed-tools:
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/progress.py:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py status:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py start:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py compare:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py checks:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py preflight:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py schedule:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py downstream:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py archive:*)"
  - "Bash(.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py handoff:*)"
metadata:
  internal: true
  owner: paarriagadap
---

# Update Dataset (PR → snapshot → steps → grapher)

Use this skill to run a complete dataset update: keep a live progress checklist, run the fact check and the step-7 audits as background agents while the update goes on, and pause for user approval only when something needs attention.

This page is the spine: the rules for the whole run, when to pause, and a table that routes each step to its file in [`reference/`](reference/). Read the section of a step when you reach it, not whole files or files up front: `status` names it with its lines. Before editing this skill, read [reference/maintaining.md](reference/maintaining.md).

**Resuming, or after a compaction:** run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py status <short_name>`. It prints what the run has settled, the first open checklist item and the section to read for it; re-read this page, then that section. Before starting a background agent (the fact-check lanes, the step-7 audits), check whether one is still running or already wrote its report, so it isn't started twice. Tick items with `scripts/progress.py tick <short_name> <id> --evidence "…"`.

## Inputs

- `<namespace>/<old_version>/<name>`, a bare `<short_name>` (resolved through the DAG), or several short names for a grouped update on one branch and PR (`start` takes them all: one workbench each, one combined `etl update`). An optional trailing argument names the working branch.
- How each form is resolved, and what to read before running `etl update` (the scheduled-issue body, companion datasets): [reference/etl-update.md](reference/etl-update.md), "Inputs".

Assumptions:
- All artifacts are written to `workbench/<short_name>/`.
- Persist reusable update facts to `workbench/<short_name>/update-context.yml` as they are discovered. This is the canonical context artifact for the PR description, review handoff, and `draft-data-update-slack-post`.

## The checklist

The items are in [checklist.md](checklist.md), in the order the work is done; `progress.py init` copies them into the workbench, so read them there.

**Every checklist item is mandatory.** When an item names a skill, run that skill; a partial hand check doesn't count. An item done only in part is ticked with `--partial "<what wasn't done>"`, which keeps it listed until it is finished. Skip an item only on the user's explicit request, and list the skip in the PR's open items.

**Track it with the script, not from memory.** `.venv/bin/python .claude/skills/update-dataset/scripts/progress.py init <short_name>` copies these items into `workbench/<short_name>/progress.md`. Close each one with ` | evidence: <artifact, link or reason>` (an `N/A` needs its reason). Every check you tell the user you'll run goes in that file's "Added during this update" section the moment you say it. `progress.py check <short_name> --before handoff` lists what is still open among the items above the `handoff` checkpoint, plus every added item, and exits with 1 until nothing is: run it before the QA hand-off, with `--before merge` before saying the update is ready to merge, and with no flag after the merge. It also fails when `progress.md` lacks an item this checklist has (an update resumed on a file from an older version of this skill): copy those items in.

**A later change reopens the checks that read it.** When you change chart configs (type, selection, FAUST, links), metadata text or the data after an audit ran, run that audit again on the changed surfaces: the style check, the contrast with the producer's documentation, the fact check, and the hardcoded-years, empty-entity and referencing-prose audits. `progress.py check` lists the closed audits whose files or inputs changed since, until each is run and ticked again. It can't see a chart config edited on staging: after such an edit, `progress.py reopen <short_name> 6b-docs 7-years 7-entities 7-prose`. Reopened audits are due before the merge: `--before handoff` lists them without failing.

Persistence:
- Keep `workbench/<short_name>/progress.md` current through `scripts/progress.py` (see above): tick each item with its evidence as you finish it. Write the user's decisions and sign-offs down the moment they give them (`tick`, or `update-context.yml`): a compaction keeps only what is on disk.
- **Log lessons in `workbench/<short_name>/lessons.md` as you hit them** (what you expected, what happened, the rule). Fold them into skills only when the user asks, and only lessons that would change what a future run does (apply this bar yourself, then list the changes per skill for the user); a quirk of one dataset goes in a `# NOTE:` in that dataset's step files instead. For each lesson, **re-read the target skill on `master` first**. If existing text already covers the point, sharpen that text in place. Add new text only when nothing covers it: one or two sentences stating the rule and its condition (CLAUDE.md, "Write skills and this file as rules, not history"), with anything longer (a procedure, a query) in a reference file next to the skill.

## Checkpoints — when to pause

**Default: keep going.** Stop only at the two yeses and the sign-off ("The order of the work"), or when a condition below is met.

**Stop and ask at once only when the work can't go on without the answer.** A decision that can wait goes in the hand-off message. These can't:
- The `etl update` dry run (`bump`, step 1) bumps more than the dataset's own chain (another dataset's steps, companions, or `--direct-only`): `bump` says so; approve the set before `bump --apply`
- A step fails and the fix is ambiguous (multiple reasonable approaches, or you're unsure of the correct one)
- Data structure changed significantly (columns removed/renamed, large row count drops, schema changes that may affect charts)
- Every snapshot file is byte-identical to the old version's (`compare snapshot` says so): check the producer's newest channel for a later release, then ask whether the update is still worth doing
- Country harmonization has new unmatched countries that need manual decisions
- The snapshot needs credentials you don't have, or a manual download that the user's Chrome can't do either
- Indicator upgrade had imperfect matches (< 100% similarity) that need human review
- The producer's documentation for the new release is missing, insufficient or inaccessible (`.claude/rules/producer-documentation.md`)
- Anything that could silently break charts or lose data
- The PR is ready to merge: merge only on the user's explicit word

**Don't stop for:**
- Routine assertion count updates (just update them and note in the summary)
- Clean step runs with only row increases
- Expected warnings (SettingWithCopyWarning, known unmapped territories)
- Straightforward filename/version reference updates

## The order of the work

**The first message of every update is the brief (0b):** how the dataset is structured, the documentation with links and what each covers, a suggestion to read it, and which documents couldn't be opened. It goes out before any question, so you both work from the same sources; it may ask for a file only the user can get.

1. **Every check that can lead to a decision comes before the question.** The data steps, the fact check, the audits and the Anomalist pass all finish, then one message asks everything. A check run after the answers brings a second round.
2. **Edits stay uncommitted until the user says yes; then commit and push together.** They see uncommitted edits in their editor, and a commit that isn't pushed shows nowhere. `pr commit` without `--apply` lists what is ready. `pr open` is the exception: it commits what `etl update` copied. A run usually needs two yeses: when the data steps are done (staging needs the push), and after the user's review. The second covers the archive's commits too.
3. **While the user reviews, only rebuild and compare** (`compare garden --rebuild-new`), refresh staging when an edit changes a chart, and do the lookups for the announcement and the producer message.
4. **After the second yes, the slow checks run once, on the final version:** the push, the reopened audits, and one Codex round (marking the PR ready starts it), followed by `/babysit-pr` in a background agent. Write the drafts meanwhile. A finding that changes the data or a text goes back to the user.

## Messages to the user

The user follows an update between other work. A message carries what they need to decide, or to trust the data, and fits on one screen. Write one for the 0b brief, at a checkpoint, at a hand-off, or when something unexpected turns up (an outdated article, a page that can't be read); not after each step.

- **Open with the result,** in a sentence.
- **The data, the first time you report it:** the new period, two or three headline values, how many earlier values changed and the largest change, and what was added, dropped or flagged, by name.
- **Decisions, as a numbered list after the facts:** only what the user alone can settle. Each is one or two lines: the question in words that need no background, and your recommendation with its reason in a clause (none on the QA sign-off, which is the user's own look). A question inside a paragraph gets missed.
- **Decisions that can wait go in one message, the hand-off:** the reader-facing fixes (6b-docs, the fact check), the charts to approve, whether to remove the old version (`[archive]`), and what to do with other datasets that still read it (`[downstream]`).
- **Before long work, say what you'll do and one time for all of it,** and whether the user must wait: 30 to 40 minutes from the source files to the hand-off, about 10 from the sign-off to ready to merge. No times per activity, none for short work.
- **Say at once when a producer's page can't be read live** or came from an archive, with its link (`.claude/rules/producer-documentation.md`).
- **Look before saying what readers see:** open the chart, live and on staging, in its default view. Quote a comparison with the same measure on both sides.
- **Don't ask what has one sensible answer** (a typo): do it, and say so in a few words. Reader-facing fixes still need the user's agreement, so ask for them as one decision: link the full list, and name only those that change what a reader sees or understands.
- **Facts, not the story:** no commands, commit hashes, how you verified something, or how a tool misbehaved (log that in `lessons.md`, and mention the file once, when the run ends). A mistake that reached something outside this update gets a sentence: what happened, and that it's fixed.
- **Only what's new since your last message,** apart from the reminders below.
- **Close with "Still open", in every message that has any:** one line each for what no later step of the checklist will pick up, until it's settled. That is a decision from an earlier message, something only the user can do (a setting in the production admin, a reply to a producer), a published article with outdated text, a check nobody has made or an item ticked `--partial`, or work put off to another PR. Leave out what a later step covers (the release check, deleting the old files, the announcement). Keep the same list in the PR body, and build it from there and the audit reports, not from memory.
- **One line for all the checks that came out clean or N/A,** by name.

## Workflow orchestration

Work through the steps in the order of the checklist. The step ids are the ones other skills point at (`§5c`, `step 7`).

The stage column names `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py <stage> <short_name> …`, with the rest after the short name: `compare snapshot` is `update_step.py compare <short_name> snapshot`. A stage runs the mechanical part of its steps, keeps what it settles in `workbench/<short_name>/run.json`, writes its full result to the workbench and prints what's left for judgment. A write to a shared place (the DAG, the staging or wizard database, a commit, a push, the PR) waits for `--apply`; local rebuilds (`etlr --force --only`), `checks sanity`'s flag flip, which it reverts, and `schedule`'s `git pull` of the owid-issues checkout don't. The reference file says why each check exists and how to judge what it reports.

| Step | What it settles | Stage | Read at that step |
|---|---|---|---|
| 0, 0b | Workbench and checklist; the first message: how the dataset is structured, what to read, a provisional structure verdict | `start <dataset>` | [etl-update.md](reference/etl-update.md) |
| 1 | `etl update` | `bump`, then `bump --apply` | [etl-update.md](reference/etl-update.md) |
| 2 | Draft PR and work branch, opened before any fix so that the fixes show as changes | `pr open --apply` | [etl-update.md](reference/etl-update.md) |
| 1a-bis, 1b, 1c, 1d | `dataset.owners`; outdated practices; the catalog of carried-over notes and sanity checks | (`bump --apply` ran their checks) | [etl-update.md](reference/etl-update.md) |
| 3 | Snapshot run and comparison; the producer's documentation for the new release | `etls` (see the file), then `compare snapshot` | [snapshot.md](reference/snapshot.md), and [source-quirks.md](reference/source-quirks.md) by producer |
| 4, 5 | Meadow and garden: run, fix, diff, summarize; new indicators | `compare meadow`, `compare garden --rebuild-old`; `--rebuild-new` after each edit | [data-steps.md](reference/data-steps.md) |
| 5b, 5b-bis | What the sanity checks say on the new data; checks the step lacks | `checks sanity` | [sanity-checks.md](reference/sanity-checks.md) |
| 5c, 5d | Country harmonization audit; region-provider drift | `checks harmonization`, `checks regions` | [harmonization.md](reference/harmonization.md) |
| 6, 6a | Grapher step; each carried-over note re-evaluated against the new data |  | [data-steps.md](reference/data-steps.md) |
| 6b, 6c | Typos, style and clarity; the contrast with the producer's documentation; changelog; mandatory fields, `.dvc` freshness and links | `preflight` | [metadata.md](reference/metadata.md) |
| 6c-bis | Adversarial review, as two background lanes |  | [fact-check.md](reference/fact-check.md) |
| 6d | The scheduled issue in owid-issues | `schedule` | [scheduled-issue.md](reference/scheduled-issue.md) |
| Committing and pushing | What is ready, the user's yes, then commit and push; the PR description | `pr commit`, then `pr commit -m … <paths> --apply`; `pr body` | [pr-and-review.md](reference/pr-and-review.md) |
| 7 | Admin edits pulled into ETL; indicator upgrade on staging; MDims; narrative charts; charts that pin their own FAUST | `staging upsert --apply`, `staging map --apply`, `staging upgrade --apply`, `staging verify` | [indicator-upgrade.md](reference/indicator-upgrade.md) |
| 7, audits | The shared surface sweep; hardcoded years; empty entities; referencing prose; static images | (`staging verify` runs the sweep) | [staging-audits.md](reference/staging-audits.md) |
| 7, Anomalist pass | Anomalist's candidates added to the fact check |  | [fact-check.md](reference/fact-check.md) |
| 10 | Codex review, once, after the sign-off | `/babysit-pr` | [pr-and-review.md](reference/pr-and-review.md) |
| Downstream dependency check, Silent-breakage check | Consumers still on the old version; what a repoint changed in them; a long-lived branch | `downstream` | [downstream.md](reference/downstream.md) |
| Removing the old version & reordering the DAG | Archive the old DAG entries, move the new ones into their slot; the old files go last | `archive`, `archive --scope` | [archive-and-reorder.md](reference/archive-and-reorder.md) |
| Final QA hand-off | What changed in each chart; the decisions; the QA links and the 5 most-viewed pages; the gates before merging; after the merge, production and the articles | `handoff`, then `handoff production` | [qa-handoff.md](reference/qa-handoff.md) |
| 8, 9, 9b | `update-context.yml`; the Slack announcement; the optional /latest post; closing the tracking issue | `handoff context --apply` | [announcements.md](reference/announcements.md) |
| Producer issues | The log, kept all through the update, and the message to the producer |  | below, and [producer-issues.md](reference/producer-issues.md) |
| Not a drop-in version bump | A renamed dataset, a new schema, a changed indicator set |  | [restructure.md](reference/restructure.md) |

Where a group of steps has "Guardrails and tips", they close its reference file.

**Fewer turns.** Each turn re-reads the whole conversation, and a run has hundreds. Send calls that don't depend on each other in one message (reads, searches, status checks), and run anything that takes more than about a minute in the background while you go on with the next step: `etl archive-dag`, `make unittest`, the waits on CI and on Codex.

**Delegating.** The `snapshot-runner` and `step-fixer` subagents named in steps 3 to 6 are optional: hand them a step when its output (a long file comparison, a repair that takes many runs) would crowd this conversation.

## Producer issues

Problems in the producer's data surface all through an update: the snapshot diff, sanity checks, harmonization, both fact-check passes, data-diff, the user's QA. Collect every one in `workbench/<short_name>/producer-issues.yml` the moment it appears, and before the merge offer one message to the producer built from them. The procedure, and the script that runs its checks, are in [reference/producer-issues.md](reference/producer-issues.md). Its rules:

- An entry goes in a message only when the raw snapshot carries the problem (ours are fixed in the step, never sent) and every kind of producer documentation was searched for an explanation: methodology, codebook, country notes, release notes, and the notes and flags inside the data file. An explained problem is not sent; a partly explained one goes as a question quoting the passage. `producer_issues.py check` enforces both.
- Look for earlier reports first (the repo, owid-issues on the dataset and its topic page, Slack, Gmail), so a known problem goes out as a follow-up.
- Find the contact in this order: OWID's Notion producer contacts table, a contact the producer publishes for the data (email, then form), the authors' own published addresses. Never guess an address. When the contact isn't in the table yet, suggest adding it, and add it only on the user's yes.
- Claude drafts and never sends: the draft goes to `workbench/<short_name>/producer-message.md` and the reply, with a Gmail draft on request.

The files a run leaves in the workbench are listed in [etl-update.md](reference/etl-update.md), "Artifacts (expected)".

## Example usage

- With an explicit branch:
  - `update-dataset irena/2026-07-28/renewable_power_generation_costs update-irena-costs`
