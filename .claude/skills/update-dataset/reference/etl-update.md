# Starting the update: inputs, pipeline brief, `etl update`, PR

Done when: checklist items `[0-inputs]`, `[0-workbench]`, `[0b]`, `[1]`, `[1a-bis]`, `[1b]`, `[1c]`, `[1d]`, `[2]` are closed with evidence (`scripts/progress.py check <short_name>`).

Contents:

- Inputs
- 0) Initial setup
- 0b) Pipeline refresher — brief the user before changing anything
- 1) Run ETL update command (`bump` stage)
- 1a-bis) Add yourself to `dataset.owners` in the new garden `.meta.yml`
- 1b) Check for outdated practices (check-outdated-practices skill)
- 1c) Catalog `# NOTE:` / `# TODO:` comments in the copied step files (don't resolve yet)
- 1d) Detect sanity-check logic in the copied step files
- 2) Create PR and work branch (`pr` stage)
- Artifacts (expected)

## Inputs

**Run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py start <dataset>`** (a `<namespace>/<old_version>/<short_name>`, or a bare short name). It settles what this section and steps 0 and 0b describe: the resolution through the active DAG, the new version, the chain's snapshots and same-date companions, the composed `etl update` command, the workbench and its checklist, `pipeline_overview.md`, `previous_update.md` (what the previous update's PR left for this one), the scheduled-issue workflows and open tracking issues. It writes `workbench/<short_name>/run.json`, which every later stage reads.

- `<namespace>/<old_version>/<name>`
- Get `<new_version>` as today's date by running `date -u +"%Y-%m-%d"`
- A bare `<short_name>` (no namespace/version) is also valid — it's what owid-issues reminder bodies use. Resolve it to `<namespace>/<old_version>/<short_name>` via the DAG: `rg "/<short_name>:?$" dag/ -g "*.yml" | grep -v "^dag/archive"` — the `:?` matters because active entries are YAML keys ending in `:` (a `$`-anchored pattern without it only matches dependency lines), and archived entries must never be resolution targets. Take the latest active version; ask the user if the short name is ambiguous across namespaces. Before settling on it, check which dataset the published charts on that topic actually read (`chart_dimensions` → `variables.catalogPath`): an old fasttrack import, or a dataset since rebuilt under another short name, can match while the charts moved to its successor. Update the one the charts use, and offer to archive the stale match. Several space-separated short names (`/update-dataset <short_name1> <short_name2>`) mean a grouped update of related datasets: run the full workflow for each, on one shared branch/PR.

**Read the dataset's scheduled-issue body before running `etl update`** (step 6d locates the `update-*.yml` workflow — peek at it now, not only at 6d): it often carries grouped-update instructions naming companion datasets that must bump together, e.g. a deflator ("US PPI New Office Construction also needs to be updated alongside to adjust for inflation"). Also check the target's garden DAG entry for same-vintage dependency datasets (a `data://garden/...` dep sharing the old version date is usually a companion). Seed `etl update` with every companion snapshot so the chains move in one run — updating only the main dataset leaves the derived series (e.g. inflation-adjusted) with a silent NaN tail for the new months. When the body names several datasets of their own (a group workflow), pass them all to `start`: `start` says when the body names datasets the run doesn't, and `bump` runs the group's one `etl update` and the checks of each.

Optional trailing args:
- branch: The working branch name (defaults to current branch)

## 0) Initial setup

- Check if `workbench/<short_name>/progress.md` exists to determine if continuing existing update
- If starting fresh: `start` empties `workbench/<short_name>` if it exists, keeps a `lessons.md` already there, and lists what it deleted
- Create fresh `workbench/<short_name>` directory for artifacts, and the checklist in it: `.venv/bin/python .claude/skills/update-dataset/scripts/progress.py init <short_name>`

## 0b) Pipeline refresher — brief the user before changing anything

The user may not have seen this dataset in a while, or someone else ran the last update. **This brief is the first message of the update**, sent before any question: it says how the dataset is structured and what to read about it, so the user can read up while you go on, and sees which documentation you are working from. `start` writes its material to `workbench/<short_name>/first_message.md` (the tables of the published dataset, what a row is in each, the indicators; the producer's documents, with the ones that couldn't be opened).

1. Map the chain mechanically:
   The `start` stage writes it to `workbench/<short_name>/pipeline_overview.md`.
   It lists every step of the chain (including older-version upstream steps and same-version siblings such as extra snapshots or helper gardens), each step's files, the inputs from outside the chain, the direct consumers (other data steps, `viz://` charts/MDims/explorers, `export://`; readers of a shared sibling such as a common snapshot are listed apart, as they don't consume this dataset), the garden `owners`, the commit that created the garden step (= the last update), and the previous version (archived, or still active mid-update). It also warns when a newer version is already active, which means you have the wrong `old_version`.
2. Skim the step scripts: the docstrings, `run()`, and the helper names are usually enough. Don't read every line of a 1,000-line garden.
3. Tell the user, in a line each:
   - how the data is organized, in plain words: the tables, what one row is (per country and year, per donor and sector), how many indicators and which are the main ones, with their units;
   - the chain in one line (`snapshot (xlsx) → meadow → garden (+ income_groups_aggregations) → grapher`), plus the number of snapshots if there's more than one;
   - what each non-trivial step does, in plain words ("meadow reshapes wide → long; garden harmonizes countries, adds population-weighted regional aggregates and per-capita columns");
   - key external inputs (population, regions, income groups, other datasets) and who consumes the output (counted by type; name the `viz://` ones). The script only sees DAG steps, so when it lists none, say that admin-built charts still read the grapher dataset directly — don't let "no consumers" read as "unused";
   - who did the last update and when (the creating commit, with its PR number). When the script says the step was *first built* (no earlier version, active or archived), say this is the dataset's first update and name who built it, not who "last updated" it;
   - what that update left for this one: read `workbench/<short_name>/previous_update.md`, where `start` saves the sections of its PR that record open items, reminders, deferred work and decisions (when it couldn't, read the PR). Name each item that bears on this update, and treat what it settled as settled: a known limitation left for the topic owner, a pin kept on purpose or an aggregate accepted as it is isn't a new finding. The fact check reads the same file (6c-bis).

   After those lines, **give the producer's main documentation as a short reading list**: dataset page, methodology, indicator definitions, codebook, main report, what's new. One line each, with the link and what it explains; say which one or two to read first, and suggest that the user read them before the decisions come. Take them from `first_message.md`, plus anything a quick search turns up, and mark carried-over links as the previous edition until step 3 finds the current one; when it does, give the new links in your next message. Where each indicator is explained goes in `producer_docs.md`. Say so when a source wasn't found.

   **Name every document that couldn't be opened, with its link, in this same message,** and open it in the user's Chrome in the same turn, without waiting for an answer. Don't read an archived copy instead: it hides that the page was never read, and the page may have changed since. When Chrome can't open one either, ask the user to open or download it.
4. Close with a **provisional structure verdict**: usually *"Expected: no structural change — drop-in version bump."* If there's already evidence of a restructure (the triggers in "When the update isn't a drop-in version bump": a renamed `short_name`, a new file format or schema, a changed indicator set, changed score semantics), name it. Sources: the scheduled-issue body, the producer's release notes, or the new file's column list if it's cheap to fetch.

5. **Look at the release before bumping the version.** Read what the producer has out now on its newest channel (an API call per table, the release calendar, the explorer's stamp): the release date, the years, and how many entities report the latest one. It shows in seconds whether the links in the `.dvc` still lead to the latest files, and whether the latest year is only partly reported (see "A partly reported latest year" in step 3). When the producer publishes the same data through more than one channel (an API and bulk files), check each one the snapshots read on its own, before deciding the release is out: its release date and size (a file's `last-modified` and size, the API's dataset dates) and the years and entities it holds. The channels can lag each other by days. When a file has to be downloaded by hand, ask for it now, in the same message as the decisions this look already raises.

Don't pause for approval here. Keep going unless a restructure is already visible, which is an existing stop condition. The verdict is provisional, because the real evidence (column sets, shape, row counts) only appears at steps 3–4. Re-confirm it there. Record the final verdict as `update_summary.pipeline_structure` in `update-context.yml`, and put one line in the PR Summary: `Pipeline structure: unchanged` or `Pipeline structure: changed — <what and why>`.

## 1) Run ETL update command (`bump` stage)

- Inputs: `<namespace>/<old_version>/<short_name>` plus any required flags
- **Run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py bump <short_name>`** for the dry run of the command `start` composed, and with `--apply` right after when the dry run bumps only the dataset's own chain, or once the user approves the set when it bumps more (the stage says which); it then runs the checks of steps 1, 1a-bis, 1b, 1c and 1d below (the DAG, the owner, the files for the outdated-practices check, and `notes_to_check.md`). The bullets say what each check guards against.
- **Pick the URI that matches what's actually changing:**
  - If the source data is changing — new source files, modified extractor, anything that affects the snapshot output — run from the **snapshot URI** with `--include-usages`. This bumps the whole chain (snapshot → meadow → garden → grapher) to the new version together:
    ```
    etl update snapshot://<ns>/<old_v>/<short>.<ext> --include-usages
    ```
  - **Foundational / widely-used datasets (e.g. `wb/*/income_groups`, `regions`, `population`): add `--direct-only`.** Plain `--include-usages` follows usages *transitively* and would try to version-bump every downstream consumer (income_groups has ~85 across 15 dag files). `--direct-only` restricts the bump to steps sharing the dataset's own `namespace/version/short_name`, i.e. just its chain. Caveat: `--direct-only` **excludes sibling steps with a different short_name** that belong to the same chain (e.g. `income_groups_aggregations`, which the grapher step also depends on) — pass those as **extra seed steps** so the grapher doesn't end up mixing a new-version garden with an old-version sibling. It also leaves out the dataset's own meadow, garden and grapher steps when its snapshots have other names, so seed those too (`start` composes the command with both). Dry-run and confirm the proposed set is exactly the chain before executing:
    ```
    etl update snapshot://<ns>/<old_v>/<short>.<ext> data://garden/<ns>/<old_v>/<sibling> --include-usages --direct-only --dry-run
    ```
  - If only garden logic / metadata is changing and the source data is unchanged, run from the **garden URI**. This bumps garden and grapher only; snapshot and meadow stay on the old version.
- Either way, run `etl update` **once**. Don't call it separately per channel — that leaves stale version references in the DAG (e.g., new garden pointing to old meadow).
- Perform help check, dry run, approval when `bump` asks for it, then real execution; capture summary for later PR notes
- After running, verify the dag file (the `bump` stage's checks report it): grep for the old version and confirm all internal references between the new steps point to the new version (e.g., garden depends on new meadow, not old meadow) — a garden still on the old meadow or old snapshot silently loads stale data.
- **Check every dependency that shares the dataset's short_name.** `etl update` points it at the step's own predecessor: right for a rolling accumulator (each release builds on the last), wrong for a fixed historical vintage (restore the version the old step used). Read the step code; ask if unclear. Also check by hand any nested-form steps it reports as "not found in dag file": on a nested DAG it can re-indent the whole file, so run `git diff --stat dag/`, and if blocks of other datasets changed, revert the file and add the new nested block by hand.
- **`etl update` writes the new entries in the *flat* DAG form, and `bump --apply` converts them to the nested (compact) form.** When it says it left them flat, convert them by hand now, while you're in the file, rather than leaving it until archiving (otherwise the flat block tends to survive the whole update unnoticed). See the example and `load_dag()` parse-check under "Removing the old version & reordering the DAG" step 4.
- **Open the PR (step 2) right after `bump --apply`, before fixing anything its checks report.** `pr open` commits the files as `etl update` wrote them, and the PR links the changes made after that commit. A fix made first goes into that commit, and reviewers read it as generated code.

## 1a-bis) Add yourself to `dataset.owners` in the new garden `.meta.yml`

You've just become a contributor to this dataset, so add your canonical OWID name to its `owners:` list. Don't reorder — keep the existing primary first; append yourself at the end. Skip if you're already there.

Your canonical name must match an entry in the schema enum (`schemas/dataset-schema.json`). Resolve it from `git config user.name` via `etl.owners.resolve_owner`; if that returns `None`, add a mapping in `etl/owners.py` and a row in the schema enum before continuing.

Edit the YAML in place, preserving comments and the existing `# review` / `# backport` / `# fasttrack` markers on other entries.

## 1b) Check for outdated practices (check-outdated-practices skill)

- After `etl update` creates new step files, run the `/check-outdated-practices` skill on **every** new step file — the `.py` and the `.yml` files of each step, as `bump` lists them, since some rules read the metadata and a run on the `.py` files alone reports nothing for them — including helper modules that `etl update` doesn't generate but you copied by hand (e.g. `*_omms.py`), since those carry legacy patterns too
- The skill reads the extension as the source of truth for the full pattern set (the `geo.add_*` aggregation/population helpers are flagged, not just `geo.harmonize_countries`) — don't rely on a remembered subset
- Fix any findings before proceeding — this avoids propagating legacy patterns into new versions
- A fix that changes text a reader sees (an annotation, a note that must now be a full sentence) is a reader-facing change like any other: add its old and new text to the list you show the user, even though the fix itself is mechanical.
- Read a carried-over snapshot script against CLAUDE.md's raw-passthrough rule as well, which the detector doesn't check: a unit conversion, a column rename or a merge of the source's columns moves to meadow or garden in this update (Codex flags it otherwise).
- **`geo.harmonize_countries` → `paths.regions.harmonize_names`** is mechanical and safe. **`geo.add_regions_to_table` → `paths.regions.add_aggregates`** changes the aggregation core — prove equivalence with a *controlled A/B test*, not a diff against the old feather. Build the new garden **both ways against the same current catalog** (swap the call, rebuild, save output; revert, rebuild, save output) and diff the two. Do NOT conclude "the helper shifts aggregates across all years" from a new-vs-old-feather diff — that conflates the helper with upstream-dataset drift (see step 5). In practice the two helpers are equivalent bar tiny historical edge cases (e.g. one region-year's population residual); if so, modernize. `add_aggregates` also auto-resolves income groups from the DAG, so it's the right tool when you later need WB income-group aggregates.

## 1c) Catalog `# NOTE:` / `# TODO:` comments in the copied step files (don't resolve yet)

- Run `rg -n "#\s*(NOTE|TODO|FIXME|HACK|XXX):" snapshots/<namespace>/<new_version>/ etl/steps/data/{meadow,garden,grapher}/<namespace>/<new_version>/`.
- Run the same `rg` over the **old** twin of every `.dvc` that `etl update` wrote: same filename, in the old version's folder (`for f in snapshots/<namespace>/<new_version>/*.dvc; do rg -Hn "#\s*(NOTE|TODO|FIXME|HACK|XXX):" "snapshots/<namespace>/<old_version>/$(basename "$f")"; done`). Repeat that for each companion snapshot that sits in another namespace or version folder. `etl update` byte-copies a snapshot's `.py` but rewrites its `.dvc` through a YAML load and dump (`apps/step_update/cli.py`), which drops every comment, so `.dvc` notes exist only in the old version at this point. `bump --apply` puts each one back next to the same field of the new `.dvc`, and lists the ones it couldn't place (the field changed or repeats): copy those by hand, at the same spot. Catalog them with the rest; whether each still applies is decided in step 6a, like any other note.
- Filter out generic boilerplate (e.g. `# NOTE: To learn more about the fields, hover over their names.` at the top of `.meta.yml`).
- Save the remaining actionable items to `workbench/<short_name>/notes_to_check.md` — one entry per annotation, recording file path, line number, which step it lives in (meadow/garden/grapher), and what the workaround does.
- Don't act on them yet. Resolution requires fresh data and happens **after** each step's run — see step 6a.

## 1d) Detect sanity-check logic in the copied step files

Sanity checks live in two different forms — detect **both**:

- **Function form** — `def sanity_check…` / `sanity_check…(` call sites. Often gated by a module-level boolean flag (`DEBUG`, `SHOW_SANITY_CHECK_LOGS`, `LONG_FORMAT`) that defaults to `False` to keep normal runs quiet. Examples: `etl/steps/data/garden/wb/.../world_bank_pip.py` (`SHOW_SANITY_CHECK_LOGS`), `etl/steps/data/garden/wid/.../world_inequality_database.py` (`DEBUG` + `LONG_FORMAT`), `etl/steps/data/garden/lis/.../luxembourg_income_study.py` (no flag; prints unconditionally via `tabulate`).
- **Inline comment form** — `# Sanity check` / `# Sanity checks` / `# sanity check` marking an inline assertion block that isn't wrapped in a dedicated function. Very common: `etl/steps/data/garden/emdat/.../natural_disasters.py`, `etl/steps/data/garden/emissions/.../national_contributions.py`. These usually have no log flag — the block simply runs on every step execution and either passes or raises.

Run a combined sweep:
The `bump` stage runs this sweep over the new files and writes the section.

Append a "Sanity checks" section to `workbench/<short_name>/notes_to_check.md` listing each hit — for each, record: file path + line number, which form (function vs. inline comment), the name of any log-control flag (function form only), and a one-line description of what's being asserted (read the surrounding 5–10 lines).

Don't act yet — the review happens in step 5b once the garden step has been run on the new data.

## 2) Create PR and work branch (`pr` stage)

- Inputs: `<namespace>/<old_version>/<short_name>`
- Create or reuse draft PR, set up work branch, and incorporate the ETL update outputs
- Run it right after `bump --apply`, before the fixes of 1a-bis to 1d (see step 1).
- `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py pr <short_name> open` on master shows the `etl pr` command and `--apply` runs it, with the work branch `update-<short_name>` cut to 28 characters (the staging container's limit); on any other branch (a worktree made for the update) it adopts that branch and its open PR (`etl pr --worktree` opens one), or else opens the draft PR with `gh pr create` against master, or `--base <branch>`. The PR is titled `Update <dataset>` with the dataset's name as the admin shows it ("Committing and pushing"). Then the update is committed as `📊🤖 Update <namespace>/<short_name> to <new_version>`, then an empty "Finish init" commit whose hash marks where the update's own changes start (the PR body links `files/<that hash>..HEAD`, so reviewers see what changed after the generated copy), the push, and the PR number in `run.json`. If `etl pr` fails, read its error; if a branch of that name exists, reuse it. `--trailer "<line>"` ends the two commits' messages with a line of yours (the co-author line). The PR opens with an empty description: write a one-line summary with `pr body` and set it with `pr body --apply`, so it carries the attribution line from the start. When the chain has a snapshot, the staging build of this first push fails, because the new `.dvc` has no data until step 3: that one is expected.

## Artifacts (expected)

- `workbench/<short_name>/run.json` (what the stages settled), `progress.md`, and `audits.json` (what each closed audit read)
- `workbench/<short_name>/pipeline_overview.md` and `previous_update.md` (step 0b), and `producer_docs.md` (step 3)
- `workbench/<short_name>/notes_to_check.md` (one entry per carried-over `# NOTE:` / `# TODO:`, plus detected `sanity_checks` functions and their log-control flags)
- `workbench/<short_name>/changes.md` and `changes_<channel>.json` (the snapshot, meadow and garden comparisons), and `edit_<channel>.md` (what the last edit changed in the new version)
- `workbench/<short_name>/sanity_checks.log` and `sanity_checks.md` (only if step 5b ran)
- `workbench/<short_name>/harmonization.log` and `harmonization_audit.md` (from step 5c)
- `workbench/<short_name>/preflight.md` (steps 6b and 6c)
- `ai/adversarial-review-<short_name>-<date>.md` (from step 6c-bis, rewritten by the Anomalist pass of step 7)
- `workbench/<short_name>/indicator_mapping.json`, `staging_<upsert|map|upgrade|verify>.md`, `references.json`, `text_mentions.json` and `static_images.md` (step 7), and `chart_changes.md` (what changed in each chart)
- `workbench/<short_name>/downstream.md`, `handoff.md`, `pr_body.md` and, after the merge, `production.md`
- `workbench/<short_name>/snapshot-runner.md` (when the snapshot-runner subagent ran)
- `workbench/<short_name>/producer-issues.yml` `producer-history.md` (earlier reports) and, when a message is drafted, `producer-message.md` (see "Producer issues")
- `workbench/<short_name>/update-context.yml` (canonical facts gathered during the update; consumed by `draft-data-update-slack-post`)
- `workbench/<short_name>/slack-announcement.md` and its chart PNGs (`slack-chart-<n>.png`)
- `workbench/<short_name>/data-update.md` (public-facing post draft for OWID /latest, from the optional step 9b)
