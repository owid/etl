# Step 6d: the scheduled issue in owid-issues

Done when: checklist item `[6d]` is closed with evidence (`scripts/progress.py check <short_name>`).

## 6d) Scheduled-issue workflow check (owid-issues)

Every recurring data update is driven by a scheduled GitHub Actions workflow in the `owid/owid-issues` repo (`.github/workflows/update-*.yml`) that periodically opens a "Data update" issue. The conventions: schedule every dataset we plan to update, unless an automatic job updates it; filename `update-{namespace}-{short_name}.yml`; a cron `schedule:` trigger + `imjohnbo/issue-bot` creating the issue. This step runs now because 6c just established the two cadence facts the cron must match — `dataset.update_period_days` and the producer's actual release rhythm (`source.release_date` / `next_release` in `update-context.yml`).

**Run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py schedule <short_name>`.** It pulls the checkout, finds the workflows in the widening circles below, and checks each one's cron period, name, extension and issue body. For a dataset with no update run, such as a new one from `/create-dataset`, pass `<namespace>/<version>/<short_name>` instead. What it can't judge (the timing within the release window, the fixes, the commit) is below.

**Locate the workflow.** The filename convention is loosely followed in practice, so search in widening circles — a miss on the exact name proves nothing:
1. Find the user's local checkout through `OWID_ISSUES_DIR` in the etl repo's `.env`. A line in `.env` doesn't set a shell variable by itself, so read it into one first (quotes stripped): `OWID_ISSUES_DIR=$(sed -n 's/^OWID_ISSUES_DIR=//p' .env | tr -d "\"'")`. People keep their repos in different places, so never assume a path and never pick one yourself:
   - **Set** → `git -C "$OWID_ISSUES_DIR" pull`, then use it.
   - **Not set** → ask the user whether owid-issues is already cloned on this machine. If it is, ask for the path and append `OWID_ISSUES_DIR=<path>` to `.env`. If it isn't, offer to clone it, ask where (`gh repo clone owid/owid-issues <path>`), and append that path to `.env` once the clone is done.

   Don't fall back to a `gh api …/contents` filename listing — the checks below need file *contents* (content grep for group workflows, cron/body/assignees parsing), and the commit step needs a working tree anyway. In the steps below, `$OWID_ISSUES_DIR` is that checkout.
2. Exact conventional name `update-<namespace>-<short_name>.yml` → fuzzy filename match (hyphen/underscore swaps, dataset-title words — e.g. `update-gallup-ai-indicator.yml` covers `gallup/ai_indicator`) → content grep (`rg -il "<short_name>|<namespace>|<title words>" "$OWID_ISSUES_DIR/.github/workflows/"`).
3. **Group workflows count.** One workflow may cover a family of related datasets (e.g. `update-climate.yml` → `/update-climate-data`; the quarterly `update-war-ucdp-preview-q*.yml` set; an "… + OMM" title covering a derived chain). If a group workflow covers this dataset, verify that workflow — don't create a per-dataset duplicate.

**If found, verify three things:**
1. **Frequency + timing.** Parse the `cron:` line. The implied period must be consistent with `update_period_days` *and* with the release cadence observed this update. Check the timing within the cycle too: the issue should fire shortly **after** the producer's expected publication window, never before (existing precedents: Gallup `0 8 15 */3 *` — mid-month, just after the wave publishes; OECD health expenditure `0 0 8 7 *` — right after the early-July release). If this update revealed that the cadence or window shifted, propose a new cron with a `#` comment in the YAML explaining the timing choice (matching the existing style) — **cron changes need user sign-off before committing**.
2. **Naming.** The filename should be `update-{namespace}-{short_name}.yml`. Deviations → flag in the report only; don't rename (churn, and behavior doesn't depend on the filename). Exception: a file missing its `.yml`/`.yaml` extension is genuinely broken — GitHub Actions silently ignores it — fix that without asking.
3. **Actionable issue body.** The body should name the dataset (no version — versions go stale) and tell the next updater to activate the Claude skill:
   ````yaml
   title: "Data update: <dataset title>"
   body: |
     Update the <dataset title> dataset (`<namespace>/<short_name>`).

     To run the update with Claude Code, run:

     ```
     /update-dataset <short_name>
     ```
   ````
   For group workflows, keep it a **single command listing every member dataset** — `/update-dataset <short_name1> <short_name2>` — or point at the family skill (e.g. `/update-climate-data`). If the body lacks the `/update-dataset` pointer or references a renamed path, refresh it — body/title fixes are auto-applied and reported afterwards, no need to ask. Also check `assignees:` still points at the dataset's current owner; flag a mismatch, don't auto-change.

   **No generic checklist in the body.** The update steps live in this skill, not in the issue. A generic to-do list ("Import the latest data from the source…", "Announce the update in #data-updates-comms") duplicates the skill and goes stale apart from it, so remove one if you find it, as part of the body fix. A list written for *this* dataset is different: some workflows carry steps no skill covers (the wildfires and UCDP workflows, for example). Keep those as they are and add the `/update-dataset` pointer around them.

**If not found:** per the conventions above, any dataset with `update_period_days` above 1 should have a scheduled issue (err on the side of scheduling too much). When the source publishes less than once a year, or has no schedule, make it a yearly check whose body says how often new data comes and to close the issue with a note if there is none. If we don't plan to update the dataset again, propose `update_period_days: 0` instead. Propose creating one: copy an existing workflow as template (`imjohnbo/issue-bot@v3.3.6` shape; keep `close-previous: false` and its WARNING comment), cron shortly after the expected release window, `assignees:` = the GitHub handle of the human directing this update (team table in CLAUDE.md), filename per the convention, title/body per the template above. If this update touched several related datasets, propose **one grouped workflow** rather than several. **Creating a new workflow needs user sign-off.**

**Committing.** Commit in `$OWID_ISSUES_DIR` straight to `main` — the standing exception to the branch-first rule; no branch, no PR — with an emoji+🤖 message (e.g. `🔨🤖 Point <short_name> update issue at /update-dataset`), and push. Record the outcome (workflow file, cron, verdict, changes made) in `progress.md` and set `source.scheduled_issue_workflow` in `update-context.yml`. Nothing about this lands in the etl PR body beyond the existing tracking-issue link.
