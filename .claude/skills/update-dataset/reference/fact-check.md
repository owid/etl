# Step 6c-bis and the Anomalist pass of step 7: the fact check

Done when: checklist items `[6c-bis]`, `[7-anomalist]` are closed with evidence (`scripts/progress.py check <short_name>`).

## 6c-bis) Adversarial data & metadata review (run it in the background)

Run [`/fact-check-dataset`](../../fact-check-dataset/SKILL.md) on `garden/<namespace>/<new_version>/<short_name>`. Step 6c verified that the links *resolve*; this step actually **reads the producer's documentation behind them** and cross-checks the data against independent sources online — it's the only step that can catch a mistake made by the source itself (unit slips, wrong-year values, stale pre-revision numbers).

**Run it once the garden step is built, as two background lanes:**
```bash
.venv/bin/python .claude/skills/fact-check-dataset/scripts/prepare.py <namespace>/<new_version>/<short_name> --context update \
    --known workbench/<short_name>/previous_update.md
```
`--known` hands both lanes what the previous update settled (leave it out when `start` wrote no such file): without it they report as new, and grade afresh, what that update had already decided.
The command prints a dossier (steps, origins, the producer's documentation saved as text, the indicators ranked by chart views, the anomaly candidates, the DoDs) and writes two briefs. Start both briefs as background agents **in one message**, each with the prompt `Read <brief> and do what it says.`, and go on with 6d while they run. When both are back, settle the notes each lane left for the other and run the `assemble_report.py` command the dossier prints. The report opens with every finding in a line; where it marks two findings as possibly the same, merge them in the lane results with one severity and run it again. That list is what the user decides from: link it, not the full report. Fold the findings in before the commit and the PR description, so the fixes land in this PR. Go deeper on red flags (large unexplained churn, an in-place source revision, a new producer, editorial claims riding on specific values): run the command again with a larger `--top` or with `--indicators`; the documentation is reused.

Scope for an update: focus the metadata claim review on new/changed text, and the value cross-checks (a few per indicator on a large dataset) on the newly added data (latest wave/year) plus that skill's standard anchors; deep-review the top-viewed indicators + anomaly-flagged ones per its prioritization step. Apply its routing table: metadata fixes → propose them in the hand-off message, after looking for an earlier decision on the wording ("Before changing a term", step 6b), and apply only the ones they approve (its suggested rewrites are reader-facing text), then re-run the step; confirmed source errors → `<short_name>.corrections.yml`; unconfirmed suspicions → list under "Not covered in this PR" for the reviewer. Every finding the report attributes to the source (confirmed, suspected, or a mismatch between the producer's documentation and its file) also goes in the producer-issue log ("Producer issues"). Save the report path (`ai/adversarial-review-<short_name>-<date>.md`) in `update-context.yml` and summarize any 🔴/🟡 findings in the PR body.

## 7) Anomalist pass of the fact check

- **Run it in the background after the indicator upgrade and before the hand-off message**, once the staging build of your latest push is green: what it finds can change the data, so it has to be back before the user decides. Its brief stops `assemble_report.py` until its lane has reported; that is right, since the report the user decides from includes it. After the user's answers, re-run only the detectors, and look only at candidates that are new. `/fact-check-dataset` owns it: its `reference/anomalist-pass.md` has the steps (the upgrade detectors on every indicator, the candidates, one agent, the report again), in an order that matters, and what to do when a detector is missing, stale or partial.
- For a dataset with a `date` column, close `[7-anomalist]` as N/A with that reason: Anomalist doesn't support it yet.
- Route its findings as in 6c-bis, and log every source-attributed one in the producer-issue log ("Producer issues"). With no new candidate, put the pass's coverage section in the PR body.
