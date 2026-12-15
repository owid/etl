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

**For sources that compile national-office figures (OECD, Eurostat, UN agencies), compare a few countries' new years with the national office.** A series shifted by one year at the source passes every diff and bound check.

Scope for an update: focus the metadata claim review on new/changed text, and the value cross-checks (a few per indicator on a large dataset) on the newly added data (latest wave/year) plus that skill's standard anchors; deep-review the top-viewed indicators + anomaly-flagged ones per its prioritization step. Apply its routing table: metadata fixes → propose them to the user and apply only the ones they approve (its suggested rewrites are reader-facing text), then re-run the step; confirmed source errors → `<short_name>.corrections.yml`; unconfirmed suspicions → list under "Not covered in this PR" for the reviewer. Every finding the report attributes to the source (confirmed, suspected, or a mismatch between the producer's documentation and its file) also goes in the producer-issue log ("Producer issues"). Save the report path (`ai/adversarial-review-<short_name>-<date>.md`) in `update-context.yml` and summarize any 🔴/🟡 findings in the PR body.

## 7) Anomalist pass of the fact check

- **Anomalist pass of the fact check (run it in the background after the indicator upgrade).** owidbot runs Anomalist on every push and stores its results in the branch's staging DB. They see what 6c-bis could not: the old-vs-new comparison (`upgrade_change`, `upgrade_missing`) and Gaussian-process outliers (`gp_outlier`). They add candidates to the fact check and replace none of its own. Anomalist doesn't support datasets with a `date` column yet: `etl anomalist` says so and stores nothing, and `anomalist-view` then reads as if it hadn't run, so for a day-axis dataset close `[7-anomalist]` as N/A with that reason. Once the staging build of your latest push is green:
  1. Run the upgrade detectors on the full mapping: `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py staging <short_name> detectors --apply`. The server's own run stores them only for charted indicators, or not at all, so this is needed on every version bump (see "Upgrade-detector coverage" below for what it does). Then check coverage: `STAGING=<branch> .venv/bin/etl anomalist-view --dataset-ids <new_dataset_id>` lists the stored types and warns when a stored result is stale.
  2. Build the candidates and the brief:
     ```bash
     .venv/bin/python .claude/skills/fact-check-dataset/scripts/anomalist_candidates.py <namespace>/<new_version>/<short_name> --staging <branch>
     ```
     It ranks the stored anomalies as the Wizard does, marks the ones 6c-bis already checked or flagged, adds each value's neighbors and old-version value, and writes `lane_anomalist.md` into the fact-check dossier.
  3. Start one background agent with the prompt it prints, and when it is back run `assemble_report.py` again. Do steps 1 to 3 in this order, not in parallel: the candidates hold only what is stored when the script runs. The report gains the pass's findings and tables. With no new candidate, there is no agent: put its coverage section in the PR body instead.
  4. Route its findings as in 6c-bis, and log every source-attributed one in the producer-issue log ("Producer issues").

  **Upgrade-detector coverage.** Anomalist's `upgrade_missing` / `upgrade_change` detectors compare only the old→new pairs in their variable mapping. owidbot builds it with `load_variable_mapping()` (`apps/wizard/app_pages/anomalist/utils.py`): the indicator upgrader's pairs, which exist only for charted indicators and are the only pairs for an indicator whose short name changed, plus pairs inferred by identical short name for the rest. An indicator that is neither charted nor under the same short name is therefore not compared. When the detectors are missing, stale, or skip indicators they should cover, re-run them with that same merged mapping, adding by hand any renamed pair it lacks. `--variable-mapping` replaces the mapping rather than adding to it, so never pass the short-name pairs alone: that drops the upgrader's pairs for renamed indicators.
  The `staging detectors` stage does the three steps below; by hand, they are:
  ```bash
  PREFER_DOWNLOAD=1 .venv/bin/etlr data://grapher/<ns>/<old_version>/<short> --force --only
  STAGING=<branch> .venv/bin/python -c "import json, pathlib; from apps.wizard.app_pages.anomalist.utils import load_variable_mapping; pathlib.Path('workbench/<short_name>/anomalist_mapping.json').write_text(json.dumps(load_variable_mapping([<new_dataset_id>], {<new_dataset_id>: <old_dataset_id>})))"
  STAGING=<branch> .venv/bin/etl anomalist --anomaly-types upgrade_missing --anomaly-types upgrade_change \
      --dataset-ids <new_dataset_id> --variable-mapping "$(cat workbench/<short_name>/anomalist_mapping.json)" \
      --sample-n 0 --force
  ```
  The first command fetches the published old grapher dataset: the detectors compare the new values with the copy on disk, and a local build made on an earlier catalog makes them store changes and missing points that don't exist. The script writes the file itself because the helper logs to stdout, and a log line in the file breaks the JSON. `--sample-n 0` turns off the CLI's default sample of 500 indicators per dataset, which would otherwise leave the rest of a large dataset uncompared. Then spot-check the stored `anomalies.dfReduced` rows include indicators beyond the charted ones.

  When `anomalist-view` still calls a type stale after that forced re-run, the re-run found no anomaly of that type on the current build: `etl anomalist` then keeps the earlier build's record instead of replacing it, so re-running again changes nothing. Delete that record, so `anomalist_candidates.py` stops holding back its rows as stale, and run the script again:
  ```bash
  STAGING=<branch> .venv/bin/python -c "from sqlalchemy.orm import Session; from etl.db import get_engine; from etl.grapher import model as gm; s = Session(get_engine()); n = s.query(gm.Anomaly).filter(gm.Anomaly.datasetId == <new_dataset_id>, gm.Anomaly.anomalyType == '<type>').delete(synchronize_session=False); s.commit(); print(n, 'record(s) deleted')"
  ```
  The type then reads "no results stored", which here means it ran and found nothing on this build.

  **Read `upgrade_missing` flags before calling them data loss.** The detector pairs old and new indicators by shortName, so when the producer re-splits a dimension that is part of the shortName — comparability spells renumbered, a category recoded — the points move from one indicator to its sibling and every move is flagged as missing. Check whether the flagged points reappear under a sibling indicator with identical values before reporting a loss; if they do, it is a relabel to describe in the PR body (and, when the producer's release notes don't mention it, an entry in the producer-issue log).

  The upgrade detectors also need the **old** grapher dataset in the local catalog (`data/grapher/<ns>/<old_version>/<short>`), as published — the `FileNotFoundError` names the *new* dataset id, but the missing files are usually the old version's. If the old chain has already been removed from the DAG (so `etlr` can't fetch it), download the whole dataset folder from the catalog's R2 bucket, as `PREFER_DOWNLOAD` does, and run the stage with `--old-on-disk`. That takes every table and its `.meta.json`, whatever their names: a dataset can hold several tables, and `index.json` does not list them. Use `config.R2_BUCKET_PRIVATE` instead for a private dataset:
  ```bash
  .venv/bin/python -c "from pathlib import Path; from owid.catalog import s3_utils; from etl import config; p = 'grapher/<ns>/<old_v>/<short>'; s3_utils.download_s3_folder(f's3://{config.R2_BUCKET}/{p}/', Path('data') / p, client=s3_utils.connect_r2_cached())"
  ```
