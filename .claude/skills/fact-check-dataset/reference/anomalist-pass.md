# The Anomalist pass

For an update, after the indicator upgrade, once the staging build of the latest push is green. owidbot runs Anomalist on every push and stores its results in the branch's staging DB. They see what the first pass could not: the old-vs-new comparison (`upgrade_change`, `upgrade_missing`) and Gaussian-process outliers (`gp_outlier`). They add candidates to the fact check and replace none of its own.

**Datasets keyed by date are not supported.** Anomalist doesn't support datasets with a `date` column yet: `etl anomalist` says so and stores nothing, and `anomalist-view` then reads as if it hadn't run. The pass doesn't apply to a day-axis dataset: say so with that reason.

## The four steps, in this order

The candidates hold only what is stored when their script runs, so don't run these in parallel.

1. Run the old-vs-new detectors on every indicator. The run on each push can leave them out or compare charted indicators only, so this is needed on every version bump:
   ```bash
   .venv/bin/python .claude/skills/fact-check-dataset/scripts/upgrade_detectors.py <namespace>/<new_version>/<short_name> --staging <branch> --apply
   ```
   Then check coverage: `STAGING=<branch> .venv/bin/etl anomalist-view --dataset-ids <new_dataset_id>` lists the stored types and warns when a stored result is stale.
2. Build the candidates and the brief:
   ```bash
   .venv/bin/python .claude/skills/fact-check-dataset/scripts/anomalist_candidates.py <namespace>/<new_version>/<short_name> --staging <branch>
   ```
   It ranks the stored anomalies as the Wizard does, marks the ones the first pass already checked or flagged, adds each value's neighbors and old-version value, and writes `lane_anomalist.md` into the fact-check dossier.
3. Start one background agent with the prompt it prints.
4. When it is back, run `assemble_report.py` again. The report gains the pass's findings and tables. With no new candidate there is no agent: report the coverage section instead.

## Upgrade-detector coverage

Anomalist's `upgrade_missing` / `upgrade_change` detectors compare only the old→new pairs in their variable mapping. owidbot builds it with `load_variable_mapping()` (`apps/wizard/app_pages/anomalist/utils.py`): the indicator upgrader's pairs, which exist only for charted indicators and are the only pairs for an indicator whose short name changed, plus pairs inferred by identical short name for the rest. An indicator that is neither charted nor under the same short name is therefore not compared. When the detectors are missing, stale, or skip indicators they should cover, re-run them with that same merged mapping, adding by hand any renamed pair it lacks. `--variable-mapping` replaces the mapping rather than adding to it, so never pass the short-name pairs alone: that drops the upgrader's pairs for renamed indicators. Add such a pair to the upgrader's mapping (`WizardDB.add_variable_mapping`), which the script reads.

The script downloads the published old dataset first (`published_dataset.py`, which works for a version that already left the DAG too), because the detectors compare the new values with the copy on disk, and a local build made on an earlier catalog makes them store changes and missing points that don't exist. `--sample-n 0` turns off the CLI's default sample of 500 indicators per dataset, which would otherwise leave the rest of a large dataset uncompared. Then spot-check the stored `anomalies.dfReduced` rows include indicators beyond the charted ones.

### A type that stays stale

When `anomalist-view` still calls a type stale after that forced re-run, the re-run found no anomaly of that type on the current build: `etl anomalist` then keeps the earlier build's record instead of replacing it, so re-running again changes nothing. Delete that record, so `anomalist_candidates.py` stops holding back its rows as stale, and run the script again:
```bash
STAGING=<branch> .venv/bin/python -c "from sqlalchemy.orm import Session; from etl.db import get_engine; from etl.grapher import model as gm; s = Session(get_engine()); n = s.query(gm.Anomaly).filter(gm.Anomaly.datasetId == <new_dataset_id>, gm.Anomaly.anomalyType == '<type>').delete(synchronize_session=False); s.commit(); print(n, 'record(s) deleted')"
```
The type then reads "no results stored", which here means it ran and found nothing on this build.

## Reading `upgrade_missing`

**Read `upgrade_missing` flags before calling them data loss.** The detector pairs old and new indicators by shortName, so when the producer re-splits a dimension that is part of the shortName — comparability spells renumbered, a category recoded — the points move from one indicator to its sibling and every move is flagged as missing. Check whether the flagged points reappear under a sibling indicator with identical values before reporting a loss; if they do, it is a relabel to describe in the PR body (and, when the producer's release notes don't mention it, an entry in the producer-issue log).
