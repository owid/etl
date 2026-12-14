# Step 7: indicator upgrade on staging

Done when: checklist items `[7-pull]`, `[7]` are closed with evidence (`scripts/progress.py check <short_name>`).

The audits that follow the upgrade are in [staging-audits.md](staging-audits.md), and the Anomalist pass in [fact-check.md](fact-check.md).

Contents:

- 7) Indicator upgrade (mandatory, staging only)
- Guardrails and tips

## 7) Indicator upgrade (mandatory, staging only)

- First upload the new grapher dataset to the staging DB (required before the upgrader can detect it):
  ```bash
  STAGING=<branch> .venv/bin/etlr grapher://grapher/<namespace>/<new_version>/<short_name> --grapher
  ```
  **Then confirm the variables landed in MySQL** (a `data://grapher/...` step only builds the feather; the `grapher://` step above is the upsert). If the count is 0, re-run it:
  ```bash
  # verify
  STAGING=<branch> .venv/bin/python -c "from etl.config import OWIDEnv; print(OWIDEnv.from_staging('<branch>').read_sql(\"SELECT COUNT(*) n FROM variables WHERE catalogPath LIKE %(p)s\", params={'p':'%<namespace>/<new_version>/<short_name>%'}).n[0])"
  # if 0, re-run the upsert (the checksum is written only after a complete upsert, so it is not skipped):
  STAGING=<branch> .venv/bin/etlr grapher://grapher/<namespace>/<new_version>/<short_name> --grapher
  ```
- **Locally, this upload can fail with `AccessDenied` on `PutObject`** (no write access to the staging R2 bucket). Push and let the staging rebuild upload it. The variable count doesn't prove the upload worked (rows are written before it fails): before the indicator upgrade, wait for a green `buildkite/etl-automated-staging-environment/etl-build` on your latest push and check that `<indicators_url>/<new_variable_id>.metadata.json` is served (`OWID_ENV.indicators_url` with `STAGING=<branch>`).
- Then run the automatic upgrader:
  ```bash
  STAGING=<branch> .venv/bin/etl indicator-upgrade auto
  ```
- **`auto` matches on the variable `name`, so editing an indicator title in the same PR defeats it.** It reports "No perfect matches found (no variables with identical names)" and saves nothing, even when `shortName` is unchanged on both sides — a one-character title edit is enough, such as a straight-to-curly apostrophe fix from `/check-metadata-style`. That output looks like a matching problem but is a naming one, so don't read it as "nothing to remap": compare the two datasets' `name` and `shortName` columns to confirm, then use the explicit mapping below.
- **`auto` can detect nothing for a legitimate version bump** ("No dataset migrations detected. Nothing to do."). Don't conclude there's nothing to remap — fall back to an explicit mapping: pair old/new variable ids by `shortName` across the two dataset ids, store with `WizardDB.add_variable_mapping(...)`, preview with `cli_upgrade_indicators(dry_run=True)`, then apply (mechanics under "Indicator Upgrader CLI for one-shot chart remaps" in Guardrails). Map **all** indicators, not just charted ones — the full mapping is also what gives Anomalist's upgrade detectors complete coverage (see Final QA). The new-version shortNames left **unpaired** by this mapping are exactly the new-indicator list from step 5 — cross-check the two; a mismatch usually means a missed rename.
- **The mapping only covers `old_version → new_version`; charts stranded on *older* versions stay stranded.** Previous cycles leave charts behind, and the upgrader cannot see them. After the main upgrade, sweep **every** version of the dataset, not just the one you bumped from:
  ```sql
  SELECT d.catalogPath, COUNT(DISTINCT c.id) AS charts,
         COUNT(DISTINCT CASE WHEN c.publishedAt IS NOT NULL THEN c.id END) AS published
  FROM charts c
  JOIN chart_dimensions cd ON cd.chartId=c.id JOIN variables v ON cd.variableId=v.id
  JOIN datasets d ON d.id=v.datasetId
  WHERE d.catalogPath LIKE '<namespace>/%/<short_name>' GROUP BY 1
  ```
  Don't filter to published charts — drafts count too: the upgrader remaps them as well, a draft left on ghost variables can be published later with stale data, and its variable references block archiving the old version exactly like a published chart's.
  **Scope the predicate to the namespace, and escape literal underscores in every substituted component — the namespace as well as the short name** (`LIKE 'worldbank\_wdi/%/fertility\_rate'`) — short names recur across namespaces (`fertility_rate` exists under both `demography` and `gapminder`), a suffix-only `LIKE '%<short_name>'` sweeps unrelated datasets into the results, and an unescaped `_` is a single-character wildcard in MySQL `LIKE`, so it can quietly match a similarly named dataset or namespace too; since the follow-on mapping pairs variables by `shortName` alone, either slip would redirect another dataset's charts onto your new variables. Anything on an older version is remappable the same way (one `WizardDB.add_variable_mapping` per old dataset id, paired by `shortName`). This matters beyond tidiness: the flagship chart for the very indicator an update exists to fix can be sitting on a version from months earlier and receive none of the new data. Whatever remains after the sweep is charts whose indicators have no `shortName` twin in the new version — which means **renamed or retired**, not automatically retired: a rename in an earlier cycle breaks the twin too, so first check the unpaired new-version shortNames and the producer's release notes for a successor, and map any true rename by hand (same `WizardDB.add_variable_mapping` mechanics, paired semantically instead of by `shortName`). Only the genuinely retired ones need a replace-or-retire decision and are the reason those old versions can't be archived.
- **Set `GRAPHER_USER_ID` alongside `STAGING`.** `cli_upgrade_indicators(dry_run=False)` asserts on it (`AssertionError: GRAPHER_USER_ID is not set!`) only *after* computing the whole mapping and listing the affected charts, so a missing value fails late and looks like a mapping bug. The value is the human's own grapher user id — the repo's main `.env` has it; `SELECT id, fullName FROM users` confirms which is theirs (other `.env.*` files may carry a colleague's).
- After the upgrader finishes, verify it worked by querying staging:
  ```bash
  mysql -h "staging-site-<branch>" -u owid --port 3306 -D owid -e "SELECT COUNT(*) FROM chart_dimensions cd JOIN variables v ON cd.variableId = v.id WHERE v.catalogPath LIKE '%<namespace>/<new_version>%'"
  ```
  If the count is 0, the upgrade did not run — re-run it.
- **Pull admin edits of ETL-authored single charts into ETL first (mandatory when the dataset has any).** A single chart in `etl/steps/viz/chart/` (one with `chart_config_id`) can carry edits made in the admin, and those win over ETL. A `dimensions` override is the dangerous one: it keeps the chart on the **old** variable ids after its step is repointed, because the admin copy of the array wins whole. Before pushing the chart steps below, run the **`pull-chart` skill**:
  ```bash
  .venv/bin/etl chart-pull --dataset <namespace>/<short_name> --env <production env file> --apply
  ```
  Read production (`--env` with a production env file, or `ENV_FILE_PROD`): without it the command falls back to `staging-site-master`, which can lag production by hours. Fold whatever it pulls into this PR, and list it per chart in the PR description. Judge every field it reports as replacing an ETL value, as the skill describes. After the chart steps are pushed to staging, re-run it with `--env <branch>` (no `--apply`): every chart must report `in sync`. A `stale variable pins` finding means the admin layer still names the old variable ids. The YAML already points at the new ones, so clear the pinned fields in the branch's staging admin, as the skill describes.
- **The auto-upgrader only remaps grapher charts — NOT ETL-defined MDims.** Multidims (`viz://chart/...`) reference indicators by catalog path and are rebuilt by running their **viz steps**, which the indicator-upgrader never touches. If the dataset has any (check the DAG: `rg "viz://chart/.*/<short_name>" dag/ -g "*.yml"`), they'll still point at the **old** variables on staging until you re-run them:
  ```bash
  STAGING=<branch> .venv/bin/etlr viz://chart/<ns>/latest/<short> ... --grapher
  ```
  Verify none still reference the old version (the query should return empty):
  ```bash
  mysql -h "staging-site-<branch>" -u owid -P 3306 -D owid -e "SELECT DISTINCT mdp.slug FROM multi_dim_x_chart_configs mx JOIN variables v ON mx.variableId=v.id JOIN multi_dim_data_pages mdp ON mdp.id=mx.multiDimId WHERE v.catalogPath LIKE '%<ns>/<old_version>%'"
  ```
- **Also verify narrative charts.** Narrative-chart configs can pin a `variableId` in their own patch (not inherited from the parent chart), and that id can date from a version *older* than the one this update started from — left stale by a previous cycle. The auto-upgrader only carries `old_version → new_version` mappings, so it can never remap those, and the `chart_dimensions` count above can't catch them either: narrative-chart variable ids live only inside `chart_configs`. The upgrader **warns** about this case ("was NOT remapped: it pins indicators from a version of the upgraded dataset that the mapping does not cover") — watch its output for that warning. But the upgrader only visits narrative charts whose **parent chart was affected** by the mapping; a stale narrative chart whose parent no longer uses any mapped indicator is never visited and stays silent. So always run this catch-all scan over all narrative-chart configs:
  ```python
  # STAGING=<branch> .venv/bin/python — scan narrative chart configs for variables on ANY old version
  import json
  from etl.config import OWID_ENV
  old_vars = set(OWID_ENV.read_sql(
      "SELECT v.id FROM variables v JOIN datasets d ON d.id = v.datasetId "
      "WHERE d.catalogPath LIKE %(p)s AND d.catalogPath NOT LIKE %(new)s",
      params={"p": "%/<short_name>", "new": "%<new_version>%"})["id"])
  df = OWID_ENV.read_sql("SELECT nc.id, nc.name, nc.parentChartId, JSON_EXTRACT(cc.config, '$.dimensions') AS dims "
                         "FROM narrative_charts nc JOIN chart_configs cc ON cc.id = nc.chartConfigId")
  stale = [(r["id"], r["name"], d["variableId"]) for _, r in df.iterrows() if r["dims"]
           for d in json.loads(r["dims"]) if d.get("variableId") in old_vars]
  print(stale)  # must be empty
  ```
  If any are found, remap them with an explicit mapping via the upgrader's own CLI helpers (load by parent chart id; `cli_upgrade_indicators` won't reach them because it finds charts via `chart_dimensions`):
  ```python
  from sqlalchemy.orm import Session
  import etl.grapher.model as gm
  from apps.indicator_upgrade.upgrade import push_new_narrative_charts_cli
  from etl.config import OWID_ENV
  with Session(OWID_ENV.engine) as session:
      ncs = gm.NarrativeChart.load_narrative_charts_by_parent_chart_ids(session, [<parent_chart_id>])
  ncs = [nc for nc in ncs if nc.id in {<stale_nc_ids>}]
  errors = push_new_narrative_charts_cli(ncs, {<old_var_id>: <new_var_id>})
  ```
- **Pick `<new_var_id>` by matching the PARENT chart, not by short_name.** A stale narrative pin is often a *legacy, pre-dimensional* variable — an old PPP year, or a flat short_name like `headcount_215` — with **no short_name twin** in the new dataset, so the version-bump mapping (and any `shortName` join) can't reach it. A narrative chart is just a framing of its parent, so the correct target is **whatever indicator the parent chart uses now** (after the regular-chart upgrade has run). Read the parent's current `variableId`s and map each stale pin to the parent's equivalent by indicator role:
  ```python
  import json
  pc = OWID_ENV.read_sql("SELECT cc.config FROM charts c JOIN chart_configs cc ON c.configId=cc.id WHERE c.id=%(i)s", params={"i": <parent_chart_id>})["config"].iloc[0]
  parent_var_ids = [d["variableId"] for d in json.loads(pc)["dimensions"]]  # the targets to map onto
  ```
  Different narrative charts (and even one chart's multiple pins) can come from *different* stale versions, so build the mapping **per parent**, not with one global dict (e.g. a $2.15/2017-PPP legacy pin → the parent's current $3/2021-PPP variable).
- **`push_new_narrative_charts_cli` takes the mapping directly** (no `WizardDB.add_variable_mapping` needed) — pass `{stale_id: parent_var_id}`.
- **The auto `upgrade` only visits narrative charts when ≥1 regular chart is upgraded in the *same* run.** Re-running `etl indicator-upgrade` after the regular charts are already remapped is a silent no-op for narratives — call `push_new_narrative_charts_cli` directly instead.
- **Verify with a fresh API read after the update:** `AdminAPI(OWID_ENV).get_narrative_chart(id)["configFull"]` re-reads the just-rematerialized full config (the PUT recomputes and stores it); re-using a rendered-config value fetched *before* the update (or from a still-open SQL session's snapshot) will mislead you into thinking nothing changed. Note that `configFull` is itself the stored materialized full — fresh right after a save, but it goes stale again whenever the parent is edited later (see below).
- **Watch for stale FAUST overrides.** These charts often also pin an old subtitle/footnote (e.g. "$2.15 per day" / "2017 prices") that no longer matches the parent. `push_new_narrative_charts_cli` migrates the *indicator* but only **warns** about the text — the fix is to reset the flagged field to the parent's exact text to restore inheritance (identical values drop out of the patch). **Always ask the user before changing FAUST**: it's reader-facing editorial text (Footnote, Axis, Unit, Subtitle, Title), so confirm the reset/rewrite first — never fold a FAUST change silently into the indicator upgrade. (Use `_find_stale_faust_overrides(patch, parent_config, mapping)` to list exactly which fields are stale; set only those to the parent's value and PUT via `AdminAPI.update_narrative_chart`. Leave numeric display overrides like `tolerance` alone unless asked — they may be intentional.)
  Then re-run the scan and confirm it's empty.
- **The upgrader's stale-FAUST warnings only cover narrative charts visited in that run** (those whose parent was in the mapping). After the upgrade, run `_find_stale_faust_overrides` across **every** narrative chart carrying the dataset's variables, and pair it with a plain grep of the patches for **old unit/base-year strings** — the similarity check misses notes whose wording diverged from the parent, and pinned notes can be **several releases stale**, not just one.
- **Editing a parent chart's FAUST does not immediately reach its narrative children.** Saving a parent does not cascade: a child's rendered config is rematerialized only when the *child* is saved, so after a parent edit it keeps serving the old inherited text (stored config *and* render) even though the field isn't pinned in the child's patch. To force re-derivation, re-save the child's **stored patch** unchanged (`AdminAPI.update_narrative_chart(id, patch)`). This is safe because the endpoint treats any payload as a full config and recomputes both stored configs against the *current* parent — `patch = diff(payload, parent)`, `full = merge(parent, patch)` (`updateNarrativeChart` in grapher's `adminSiteServer/apiRoutes/narrativeCharts.ts`) — and a stored patch always carries `$schema` + `dimensions` plus the always-persisted props (entity/time/tab/chart-type selection), so pinned fields stay pinned and everything else re-inherits from the parent. Do **not** "refresh" by fetching `configFull` and PUTting it back: in this scenario that fetches the **stale** materialized full, and diffing it against the new parent pins the old inherited text into the child's patch as an override — permanently freezing exactly the text you meant to refresh. (PUTting a full config is the right pattern only when you *mean* to change the resolved view — the indicator remaps in `apps/indicator_upgrade/upgrade.py` and `apps/chart_sync/cli.py` edit the merged config first, then PUT it.) The re-save is required, not optional: nothing rematerializes the child on its own — the site render reads the same stored full — so waiting and re-checking never fixes it. Equally, never conclude from reading the child's stored config or render that the parent edit didn't take; it did, the child just hasn't been re-derived yet.

## Guardrails and tips

- **Metadata rewrites don't reach charts that pin their own FAUST.** When an update changes methodology or scope wording in indicator metadata (`grapher_config.note`, `description_short`, deflator/source claims), query the authored layer (the `chart_configs` row named by `patchConfigId`) for every affected chart (published *and* draft) to **detect** which FAUST fields are pinned: any chart whose patch overrides `title`/`subtitle`/`note`/`sourceDesc` keeps the stale text no matter what the indicator now says (`sourceDesc` is the chart's own source line; it overrides the indicator's attribution, so an old year range in it survives every update). Propose the minimal text edit (usually one sentence), **ask before changing** (reader-facing FAUST), then apply via the staging admin API with the **full config as the payload** — fetch the rendered config (`gm.Chart.config`, or `chart_configs.config` via `charts.configId`), edit the field, and pass that to `apps.chart_sync.admin_api.AdminAPI.update_chart`; the server re-derives the stored patch by diffing against the inherited layer, so inheritance survives. Do **not** PUT the bare patch: for charts inheriting from an indicator `grapher_config`, fields present only in the rendered config are silently dropped (in-repo callers like `apps/indicator_upgrade` submit `chart.config`, the resolved full config, for exactly this reason). Verify on the staging SVG render, and make sure the chart's diff gets **approved in Chart Diff before merge**: chart-sync copies a staging chart to production only when its diff is approved (`apps/chart_sync/cli.py` checks `diff.is_approved`; pending diffs are skipped), so an unapproved FAUST edit silently stays behind on staging while the PR merges. After the production bake, spot-check the live chart SVG for the new wording. When many charts pin the same sentence with an embedded year (deflator base years especially), swap by **literal substring** (`constant 2023 US$` → `constant 2024 US$`), never by year-regex — neighbouring years in the same note (a GDP PPP year, a methodology-break year) must not move. And if the pinned sentence will restale at every release, propose the durable fix alongside: move it into indicator metadata via a `definitions` variable (e.g. `constant {definitions.inflation_year} US$`) and clear the chart-level overrides in a follow-up.
  **Clearing a pinned FAUST field to "restore inheritance" is only safe if the field is actually in the inherited layer — check first.** Chart FAUST inherits from `presentation.grapher_config` *only*; `presentation.title_public` does **not** enter the chart-config inherited layer, so a chart whose sole override is `title` has nothing to fall back to, and clearing it leaves the chart titleless. Read the layer before touching the chart — `variables.patchConfigIdETL` → `chart_configs.config` shows exactly which keys it carries. When the field is missing, the fix is two steps in order: add it to `presentation.grapher_config` in garden, rebuild and upload (`grapher://` for the MySQL upsert), confirm it now appears in the inherited layer, and only then clear the chart-level override by PUTting the full config with that field set to the inherited value (identical values drop out of the patch). Verify on the rendered SVG, not just the stored config.
- **Indicator Upgrader CLI for one-shot chart remaps**: when v1 → v2 short_names change so much that the auto-upgrader can't match them, drive the remap manually. Write a small script that calls `WizardDB.add_variable_mapping(mapping={old_id: new_id, ...}, dataset_id_old=..., dataset_id_new=..., comments="...")` with the explicit pairs, then run `from apps.indicator_upgrade.upgrade import cli_upgrade_indicators; cli_upgrade_indicators(dry_run=True)` to preview affected charts, and `(dry_run=False)` to apply. Mappings stay in the wizard DB until `WizardDB.delete_variable_mapping()` is called, so a slug-collision failure can be recovered by fixing the slug and rerunning the upgrade — only un-upgraded charts get reattempted. Run it with `STAGING=<branch>` so it reads and writes that branch's staging DB.
