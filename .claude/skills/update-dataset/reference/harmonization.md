# Steps 5c and 5d: country harmonization and region-provider drift

Done when: checklist items `[5c]`, `[5d]` are closed with evidence (`scripts/progress.py check <short_name>`).

Contents:

- 5c) Country harmonization audit
- 5d) Region-provider drift — if this dataset *defines* OWID regions, propagate the change

## 5c) Country harmonization audit

Run after the garden step completes (and after 5b if it ran). Verifies that the country entities reaching the garden output are canonical, and that the mappings/exclusions consumed by `paths.regions.harmonize_names(...)` are well-formed. Output: `workbench/<short_name>/harmonization_audit.md`.

**Modern API.** Garden steps should be calling `paths.regions.harmonize_names(tb, country_col=..., countries_file=..., excluded_countries_file=...)` — the wrapper in `etl/data_helpers/geo.py`. If you find a step still using the deprecated `geo.harmonize_countries(...)` directly, step 1b's `/check-outdated-practices` should already have flagged it; treat that as a separate cleanup. The audit below is API-agnostic — both call sites end up emitting the same three warning strings.

**Source of truth.** Canonical names come from **two** datasets, both consulted by the harmonizer:

- `data/garden/regions/2023-01-01/regions` — countries, continents, and OWID-defined aggregates. The runtime authority is `paths.regions.tb_regions["name"]`. This is built from `etl/steps/data/garden/regions/2023-01-01/regions.yml` plus a merge with `regions.codes.csv` and field defaults — **don't parse the YAML in isolation** or you'll miss the legacy entries and produce false positives.
- `data/garden/wb/<latest>/income_groups` — the four World Bank income-group aggregates (`High-income countries`, `Upper-middle-income countries`, `Lower-middle-income countries`, `Low-income countries`). OWID treats the **latest** version of this dataset as the official one, so the audit must resolve the version dynamically (don't pin a date — it goes stale when WB publishes a refresh). The names live in the `classification` column of the `income_groups_latest` table.

The audit's "canonical" set is the union of these two. A `.countries.json` entry looks like `"Source name": "Target name"` — the audit checks that every **target name** (the value the source gets harmonized to) appears in *either* dataset. Anything else is flagged.

**Run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py checks <short_name> harmonization`.** It does steps 1–6 below: re-runs the garden step into `workbench/<short_name>/harmonization.log`, reads the three warnings, resolves the canonical set from the latest built regions and income-groups datasets (it stops when the regions dataset isn't built, and notes when income groups aren't), runs the three checks, and writes `harmonization_audit.md` with every flagged entity and its verdict (stop, or nothing blocks). The steps say what each check means, so you can triage what it flags.

Two things the audit does so that its verdict means something:

- **It stops only on what is new.** A target, an output entity or an excluded entry that the old version already had (in its `.countries.json`, its built garden dataset, its `.excluded_countries.json`) was accepted in an earlier update. The verdict counts those in one line and the file lists them last; they don't stop this update. When the old version isn't on disk, the audit says so and counts every entry as new.
- **It doesn't read an empty section as clean when the step turns the warning off.** A step that passes `warn_on_unused_countries=False`, `warn_on_unknown_excluded_countries=False`, `warn_on_missing_countries=False` or `show_full_warning=False` never logs that list. The audit then computes the unused mappings and unknown exclusions itself (entries that appear in no text column of the meadow tables), or says "not checked" with the reason.

1. **Capture a fresh garden log:**

2. **Scan the log for the three harmonization warnings.** These are emitted by `etl/data_helpers/geo.py` (excluded list) and `lib/datautils/owid/datautils/dataframes.py` (mapping warnings) — the wording is stable:
   For each warning, the entity list follows on subsequent lines (because `harmonize_countries()` is called with `show_full_warning=True` by default). Capture them.

3. **Validate `.countries.json` target names against canonical regions + income groups.** Each entry maps a source name (key) to a target / harmonized name (value); this check looks at the values. For each garden step in this update:
   A non-empty list of targets not in the canonical set means the mapping points at entities that aren't registered in either the regions catalog or the income-groups dataset. This isn't automatically a bug — it's a heads-up. **Stop and decide with the user before proceeding** — same pattern as the global "Checkpoints — when to pause" section at the top of this skill. Common causes (in order from "fix" to "accept"): typo, retired alias used as canonical, casing/whitespace mismatch, or a custom aggregate the source defines that OWID has no equivalent for. For typos/casing — fix the JSON. **Judge each target by name, never by its suffix:** one provider can have several canonical suffixes for different levels (the UN's continents are canonical as `(UN)`, its subregions only as `(UN M49)` / `(UN SDG)`), so a suffix that is wrong on one target can be canonical on another. Before proposing renames, run this check on the *existing* mapping, keep every target it doesn't list, and propose new names only for the targets it does list.

   **If the unmatched targets are a provider's regional grouping that OWID doesn't define yet** — the targets the audit notes as looking like a provider's regions (`"(Provider)"`-suffixed names like `"Europe (WB)"`, `"Sub-Saharan Africa (ILO)"`), or the source ships a `region`/`subregion` column feeding these — don't just accept them as outside-the-system. The proper fix is to **add that provider's regions to the regions dataset with the `/add-provider-regions` skill** (separate PR): they then become canonical, merge with regions/population infrastructure, and get a `{provider}_region` map indicator, instead of living outside the system. Surface this to the user and offer to run `/add-provider-regions`. Only for genuinely one-off, non-geographic groupings the regions system shouldn't own (BRICS, G7, G20) — accept and note in the PR description that those live outside the canonical system. For a real new historical region — add an entry to `regions.yml` in a separate PR.

   **Name an aggregate kept outside the canonical system the way the producer's other recent datasets already name it** (grep their `.countries.json`), so it stays one entity across datasets: an OECD-wide aggregate is `OECD countries` whatever the source labels it (`OECD`, `OECD average`, `OECD average country`), and every label a step's inputs use for that same aggregate maps to it. When a source ships two OECD-wide rows with different definitions (a group total and an "average country" benchmark), give `OECD countries` only to the one defined like the existing entity, and keep the other under its own name or exclude it. Renaming an entity already in use means migrating every surface that pins the old name in the same change (MDim `default_selection`, chart `selectedEntityNames`, `focusedSeriesNames` and `selectedEntityColors`, explorer and narrative-chart configs, article `country=` links): find them with `/find-chart-references` and confirm with the step 7 `/check-empty-entities` audit.

4. **Audit `.excluded_countries.json`.** The file is optional; skip if it doesn't exist, and delete it if it is empty (`[]`). Before deleting, check the garden step: if it passes `excluded_countries_file=paths.excluded_countries_path` explicitly (older `geo.harmonize_countries` calls), that path is loaded unconditionally and the step fails with `FileNotFoundError`, so drop the argument (or move to `paths.regions.harmonize_names`, which loads the file only when it exists) in the same change:
   The canonical entries the audit finds in the excluded list ("Excluded entries matching canonical regions") are the actionable signal: each entry is a known country/region that we are dropping. Sometimes this is intentional (e.g. dropping "World" rows because the source double-counts them) — surface, don't auto-fix. **Pause and ask the user** if the list is non-empty. The full list is dumped so the LLM can also eyeball it for entities that aren't in `canonical` but look like real countries (typos, alternative names) we should be mapping rather than dropping.

5. **Audit garden output entities.** Always run this check, regardless of whether `.countries.json` exists or is populated — JSON mappings describe *inputs* to the harmonizer, but the entities that actually reach Grapher are whatever sits in the `country` column/index of the built garden tables. Inline `country` assignments (e.g. hardcoded `tb["country"] = "England and Wales"`) and post-harmonization mutations both bypass the JSON check entirely; this is the only step that catches them.
   Same triage rules as the JSON-targets check (step 3): typo / casing / alias / legitimately custom aggregate. A non-empty list means at least one entity that ships to Grapher isn't registered in either the regions catalog or the income-groups dataset. **Stop and decide with the user before proceeding.** Common fixes: typo or casing → patch the inline assignment (or `.countries.json`, whichever is the source) so the value matches the canonical name; alias → switch to the canonical name; legitimate custom aggregate → accept and note in the PR description that the entity lives outside the canonical system.

6. **Write findings** to `workbench/<short_name>/harmonization_audit.md` with six sections, populated only when non-empty. **Each section must list every flagged entity that is new in this version**, not just a count — counts alone aren't actionable, the user (or you) needs to read the actual names to judge whether each is intentional. The ones carried over from the old version are a count, with their list at the end of the file. For long lists (>20 entries) group by pattern when the grouping is obvious (e.g. ILO's `" (ILO)"`-suffixed regions vs. international orgs vs. derived "World ..." aggregates) so the reviewer can scan categories instead of one flat list. Sections:
   - `## Missing in mapping` — countries in source data not in `.countries.json` (from log warning #1) — list each missing source name
   - `## Unused mappings` — `.countries.json` entries the data never used (warning #2) — list each unused source→target pair
   - `## Unknown excluded entries` — `.excluded_countries.json` entries not present in source data (warning #3) — list each
   - `## Targets not in OWID's canonical regions or income groups` — target names from `.countries.json` that aren't registered in either dataset (step 3) — list each target name and the source names that map to it
   - `## Excluded entries matching canonical regions` — possible over-exclusion (step 4) — list each
   - `## Garden output entities not in OWID's canonical regions or income groups` — distinct `country` values found in the built garden tables that aren't in canonical regions or income groups (step 5) — list each entity

7. **Surface in PR.** If any section was populated, add a collapsed "Harmonization audit" section to the PR description (after the per-step sections) **with the same listings**, not just a summary (`pr body` does, leaving the carried-over lists as their count). Empty sections can be omitted.

**When a source's entity names or codes change** (a new channel, a renamed list), match each old entity to its new code by its values (yearly sums within about 1%), not by name or by the producer's correspondence table, which can miss entities or map one to another. Before excluding a new code that matched nothing, compare its values with every entity the old version published: an unfamiliar name can be an old entity renamed. Assert in meadow that no two codes share a name.

**When you report progress to the user during the workflow, never just give a count — always include the list (or grouped categories) so they can judge in one glance.**

**Checkpoint summary:**
- "Targets not in OWID's canonical regions or income groups" or "Garden output entities not in OWID's canonical regions or income groups" with entries new in this version, or "Missing in mapping" non-empty ⇒ stop, decide with user.
- "Excluded entries matching canonical regions" with entries new in this version ⇒ stop, ask whether each exclusion is intentional.
- "Unused mappings" or "Unknown excluded entries" non-empty ⇒ surface in PR description; not a blocker.
- "Not checked" non-empty ⇒ say so in the PR description: that part of the audit didn't run.

## 5d) Region-provider drift — if this dataset *defines* OWID regions, propagate the change

The harmonization audit (5c-3) catches providers **not yet** in `regions.yml`. This check is the counterpart: a provider whose aggregates are **already** in `regions.yml` can change its regions on a version bump (new/removed/renamed regions, or shifted country membership), and `regions.yml` won't update itself.

- **Does this dataset own regions?** `grep "defined_by: <provider>" etl/steps/data/garden/regions/2023-01-01/regions.yml` (e.g. `ilo_1`/`ilo_2`, `maddison`, `wid`, `wb`, `who`), matching every set of the producer, not just the one named after the dataset: membership sets such as `oecd_members`, `oecd_dac` and `oecd_oda` belong to any OECD dataset. No matches ⇒ skip this step.
- **Sets defined by a reference page** (a members page or an official list, rather than the dataset) get their own check: the set's section header in `regions.yml` names that page, and its `# NOTE:` says what to re-check at an update and against which dataset. Follow it, and diff the page's current list against the members the same way.
- **Re-extract** the provider's region→country mapping from the **new** version — from the same source the regions were originally derived from (a `region`/`subregion` column, region entities, or a table-of-contents tier; see `/add-provider-regions` Step 1) — and **diff it against `regions.yml`** (`defined_by: <provider>` members), set-equality per region, plus new/removed/renamed regions. If the new version no longer carries the composition, the provider's section in the [world-region-map-definitions](https://ourworldindata.org/world-region-map-definitions) article links to the defining source — use it to re-derive the provider's **existing** regions (regions newly introduced by this update won't be documented there yet — get those from the source or ask the user).
- **If it drifted:** **stop and decide with the user** (composition changes move every region-aggregated value downstream), then update `regions.yml` and re-propagate via **`/add-provider-regions`** — rebuild garden regions, refresh the `{provider}_region` grapher indicators + metadata, regenerate owid-grapher `regions.data.ts` (`runRegionsUpdater`), and update the article section.
- **If unchanged:** note it and move on.
- **A comparison of two empty sets passes.** When you check members against the data with a snippet, print how many entities each side holds before reading the result.
