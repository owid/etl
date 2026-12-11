---
name: add-provider-regions
description: >-
  Add an external provider's regional aggregation (e.g. World Bank, WHO, Maddison, WID, ILO) or a membership
  group (e.g. OECD members, EU members, DAC donors, ODA recipients) to OWID's regions dataset — definitions in
  regions.yml, per-set grapher map indicators, and metadata — then register it in owid-grapher with its region
  hover, propose each region's chart color (ContinentColors) and map color (MapContinentColors) for design
  sign-off, record the agreed palette on the design team's Figma board, and add the matching section to the
  world-region-map-definitions article. First checks whether the provider's dataset already encodes the regions
  and their country composition; if not, asks the user for a reference (link/doc) to derive it from. Trigger
  when the user wants to add/define a provider's world regions or a membership group, expose "{Provider}
  regions" on a map, add a region hover, pick or fix the colors of a provider's regions, or migrate an
  in-dataset region variable to the shared regions dataset.
metadata:
  internal: true
  owner: paarriagadap
---

# Add provider regions

Add an external data provider's regional grouping (World Bank, WHO, UN, IEA, Pew, Maddison, WID, ILO, …) to OWID's shared regions dataset. The regions are defined once in `regions.yml`; the grapher step then turns each provider into a categorical country→region map indicator (`{defined_by}_region`) that powers the [world-region-map-definitions](https://ourworldindata.org/world-region-map-definitions) page.

There are two repos involved: the **`etl`** repo (Steps 1–8 — definitions, indicators, metadata, optional chart migration) and the **`owid-grapher`** repo (Step 9 — registering the provider in the frontend so its regions show up in entity selectors, tooltips, and admin presets). The owid-grapher work is a separate PR, previewed from the ETL branch's staging catalog and merged only *after* the ETL regions are merged and published to the catalog. Step 10 adds the provider to the public article.

**The defining principle of this skill:** the country composition of each region must come from the *source* — either the provider's own dataset or a reference document the provider publishes — and be verified by set-equality. Never hand-type or guess which countries belong to a region.

**Two kinds of region set.** Most providers publish a *partition of the world into regions*, named `<Region> (<Provider>)`; the steps below describe that case. A *membership group* — OECD members, EU members, the donors that report aid to the OECD, the countries eligible for aid — is a set of countries plus the countries outside it, and its names usually already appear **without** a suffix in our data ("OECD countries", "European Union (27)"). Membership groups follow the same steps with the differences in [`reference/membership-groups.md`](reference/membership-groups.md); read it before Step 3 whenever the request is about a group rather than regions.

## Order of work

The two PRs, the article and the design review run in parallel, but they finish in a fixed order. Work through them in this sequence:

1. **Read the sources and the data** (Step 1): the provider's documentation, the composition in its dataset, and which of our datasets already carry these regions or their aggregates under other names. Read the provider's pages with WebFetch, and in Chrome when the site refuses it.
2. **Settle the structure and the names with the user** before editing anything: how many sets (Step 3, and for groups whether they overlap), the names of each region and of the countries outside a group, and which existing aggregates to rename to match.
3. **Build the ETL side** (Steps 2–6): generate the `regions.yml` section with a script, add the metadata, build, and verify every set against the source.
4. **Rename matching aggregates in other datasets in the same PR**, and fix every chart, MDim, explorer and narrative chart that names an old entity, on the ETL branch's staging server.
5. **Open the ETL PR** (Step 8) and start its review loop.
6. **Create one map chart per set** on the ETL staging server (Step 7 when an old chart exists). The article and the Figma board both show these maps, and chart-diff carries them to production.
7. **Open the owid-grapher branch** from the ETL staging catalog (`ETL_REGIONS_URL`, Step 9): registries, hover text, colors. Check `/admin/test-region-maps` and the hover on real staging charts.
8. **Get the colors signed off** on the Figma board, then apply the changes.
9. **Propose the article sections** as suggestions (Step 10), and fix any Details on Demand (DoD) that the hover or indicator text links to.
10. **Close both review loops**, then merge the ETL PR late in the UK day (Step 8). Request the owid-grapher code review with snapshots of the hovers in the PR body.
11. **After the ETL merge and the production rebuild:** regenerate `regions.data.ts` from production and push it, have the article suggestions accepted, then merge the owid-grapher PR. The hover links depend on the article's headings, so they merge in that order.
12. **After the owid-grapher deploy:** check the hovers on production, then announce the addition in #tech-updates (Step 11).

A rename made during review (an entity, a region, a hover text) loops back: re-check the charts that name it (item 4), regenerate the preview `regions.data.ts` (item 7), and re-check the hover on staging.

## Inputs

- **Provider** — name and a short slug for `defined_by` (e.g. `wb`, `who`, `maddison`). Region names will be suffixed `(Provider)`.
- **Dataset path** (if one exists) — the provider's garden/grapher dataset, e.g. `data/garden/<ns>/<version>/<short_name>`. Many providers ship their regional grouping inside their own dataset.
- **Reference URL** (optional) — where the provider publishes the classification, used only if the dataset doesn't encode it.

All paths below are repo-relative. Always use `.venv/bin/` for `python`/`etl`/`etlr`.

The files you'll touch in **`etl`**:
- `etl/steps/data/garden/regions/2023-01-01/regions.yml` — region definitions (the header comment documents every field).
- `etl/steps/data/grapher/regions/2023-01-01/regions.py` — builds the `{defined_by}_region` indicators (only edit for a cross-tier back-fill, Step 3).
- `etl/steps/data/grapher/regions/2023-01-01/regions.meta.override.yml` — origin anchors + per-indicator metadata.
- **Not** `regions.codes.csv` — that file lists countries and OWID historical codes only; provider aggregates never go there.

And in **`owid-grapher`** (Step 9, separate PR): the auto-generated `packages/@ourworldindata/utils/src/regions/regions.data.ts`, a few hand-maintained label registries, and the two region-color dictionaries in `packages/@ourworldindata/grapher/src/color/CustomSchemes.ts`. Reference PRs: [owid/owid-grapher#6465](https://github.com/owid/owid-grapher/pull/6465) (IEA regions) and [#6852](https://github.com/owid/owid-grapher/pull/6852) (regions colored by name on categorical maps).

---

## Step 1 — Find the region composition (the key check)

Inspect the provider's dataset for an embedded aggregation, in this priority order:

1. A categorical **`region` / `subregion` column** mapping each country to its region.
2. **Region entities** present as rows in the data (e.g. `"East Asia (Provider)"` alongside countries).
3. A **table-of-contents / dictionary table** with tier columns (some providers ship `*_region`, `*_subregion_broad`, `*_subregion_detailed` style columns — these are authoritative tier definitions).

```python
from owid.catalog import Dataset
ds = Dataset("data/garden/<ns>/<version>/<short_name>")
print(ds.table_names)
tb = ds.read("<table>", safe_types=False)
print([c for c in tb.columns])
# region column -> country mapping:
print(tb.dropna(subset=["region"]).groupby("region")["country"].unique())
# or region entities present in the data:
print(sorted(c for c in tb["country"].unique() if "(" in str(c)))
```

**If the composition is in the data:** derive each region's member set directly from it. This is the source of truth.

**If it is NOT in the data:** ask the user for a **reference** — a link, PDF, or doc where the provider publishes the classification (e.g. a "regional groupings" page or methodology annex). Fetch it with WebFetch (in Chrome when the site refuses it) and derive membership from there. Keep the reference URL; it becomes the origin `url_main` in Step 6.

---

## Step 2 — Resolve members to OWID region codes

Each member must map to a code that exists in `regions.yml`. Use `regions.codes.csv` for ISO alpha-2/alpha-3, with a name/alias fallback for non-standard codes (microstates, Kosovo-style cases).

```python
import csv, yaml
regions = yaml.safe_load(open("etl/steps/data/garden/regions/2023-01-01/regions.yml"))
by_code = {r["code"]: r for r in regions}
name_to_code = {}
for r in regions:
    name_to_code.setdefault(r["name"], r["code"])
    for a in r.get("aliases", []):
        name_to_code.setdefault(a, r["code"])
alpha2, alpha3 = {}, {}
for row in csv.DictReader(open("etl/steps/data/garden/regions/2023-01-01/regions.codes.csv")):
    if row["iso_alpha2"]: alpha2[row["iso_alpha2"]] = row["code"]
    if row["iso_alpha3"]: alpha3[row["iso_alpha3"]] = row["code"]

def resolve(member):  # member is a provider country name or code
    return alpha2.get(member) or alpha3.get(member) or name_to_code.get(member)

unresolved = [m for m in provider_members if resolve(m) is None]
assert not unresolved, f"Resolve these before continuing: {unresolved}"
```

Handle deliberately:
- **Historical entities** the provider assigns to a region (`OWID_USS`, `OWID_CZS`, `OWID_YGS`, `OWID_SDN`, …) — include them where the source does.
- **OWID aggregate codes** (e.g. Channel Islands `OWID_CIS`) — if the provider lists a sub-territory that OWID models as an aggregate, decide once where it lives and avoid listing it twice across regions (the garden step's duplicate-member check will catch a double-count). Document any such choice with a `# NOTE:` in the YAML.
- A region's `members` may reference **other aggregate codes** (not just countries); the garden step's `replace_aggregate_members` expands them recursively (see UN M49 in `regions.yml` for the pattern).

---

## Step 3 — Decide the tier structure

- **Single flat partition** (most providers): one `defined_by: <provider>`, one indicator. Done.
- **Hierarchical provider** (broad regions split into subregions): use **one `defined_by` per level** — `<provider>_1` (broadest), `<provider>_2`, … Look at the existing `un_m49_1/2/3` and `ilo_1/ilo_2` sections in `regions.yml` as templates.

Why split: the grapher step inverts *all* aggregates sharing a `defined_by` into a single country→region column. If two tiers share one `defined_by`, every country lands in 2+ regions, producing `"belongs to multiple regions"` warnings and a scrambled, order-dependent indicator. One `defined_by` per level keeps each indicator a clean partition.

Two rules for multi-tier providers:
- **Completeness:** each kept tier must partition the provider's covered world. You cannot keep a sub-breakdown of one parent without its siblings — e.g. if you keep one parent's sub-regions, keep every parent's, so the tier still covers everyone. Drop intermediate levels that don't form a complete partition; keep only tiers that are both useful and complete.
- **Region shared across tiers:** when one region exists at two levels (a broad region with no finer breakdown), it carries a single `defined_by`, so it appears natively in only one indicator. Tag it at one level, then **back-fill** it into the other level's indicator in the grapher step (Step 6c).

---

## Step 4 — Edit `regions.yml`

Append a section, delimited like the others:

```yaml
##########
# <Provider full name>
##########
- code: PROVIDER_XXX
  name: "<Region> (<Provider>)"
  region_type: "aggregate"
  defined_by: <provider>            # or <provider>_1 / <provider>_2 for tiers
  members:
    - ISO3
    - ISO3
    - PROVIDER_SUB                  # may reference another aggregate code
```

- **Names** carry the `(Provider)` suffix and should match the entity names the provider's own dataset publishes (so charts line up).
- **Codes** are `PROVIDER_XXX`, uppercase, unique.
- For composite levels whose members are sub-aggregates, you can either list the sub-aggregate codes (expanded recursively) or list the union of countries directly. When you need the country union, compute it programmatically rather than hand-typing:

```python
def expand(code):
    out = []
    for m in by_code[code]["members"]:
        out.extend(expand(m) if m in by_code and m.startswith("PROVIDER_") else [m])
    return sorted(set(out))
```

For anything beyond a couple of regions, **regenerate the whole provider section with a small script** (compute members, emit the YAML block, splice it into the file) rather than many manual edits — it's less error-prone and keeps formatting uniform.

---

## Step 5 — Build and verify the garden step

```bash
.venv/bin/etlr data://garden/regions/2023-01-01/regions
```

(No `--force` — editing the YAML is enough to trigger a rebuild.) The step runs sanity checks: unique codes/names, unique members within a region, all referenced codes exist, and cycle detection during aggregate expansion.

Then verify against the source and the partition property:

```python
from owid.catalog import Dataset
import json
tb = Dataset("data/garden/regions/2023-01-01/regions").read("regions").reset_index()

# 1) set-equality vs the source mapping (expected = region -> set of OWID codes from Step 1/2)
m = {r["code"]: set(json.loads(r["members"])) for _, r in tb[tb["defined_by"].str.startswith("<provider>")].iterrows()}
for code, exp in expected.items():
    assert m[code] == exp, f"{code}: missing {exp - m[code]}, extra {m[code] - exp}"

# 2) each tier partitions the same set and is pairwise-disjoint
for tier, codes in {"<provider>_1": [...], "<provider>_2": [...]}.items():
    union = set().union(*(m[c] for c in codes))
    for i, a in enumerate(codes):
        for b in codes[i+1:]:
            assert not (m[a] & m[b]), f"{a} & {b} overlap in {tier}"
    print(tier, len(union), "countries")
```

If a sanity check fails, fix the upstream logic or the membership — don't suppress the assertion.

---

## Step 6 — Grapher indicators + metadata

The grapher step auto-creates a `{defined_by}_region` column for every `defined_by`. Each needs a metadata block or the build fails on a missing title (`grapher_checks`).

**6a. Origin anchor** — add to the `definitions:` block in `regions.meta.override.yml`, taken from the provider dataset's *actual* origin:

```python
from owid.catalog import Dataset
ds = Dataset("data/garden/<ns>/<version>/<short_name>")
tb = ds.read(ds.table_names[0], safe_types=False)
o = tb[[c for c in tb.columns if c not in ("country", "year")][0]].metadata.origins[0]
print(o.producer, "|", o.title, "|", o.url_main, "|", o.date_accessed, "|", o.attribution, "|", o.attribution_short)
```

```yaml
  origins_<provider>: &origins_<provider>
    producer: <producer>
    title: <title>
    url_main: <url_main>              # or the reference URL from Step 1
    date_accessed: "<YYYY-MM-DD>"
    attribution: <attribution>        # only if the source defines it
    attribution_short: <short>        # only if the source defines it
```

> **Omit `date_published`.** Region definitions are time-invariant; a publication year would render next to the source line below the chart, where it's meaningless.

**6b. Indicator block** — one per `{defined_by}_region`, under `tables.regions.variables`:

```yaml
      <provider>_region:                       # or <provider>_1_region / <provider>_2_region
        title: World regions according to <Provider>
        description_short: |-
          Regions as defined by <Provider full name>.
        type: ordinal
        sort:                                    # legend/map order — see ordering rule below
          - <Region> (<Provider>)
          - ...
        origins:
          - *origins_<provider>
        presentation:
          grapher_config:
            hideAnnotationFieldsInTitle:
              time: true                        # hide the placeholder data year in titles
            map:
              tooltipUseCustomLabels: true          # tooltip shows the stripped label too — see below
              colorScale:
                baseColorScheme: OwidCategoricalMap    # name-keyed region colors — see Step 9
                customCategoryLabels:
                  # one entry per region in `sort` — drops the suffix from the
                  # legend, and from the tooltip via the flag above
                  "<Region> (<Provider>)": "<Region>"
                customHiddenCategories:
                  "No data": true
                # No customCategoryColors. Colors live in MapContinentColors (Step 9),
                # keyed by region name; a block here would override them and fork the
                # source of truth.
```

> **`customCategoryLabels` alone only fixes the legend.** Hovering a country still shows the raw `"<Region> (<Provider>)"`, because the map tooltip falls back to the unformatted value unless **`map.tooltipUseCustomLabels: true`** is set (`MapChartState.formatValueForTooltip` — it looks up the bin's label only behind that flag). Set both, always, and give **every** region in `sort` a label entry: a region you miss keeps its suffix in the legend *and* the tooltip while its siblings lose theirs, which reads as a data error rather than a missing config line.

> **Set the palette, don't hardcode the colors.** A categorical map with no `baseColorScheme` falls back to `BuGn` — a sequential green ramp (`MapChartState.ts:53`). Region colors are only looked up by name when the map is on **`OwidCategoricalMap`**, the scheme that carries `colorMap: MapContinentColors`. Setting it on the *indicator* means every chart built on it inherits the palette (the same inheritance that already carries `customCategoryLabels`). A chart's **own** patch still wins over the inherited value, so once the chart exists, confirm on staging that it isn't patched to something else (`world-regions-according-to-pew` is patched to `continents` — a *chart* palette on a map, which pulls the strong colors instead of the muted ones).

> **Ordering rule for `sort`:** the map legend renders as a single row in `sort` order, so order the regions to read **left-to-right across a world map**. The house sweep is:
>
> **(North/Northern) America → Latin America / Caribbean → Africa (north to south within the slot) → Middle East / North Africa → Europe → CIS / Russia / Central Asia → South Asia → East and South-East Asia → Australia and New Zealand → Oceania**
>
> Drop what the provider doesn't have, keep the rest in this relative order. Three wrinkles worth knowing. **Europe sits after Africa and the Middle East**, because Europe and Africa share the same longitudes (Europe north, Africa south) so west-to-east alone can't separate them — the convention sweeps the southern band first. At sub-region granularity, a "Western Asia" that the provider models as *part of Asia* stays in the Asia block rather than moving up to the Middle East slot (compare `un_m49_2` with `ei`). And **which Africa regions land in the Africa slot depends on how the provider splits the continent**: where Africa has its own sub-regions they run north to south inside the slot — `Northern Africa` then `Sub-Saharan Africa` (`un_m49_2`, `ilo_2`), or `Northern Africa` then the compass sub-regions (`fao_2`). Where instead North Africa is folded into a *Middle East and North Africa* bucket, that bucket is not part of the Africa slot at all — it takes the Middle East slot — so `Sub-Saharan Africa` is alone in the Africa slot and therefore comes first (`wb`, `unsdg`, `pew`, `wid`, `fao_sdg`).
>
> **The order is defined twice — keep the two equal.** This `sort` drives the published map's legend; `customRegionDisplayOrder[<provider>]` in owid-grapher's `RegionTooltipData.ts` (Step 9) drives the legend of the mini-map in the region hover. When they diverge, the same provider lists its regions in two different orders on the same page. Treat `customRegionDisplayOrder` as the reference and copy it into `sort` verbatim; if you're adding a new provider, write the order once and paste it into both.

> **Reordering is only color-safe once the regions are pinned.** For a region with a `MapContinentColors` entry, `sort` moves legend positions and nothing else — the color follows the name. For a region **without** one, `OwidCategoricalMap` falls back to handing out palette colors *by position*, so reordering silently recolors the map. Check every region of the tier against `MapContinentColors` before touching `sort`: if any are unpinned, pin them first (Step 9, with the design sign-off) and reorder in the same change, or leave the order alone and say why in a `# NOTE:` beside it. The two edits look independent and are not.

**6c. Cross-tier back-fill** — if Step 3 found a region shared across tiers, add the masked back-fill (one extra `fillna`/masked assignment) to `grapher/regions/2023-01-01/regions.py` after the inversion loop, mirroring the existing `process_un_definitions` pattern.

**6d. Build and verify:**

```bash
.venv/bin/etlr data://grapher/regions/2023-01-01/regions
```

```python
from owid.catalog import Dataset
tb = Dataset("data/grapher/regions/2023-01-01/regions").read("regions")
for col in ["<provider>_region", ...]:
    o = tb[col].metadata.origins[0]
    print(col, tb[col].notna().sum(), "countries,", tb[col].nunique(), "categories | attr:", o.attribution_short, "| date_published:", o.date_published)
```

Confirm: the new columns exist with titles, attribution carried, `date_published` is `None`, **no `"belongs to multiple regions"` warning** in the build log, and (multi-tier) each indicator covers the full partition.

---

## Step 7 (optional) — Migrate an existing in-dataset region chart

Do this only if the provider's *own* dataset already has a `region` variable powering a region-definition map chart that should now read the shared indicator (an "indicator upgrade"). Skip otherwise.

Find the old variable and its chart on the staging DB for the current branch:

```python
from etl.config import OWID_ENV
# variables of the provider dataset (note: query % LIKE with params=)
OWID_ENV.read_sql("""
  SELECT v.id, v.shortName FROM variables v JOIN datasets d ON v.datasetId=d.id
  WHERE d.shortName=%(s)s AND v.shortName='region'
""", params={"s": "<short_name>"})
# charts using it — slug lives on chart_configs, not charts
OWID_ENV.read_sql("""
  SELECT c.id, cc.slug, cc.config->>'$.title' AS title
  FROM charts c JOIN chart_dimensions cd ON cd.chartId=c.id
  JOIN chart_configs cc ON cc.id=c.configId
  WHERE cd.variableId=%(v)s
""", params={"v": OLD_VAR_ID})
```

Repoint the chart at the new `{provider}_region` variable:

```python
from etl.config import OWID_ENV
from apps.chart_sync.admin_api import AdminAPI
api = AdminAPI(OWID_ENV)
cfg = api.get_chart_config(CHART_ID)
cfg["dimensions"] = [{"property": "y", "variableId": NEW_VAR_ID}]
cs = cfg.setdefault("map", {}).setdefault("colorScale", {})
# re-key the labels onto the NEW "(Provider)"-suffixed category values (the new
# variable's categories carry the suffix):
cs["customCategoryLabels"] = {f"{name} (<Provider>)": name for name in OLD_REGION_NAMES}
# put the map on the name-keyed palette and drop any hardcoded colors — the old
# chart's customCategoryColors would override MapContinentColors (Step 9):
cs["baseColorScheme"] = "OwidCategoricalMap"
cs.pop("customCategoryColors", None)
api.update_chart(CHART_ID, cfg)
```

Staging admin writes work behind Tailscale without `ADMIN_API_KEY`. The change surfaces in **chart-diff** for review before it reaches production. Verify by re-reading the config: dimensions point at the new variable, labels are re-keyed, `customCategoryColors` is gone, and the map renders in the muted map colors (chart-diff will show the color change — that's expected, and it's what Step 9 pins).

---

## Step 8 — Commit and open a PR

If not already on a feature branch, create one first with `etl pr "Add <Provider> regions" data`: it carries the uncommitted changes onto the new branch. The pre-commit hook runs `make check`.

```bash
git add etl/steps/data/garden/regions/2023-01-01/regions.yml \
        etl/steps/data/grapher/regions/2023-01-01/regions.meta.override.yml \
        etl/steps/data/grapher/regions/2023-01-01/regions.py   # if back-fill added
git commit -m "📊🤖 Add <Provider> regions to regions dataset"
```

Push. In the PR body, open with the disclosure blockquote (`> _Written by Claude <model name> — @<handle> at the wheel._`, model name = the model actually generating the content) and keep any reviewer attribution out of committed code/YAML.

> **Merge late in the day.** A change to `regions.yml` invalidates most of the DAG, so the post-merge deploy rebuilds for hours (see Step 9 → *Sequencing*). Merge the ETL PR in the evening, UK time, by scheduling it: a `/schedule <ISO time>` line as the last line of the PR body, in Europe/London time, merges it once all checks pass. Don't expect to chain straight into Step 9.

---

## Step 9 — Register the provider in owid-grapher (separate repo + PR)

The grapher frontend keeps its own copy of the regions and a few hand-maintained registries. The provider must be added there too, or its `(Provider)` entities won't be grouped/labelled correctly in entity selectors, map tooltips, and admin presets.

**Sequencing — and expect a long wait:** the frontend's `regions.data.ts` is regenerated from the **production** catalog (`https://catalog.ourworldindata.org/external/owid_grapher/latest/regions/regions.csv`). So the committed `regions.data.ts`, and the merge of the Step 9 PR, come **after** the ETL PR (Step 8) is merged *and* the `data://external/owid_grapher/latest/regions` step has rebuilt on prod; the work itself starts earlier, from the staging catalog (below). **That rebuild is slow — often hours, not minutes** — because editing the regions dataset invalidates a huge swath of the DAG (almost everything that aggregates by region or merges population/regions depends on it), so the post-merge deploy has a lot to rebuild before the new regions reach the catalog. Don't run `yarn runRegionsUpdater` until the regions are actually live there, or it'll regenerate from stale data. Verify first:

```bash
curl -s "https://catalog.ourworldindata.org/external/owid_grapher/latest/regions/regions.csv?nocache" | grep -c "PROVIDER_"
```

A non-zero count means it's ready. If you're waiting, poll this every few minutes rather than running the updater blind.

> **Preview from your ETL branch's staging catalog while you wait.** The updater reads `ETL_REGIONS_URL` if it's set (`devTools/regionsUpdater/update.ts`), and every ETL staging server publishes its own catalog on port 8881 with the same schema as prod. So you can regenerate `regions.data.ts` — and everything downstream of it, including the colors and the test page — before the ETL PR is anywhere near merged:
>
> **The host name is not the branch name — derive it, don't hand-write it.** `etl.config.get_container_name()` replaces `/`, `.` and `_` with `-`, strips a leading `staging-site-`, truncates what's left to **28 characters**, then drops any trailing hyphen. Substituting the raw branch (or truncating it yourself) silently produces a host that is either unreachable or, worse, *another* branch's staging server. Get it from the **etl** repo:
>
> ```bash
> .venv/bin/python -c "from etl.config import get_container_name; print(get_container_name('<etl-branch>'))"
> ```
>
> Then, in **owid-grapher**, use that value (it already carries the `staging-site-` prefix):
>
> ```bash
> ETL_REGIONS_URL="http://<container-name>.tail6e23.ts.net:8881/external/owid_grapher/latest/regions/regions.csv" \
>   yarn runRegionsUpdater
> ```
>
> Use this for previews and for the color review only — never merge the grapher PR on a staging-derived `regions.data.ts`. Once the regions are live on prod, re-run `yarn runRegionsUpdater` with no env var so the committed file is prod-derived, and push that regeneration as the last commit (see *Renaming existing regions* for why a stale/hand-edited `regions.data.ts` is a trap). The colors don't change in that regeneration — only the region data does.

Work in the `owid-grapher` repo on a new branch. Each aggregate in `regions.data.ts` carries two keys: its **region set** (`definedBy`, from `defined_by` in ETL, e.g. `ilo_2`) and its **publisher** (e.g. `ilo`), which the regions updater derives from the `(Publisher)` suffix of the name. Sets drive the hover and the admin presets; publishers drive the grouping in the entity selector. There are two ways to register a provider — `regionGroupLabels` in `RegionGroups.ts` splits them in its comments, *"Publishers whose regions are defined in regions.ts"* vs *"Publishers with no region definitions in regions.ts"*.

### Provider in the regions file — a region set

The provider's regions (with member countries) live in `regions.data.ts`. This is the natural outcome once you've added the provider to the ETL regions dataset (Steps 4–8), and it's what gives both entity-selector grouping **and** hover tooltips. Use it whenever the regions are formally defined.

1. **Regenerate `regions.data.ts`:**
   ```bash
   yarn runRegionsUpdater
   ```
   This fetches the catalog CSV and rewrites `packages/@ourworldindata/utils/src/regions/regions.data.ts` (auto-generated — never hand-edit). The new `PROVIDER_XXX` aggregates appear with `definedBy: "<provider>"` and `publisher: "<suffix slug>"`. The `RegionSet` / `RegionPublisher` / `TooltipKey` union types are *derived* from this file, so the new keys become known to the type system automatically. The updater prints a warning for each aggregate whose name has no `(Publisher)` suffix and leaves it out of its set: that is expected only for membership groups, whose publisher goes in the updater's `UNSUFFIXED_REGION_SET_PUBLISHERS` (`reference/membership-groups.md`).

2. **Add the hand-maintained labels** (TypeScript will fail to compile until each exhaustive `Record<…>` has an entry — that's your checklist):
   - `adminSiteClient/EntityPresets.ts` → `regionSetLabels`: `<defined_by>: "<Short> regions"`, one per set (short, for the admin dropdown).
   - `packages/@ourworldindata/grapher/src/core/RegionGroups.ts` → `regionGroupLabels`: `<publisher>: "<Provider full name> regions"`, once per publisher, in the *"defined in regions.ts"* group.
   - `packages/@ourworldindata/grapher/src/seriesLabel/RegionTooltipData.ts` → `descriptions`: `<defined_by>: "The **<Provider>** defines [N world regions](https://ourworldindata.org/world-region-map-definitions#<anchor>):"` — **embed the article link in the count phrase**, matching the WB/WHO/UN entries. `<anchor>` is the slug of the article-section heading for that set's map (e.g. `maddison-project-database-maddison`); you must add that section to the article — see **Step 10**. Optionally add a left-to-right map order to `customRegionDisplayOrder` (omit → alphabetical). See *"The region hover"* below for what these edits drive.
   - **If the publisher was registered suffix-only before**, remove it from `ADDITIONAL_REGION_PUBLISHERS` (`GrapherConstants.ts`) and move its `regionGroupLabels` entry to the *"defined in regions.ts"* group: the list is only for publishers the regions file doesn't define. Its other suffixed entities, which aren't in any set, keep grouping under its label.

### Suffix-only provider — an `ADDITIONAL_REGION_PUBLISHERS` entry (e.g. PIP, GCP)

The frontend recognizes the provider's entities purely by the `(Provider)` name suffix; no member definitions in `regions.data.ts`. Use this only when the regions are **not** in the ETL regions dataset — it's lighter, but there's no hover tooltip and no member validation.

- `packages/@ourworldindata/grapher/src/core/GrapherConstants.ts` → add the slug to `ADDITIONAL_REGION_PUBLISHERS` (this defines the `AdditionalRegionPublisher` type).
- `packages/@ourworldindata/grapher/src/core/RegionGroups.ts` → `regionGroupLabels`: `<provider>: "<Provider full name> regions"` (in the *"no region definitions"* group).
- No `RegionTooltipData` entry (its `TooltipKey` only covers region sets).

**Multi-level providers** define one region set *per level* (e.g. `un_m49_1/2/3`; ILO uses `ilo_1`/`ilo_2`) — each level gets its own `regionSetLabels` entry, sort order, and tooltip, while all levels share one publisher (`un_m49`, `ilo`) and so one `regionGroupLabels` entry.

> **An entity is matched to its publisher by its name suffix**, lowercased with spaces and underscores dropped (`parseLabel`, `toPublisherLookupKey`) — never by `definedBy`. So the suffix must be spelled the way the updater derives the publisher, or `publisherKey` comes back undefined, which **silently drops the entity from its group in the entity selector** even though the set exists (the hover still works: it follows the region's set). Check one region of each new set in a staging chart before calling the registration done.

### The region hover (tooltip) — region sets only, fully data-driven

When a Grapher chart plots a region entity (e.g. `"Sub-Saharan Africa (ILO)"`) as a series, hovering its label shows a tooltip with a description, a mini world map, and a legend (`RegionTooltip.tsx` → `RegionMap.tsx`). Worth understanding because it surprises people:

- **It is NOT tied to any published chart** and renders entirely from `regions.data.ts` + the registries — you don't need to publish a chart for hovers to work. The `descriptions` text *does* link into the `world-region-map-definitions` article (an anchor), so **add the matching section to that article (Step 10)** or the link lands on the page top. The tooltip itself renders regardless.
- **The mini-map's configuration is computed in code, not taken from your ETL metadata or the chart's `customCategoryColors`:**
  - *Membership* (which country → which region) comes from `regions.data.ts` (`getCountriesByRegion`); no-data countries fall back to gray.
  - *Geometry* is owid-grapher's bundled world geojson (`getGeoFeaturesForMap`).
  - *Colors* come from `getRegionsForKey`, which looks up **`MapContinentColors[regionName]` first** and only falls back to `CategoricalMapPalette17[index]` for regions that aren't pinned (where `index` is the region's position in **`customRegionDisplayOrder[<provider>]`** in `RegionTooltipData.ts` — or alphabetical if you omit it). Pin the provider's regions (next section) and the hover follows automatically.
- **So for a region set the hover is two required hand-edits in `RegionTooltipData.ts`** — `descriptions[<provider>]` (text + article link) and optionally `customRegionDisplayOrder[<provider>]` (left-to-right map order, which fixes the legend order and the fallback palette assignment) — **plus the color step below.**
- **Which map a region shows is its own `defined_by` tier**, because `regionTooltipTarget` returns `tooltipKey: region.definedBy` (in `SeriesLabelState.ts`) — *not* the name suffix. So for a multi-tier provider each tier needs its own `descriptions[<provider>_1]` / `descriptions[<provider>_2]` entry, and a region tagged `<provider>_1` always hovers to the level-1 map, one tagged `<provider>_2` to the level-2 map.
- **Keep the description to what the reader needs on top of the map**: who defines the set, linked to its own article section, and, in one clause, anything the map can't show (a total that also includes institutions, aid not assigned to a country). Write it, then cut it: a hover read over a chart takes a sentence or two.
- **Check the hover on staging, on real charts.** Open a staging chart that plots one region of each new set and hover its label: the label at the end of a line, or a facet title in a chart split by entity. The entity name under a chart's title and the entity selector have no hover, so a chart that shows the region only there tests nothing. Confirm the text, the link anchor, the highlighted region, the legend order and, where set, the map's zoom. Repeat after any change to the text or to the region names.

> **Shared-region caveat (multi-tier providers).** A region that exists in two tiers carries a *single* `defined_by`, so its hover only ever shows that one tier's map — the indicator-level back-fill (Step 3 / Step 6c) populates the *other* tier's map indicator but does **not** give the entity a second `defined_by` in `regions.data.ts`. Concrete consequence: in a chart built on the level-2 indicator, the shared region hovers to the level-1 map while its level-2 siblings hover to the level-2 map. It's not wrong (the level-1 map still highlights it), but the "belongs to a set of N regions" framing differs for that one entity. There's no way to make it show *both* — tagging it the other tier just flips which map it shows. (e.g. ILO's Arab States, tagged `ilo_1`, always hovers to the 5-region broad map.)

> **And it leaves a gray hole in the *other* tier's hover map — fix with a frontend back-fill.** Because the shared region is absent from the other tier's region set in `regions.data.ts` (`getAggregatesInRegionSet` filters by exact `definedBy`), its member countries are unmapped there and render gray (no-data) whenever you hover *another* region of that tier. Concretely: hovering any `ilo_2` subregion grays out the 12 Arab States countries, and the legend shows 10 regions instead of 11 — even though the ETL `ilo_2_region` *indicator* (and its published map) shows Arab States colored, because the ETL back-fill never reaches `regions.data.ts`. Mirror that back-fill **centrally**, in `getAggregatesInRegionSet` (`regionsUtils.ts`), via its data-driven map — `REGION_SET_BACKFILLS = { ilo_2: ["Arab States (ILO)"] }`, appended to the direct `definedBy` matches. Do it *there*, not in `getRegionsForKey` — `getAggregatesInRegionSet` feeds *every* consumer of the sub-tier (the hover **and** the admin entity presets, …), so a fix in `getRegionsForKey` alone leaves the presets still dropping the region. Add the shared region to `customRegionDisplayOrder[<tier>]` for a stable legend slot. Then that tier's hover is a complete partition matching the published map. (The shared region itself still hovers to its home tier — this only fills the hole the *other* regions' map would otherwise have.)

### Region colors — two dictionaries, two jobs

**Colors are not an ETL artifact.** Nothing you can write in `regions.meta.override.yml` sets a region's color. The ETL side sets exactly one thing — `baseColorScheme: OwidCategoricalMap` (Step 6b), which decides that colors are looked up *by region name*. The color values themselves are TypeScript in owid-grapher, so the whole color conversation happens in the Step 9 PR, on an owid-grapher branch:

| Where | What it can show | Good for |
|---|---|---|
| ETL staging (`staging-site-<etl-branch>`) | the region chart with **fallback** colors — muted map palette handed out in legend order, because the names aren't pinned yet | checking the *indicator*: membership, legend order, labels. **Not** the color proposal |
| owid-grapher staging (`staging-site-<grapher-branch>`) → `/admin/test-region-maps` | the real thing: your pinned map colors on a map, beside the chart colors on a line chart | **this is where you present the colors** |
| Production `/admin/test-region-maps` | every provider as currently deployed | picking which provider to mirror, before you write a line |

So the answer to *"where do I show the colors while I'm working in ETL?"* is: you don't — you open the grapher branch and show them from its staging server. You don't have to wait for the ETL PR to merge to do that; regenerate `regions.data.ts` from your ETL branch's staging catalog (see the `ETL_REGIONS_URL` note at the top of Step 9), push the grapher branch, and its test page renders the new provider with your proposed colors.

Both dictionaries live in `packages/@ourworldindata/grapher/src/color/CustomSchemes.ts`, and every provider needs an entry in **both**:

| Dictionary | For | Vocabulary | Backs |
|---|---|---|---|
| `ContinentColors` | **charts** (lines, bars, scatters, slope) — regions need strong colors to read as series | `OwidDistinctColors` | the `continents` scheme ("Continents" / "Continents (Lines)") and the **🌍 Regions** tab of the admin color picker |
| `MapContinentColors` | **maps** — muted colors, a deliberate design decision (maps look better light, charts need strong) | `OwidMapColors` | the `OwidCategoricalMap` scheme ("OWID Categorical Map") and the region hover tooltips |

Colors are looked up **by region name**, not by legend position (`ColorScale.ts` picks `colorScheme.colorMap[value]` before falling back to the positional palette), so the assignment is stable no matter how the `sort` order changes later. Precedence, highest first: a chart's/indicator's `customCategoryColors` → the scheme's `colorMap` → the positional palette. That's why Step 6b bans `customCategoryColors`: it silently defeats everything below it.

> **The two are not interchangeable, and neither one covers for the other.** `MapContinentColors` spreads `...ContinentColors`, so a region added to only `ContinentColors` still renders on maps — in the *strong chart color*, which is the thing the muted map vocabulary exists to avoid. And the admin color picker reads `Object.entries(ContinentColors)` directly, so a region added to only `MapContinentColors` never appears there. Always add both blocks, in the same region order, each headed `// <Provider> regions`.

**Pick the colors by analogy with what's already curated.** The hues below are the house convention, read off the providers already in the file — a region should get roughly the same color everywhere it appears:

| Region concept | Chart (`OwidDistinctColors`) | Map (`OwidMapColors`) |
|---|---|---|
| Americas / North(ern) America | `Peach` #e56e5a | `SoftOrange` #CC7641 |
| Latin America / South America / Caribbean | `Maroon` #883039 | `MutedCherry` #B04E74 |
| Europe (broad, incl. Northern Europe) | `Denim` #4c6a9c | `MutedDenim` #526F9B |
| Eastern Europe / CIS / Eurasia | `MidnightBlue` #00295b | `LightDenim` #92D3DE |
| Africa (whole) | `Mauve` #a2559c | `LightPurple` #A07AB8 |
| Sub-Saharan Africa | `DarkMauve` #8c4569 | `LightPurple` #A07AB8 |
| Northern Africa | `Purple` #6d3e91 | `SoftPurple` #77538F |
| Middle East / MENA / Arab States / Western Asia | `Camel` #bc8e5a | `Sand` #C3A27C |
| Asia (whole) / Asia-Pacific | `Teal` #00847e | `MutedTeal` #238A84 |
| East Asia | `TealishGreen` #00875e or `Lime` #3b8e1d | `LeafGreen` #6FA54F |
| South-East Asia / Asia Pacific (energy providers) | `Lime` #3b8e1d | `LeafGreen` #6FA54F |
| South Asia / Central and Southern Asia | `OliveGreen` #578145 | `Olive` #5B6D35 |
| Central Asia | `LightTeal` #58ac8c | `LightTeal` #4FB2AC |
| Oceania | `Turquoise` #38aaba | `SkyTurquoise` #5FB8C8 |
| Australia and New Zealand | `Teal` #00847e | `MutedTeal` #238A84 |

- **Mirror the nearest already-curated provider.** Before consulting the table, find the provider whose regions are closest in *composition and count* and copy its assignment wholesale, noting it in the comment — the file already does this (`// IEA regions (mirroring the Energy Institute regions)`, `// FAO SDG regions (mirroring the UN SDG regions)`). Two providers that carve the world the same way should look the same.
- **No two regions of one provider may share a color.** Where the table would collide, move to a neighboring hue or an extended map color, and prefer keeping the *broadest* region on the canonical hue. Precedents: UN M49 pushes `South-eastern Asia` to `DarkOrange`/`LightOrange` to clear `Eastern Asia`'s green; Maddison's `East Asia` is `Copper`/`LightCherry` because its greens are taken by `South and South East Asia`.
- **Multi-tier providers get pinned too.** Because colors are name-keyed, a region shared across tiers (e.g. `Arab States (ILO)`, tagged `ilo_1` but back-filled into the `ilo_2` map) carries *one* color that is correct in both tiers. Pin every region of every tier; check the tiers for collisions independently, since each tier is its own legend.
- Use the **named constants**, never raw hex — `"<Region> (<Provider>)": OwidDistinctColors.Peach` / `OwidMapColors.SoftOrange`. `OwidMapColors` is declared above both dictionaries, so it's available to each.
- **Keep the comments to labels.** These dictionaries are dense lists, and their section headings are one line naming the block — `// FAO subregions (level 2)`, `// UN M49 regions (level 3)` — phrased like the headings already around them, tier number included. Resist explaining the choices in the file: why this provider mirrors that one, which region is listed in a different block, how many hues a continent's split needed. That reasoning is real and worth writing, but it belongs in the PR description and the commit message, where it is read once by a reviewer, not in a file that is read whenever someone adds a region.
- **The one comment worth keeping is the one that stops a future edit going wrong** — e.g. that new colors are deliberately outside the `CategoricalMapPalette` sets. Even that is a clause, not a paragraph.
- **New palette colors go after the existing groups**, at the end of `OwidMapColors`, never inserted between the named ones. Slotting a color next to *Extended* or *Main* implies it belongs to the positional palette sets those groups feed, which is exactly what it must not do.

### Check the colors on the region-maps test page

The admin has a page that renders every provider's regions as a real map next to a fake line chart — i.e. `MapContinentColors` and `ContinentColors` side by side. Use it before showing the colors to anyone:

- **This branch:** `http://<container-name>/admin/test-region-maps` (owid-grapher staging, once the branch has built). Same naming rule as above — derive `<container-name>` from the *grapher* branch with `get_container_name()`, never by pasting the branch in raw.
- **Production:** <https://admin.owid.io/admin/test> → the **Region maps** bullet — direct link <https://admin.owid.io/admin/test-region-maps>

The page splits into *Providers with hard-coded region colors* and *Providers without*. **Your provider must land in the first section**; if it doesn't, a region is missing from one of the two dictionaries (the check requires the name in *both*). Then compare it against the provider you mirrored: same hues in the same places, no two regions of the tier reading as the same color, and the map muted where the line chart is strong.

### Verify & open the PR

```bash
yarn typecheck          # surfaces any missing label-record entries (the Record<…> types are exhaustive)
yarn fixLintChanged     # lint the changed files; yarn fixFormatChanged to format
```
Confirm the provider appears in `regionGroupLabels` and the relevant label record(s), and that typecheck is clean (a missing entry in a `Record<RegionSet, …>` / `Record<RegionGroupKey, …>` / `Record<TooltipKey, …>` registry is a compile error — that's your safety net). Open a PR in `owid-grapher` (title like `🔨 update regions file`), with the disclosure blockquote in the body.

**Show the hovers in the PR body**, in a table of snapshots under the links to the staging charts, so the reviewer sees the result before opening anything. Snapshot the hover box only, not the page: hover the label in Chrome, read the box's position from `.tippy-box` with JavaScript, and capture exactly that region with the `zoom` action. GitHub hosts images only through its own upload: attach the files through the file input of the PR's comment box, copy the `user-attachments` URLs it writes into the box, clear the box without posting, and put the URLs in the body with `gh pr edit`. Check on the PR page that every image loads.

### Get the colors signed off

Colors are a design call, and what the skill produces is a **first stab** — it always goes to a human. All of this happens on the **owid-grapher** PR, not the ETL one:

1. **Open the PR** (above) with the proposed colors in the body: a `region → chart color → map color` table (constant names *and* hex), the provider you mirrored, and the link to **this branch's** test page — `http://<container-name>/admin/test-region-maps`, with `<container-name>` derived as above. Wait for the staging server to build before sharing the link; open it yourself first.

   **Don't name or `@`-tag the designer anywhere in the PR** — not in the body, not in a comment, not as a reviewer. `owid-grapher` is public, and a handle in a public thread both pings someone who was never asked there and puts who-reviews-what on the open internet (`CLAUDE.md` → Team). Say that a design pass is pending and leave it unattributed; the request itself goes over Slack in the next step. The same goes for reporting back: describe what the design pass concluded, never who concluded it.
2. **Put the map on the Figma board and review it there** — see below. The board is where the design review happens, not the test page: it's the designer's own surface, it shows the new provider beside every provider already curated, and — the part that makes it work — a color changed there can be read straight back out of the file. Adding the row is therefore step *two*, not a formality after sign-off.
3. **Ask for the design pass over Slack**, pointing at the board row. Slack is the right surface for the request precisely because it isn't public. Don't request the code review yet.
4. **Pick up her changes from the board**, apply them in `CustomSchemes.ts`, push.
5. **Then request review from Sophia** — `gh pr edit <n> --add-reviewer sophiamersmann`.
6. Both the PR body and the Slack message carry the attribution blockquote (`CLAUDE.md` → Team).

> **You can start this before the ETL PR merges** — see the `ETL_REGIONS_URL` note at the top of Step 9.

### Review the palette on the Figma board

The design team keeps every provider's regions, rendered under the map palette, on **Frame 99** (node `1733:1130`) of the *"New Categorical Palette for Maps"* page in the [Color Explorations](https://www.figma.com/design/EpWbE8AkTYWxK8FECGhoHj/Color-Explorations?node-id=1733-1130) file. Put the new provider there **for the design review**, not after it — the board doubles as the review surface and the permanent record.

**Propose it; don't just write it.** This is a shared design file that other people are working in — show the user exactly what you intend to add (which rows, which maps) and get an explicit go-ahead before touching it. Reading it to check the conventions needs no permission.

> **What you need is all below — but the low-level Figma mechanics are shared with `/owid-staff:create-figma-chart`**, which drives the same tools for a much more involved job. Only the plumbing is common (`upload_assets` over `createNodeFromSvg`, `rescale()` over `resize()`, plugins and comments being out of reach); its templates, text styles and labeling rules have nothing to do with this task, so don't go reading that skill to do this one. The one thing to carry across: if you learn something new about driving Figma from here, add it to that skill's *Gotchas* too, so the plumbing stays documented in one place.

How the board is laid out — match it rather than inventing a spot:

- Frame 99 is **absolutely positioned** (`layoutMode: NONE`), one **row per provider tier**, so `fao_1` and `fao_2` are separate rows exactly as `ilo_1`/`ilo_2` already are.
- Each row is a **594×419 map export**: the **BEFORE** column at `x = 1751`, the **AFTER** column at `x = 2420`, with a text note in the right-hand column at `x ≈ 3043` listing the changes as `Region: OldColor → NewColor`.
- Rows run down the frame on a **481 px pitch**. Add yours below the last existing row.
- **A fresh provider fills the AFTER column only**, and needs no note: there is no "before" when the regions were never colored. The BEFORE column and the note column are for *recolors* of already-published regions (see *Renaming existing regions*), where the point is the change.
- Name the frame `<provider-full-name-slug>-regions-<defined_by>` — e.g. `food-and-agriculture-organization-regions-fao_2`, `united-nations-regions-un_m49_3`. (On the older paired rows a trailing ` 1`/` 2` distinguishes before/after; don't imitate it for a single new frame.)

The maps are grapher's own SVG export, which is why each one still carries its country vectors and a `categorical-color-legend` group. Pull the SVG from **your branch's** staging server so the colors are the agreed ones, naming the file exactly what the layer should be called — the upload uses the filename as the layer name, so this is also how you get the naming convention for free:

```bash
curl -s "http://<container-name>/grapher/<chart-slug>.svg?tab=map" \
  -o "<provider-full-name-slug>-regions-<defined_by>.svg"
```

**Get it into the file with `upload_assets`, not `createNodeFromSvg`.** The latter looks like the obvious tool and cannot work here: the plugin sandbox has no `fetch`, so the SVG would have to be inlined into `use_figma`'s `code`, which caps at **50,000 characters** — a grapher map SVG is ~165 KB and minifies to ~162 KB, since it is nearly all path data. `upload_assets` imports an `image/svg+xml` as an editable vector tree with no size problem (10 MB cap):

```bash
# count: 1 returns a single-use submitUrl, valid 10 minutes
curl -s -X POST "<submitUrl>" \
  -F "file=@<provider-full-name-slug>-regions-<defined_by>.svg;type=image/svg+xml"
# → {"success":true, ..., "placedOnNodeId":"<id>"}   ← keep this id
```

Then place it with `use_figma` (**load the `figma-use` skill first** — hard prerequisite for that tool). Three things bite, in this order:

- **It lands on whatever page is open in the desktop app**, not the page you last set with `setCurrentPageAsync` — in practice the file's cover page. Never search for it by page; take `placedOnNodeId` from the POST response and reparent explicitly.
- **It imports at the SVG's natural size** (850×600 for a grapher map), not the board's row size. Use `node.rescale(594 / node.width)` — **never `resize()`**, which does not scale children at all: it stretches them through their constraints, so a grapher export comes out with its country paths distorted and every text box rewrapped (grapher sizes labels to their glyphs with no slack, so even a small change makes "Brazil" wrap to "Bra zil"). If you ever do scale a node carrying grapher text, sweep it afterwards setting each `TEXT` to `textAutoResize = "WIDTH_AND_HEIGHT"` and restoring its alignment anchor.
- **The upload wraps the SVG in a FRAME with a white fill.** Harmless on the board, where each row sits on white anyway — but if the frame ends up larger than its content it will paint over whatever it overlaps. Clear `node.fills = []` if you see a neighboring row disappear.
- **Grow Frame 99's height before positioning the row.** A row placed past the old height is clipped and looks like the import silently failed.

```js
const page = figma.root.children.find((p) => p.id === "1627:409")
await figma.setCurrentPageAsync(page)
const node = await figma.getNodeByIdAsync("<placedOnNodeId>")
const frame99 = await figma.getNodeByIdAsync("1733:1130")

const lastRow = frame99.children
    .filter((c) => c.type === "FRAME" && c.width > 500)
    .reduce((a, b) => (b.y > a.y ? b : a))
const newY = Math.round(lastRow.y + 481)          // row pitch

node.rescale(594 / node.width)                    // 850x600 -> 594x419
frame99.resize(frame99.width, Math.max(frame99.height, newY + node.height + 60))
frame99.appendChild(node)                         // x/y are parent-relative AFTER this
node.x = 2420                                     // AFTER column
node.y = newY
return { mutatedNodeIds: [node.id, frame99.id], placedAt: { x: node.x, y: node.y } }
```

Finish by screenshotting the row (`get_screenshot` on the node, or `await node.screenshot()`) and showing it to the user. Do this even when the numbers came back right: a wrong scale or a row sitting on top of its neighbor is obvious in a picture and invisible in a node list. The screenshot doubles as the first honest look at the palette on a real map — legend labels included, so it also catches a missing `customCategoryLabels` entry leaving one region with its `(Provider)` suffix.

If the provider has no published region chart to export, there is nothing to upload — build the chart first (Step 7) or skip the board and say so, rather than hand-drawing an approximation of a map.

> **Trial runs are cheap; leaving debris is not.** If you test the flow by inserting a row and removing it again, restore what you touched in the same breath — `node.remove()` **and** `frame99.resize(frame99.width, <original height>)`, since growing the board is a mutation the row's deletion doesn't undo. Record the original height before you change it.

#### Reading the designer's changes back out

The row is reviewable *and* machine-readable: the imported legend is a group of one vector per region, each **named after the region** and carrying a solid fill. So when the designer recolors a swatch on the board, you read the new hex straight out of the file instead of transcribing it from a message.

```js
const row = await figma.getNodeByIdAsync("<row node id>")
const hex = (c) => "#" + [c.r, c.g, c.b].map((v) => Math.round(v * 255).toString(16).padStart(2, "0")).join("").toUpperCase()
return row.query("[name=swatches] VECTOR").map((s) => ({
    region: s.name,                                   // "South-eastern-Asia" — spaces are hyphens
    fill: s.fills[0]?.type === "SOLID" ? hex(s.fills[0].color) : null,
}))
```

Region names come back hyphenated and **without** the `(Provider)` suffix, exactly as the legend renders them, so map them back with `name.replaceAll("-", " ") + " (<Provider>)"` before diffing against your proposal. Diff, don't assume: report only the regions whose fill actually moved. The country shapes under `[name=countries-with-data]` are named and readable the same way, so a recolored *country* is legible too.

Turning a returned hex into code is its own small step, and it is where a change quietly goes wrong:

- **If the hex matches an existing `OwidMapColors` constant, use that constant.** Never write the raw hex into the dictionary — the whole file is constants, and a literal hides that two regions now share a color.
- **If it matches nothing, it's a new palette color** and needs a name in `OwidMapColors` alongside the existing ones (see the note on where new colors go, above). Say so explicitly when reporting back; adding to the shared vocabulary is a bigger deal than reassigning within it.
- **Re-run the per-tier collision check afterwards.** A designer changing one region to a color another region already has is easy to do and invisible until the map renders.

**What you cannot read: Figma comment threads.** None of the Figma tools available here expose comments, so a note typed into a comment bubble is invisible to you — you will not know it exists. Ask for feedback *as a recolor on the board*, and for anything that can't be expressed that way (a hue that needs inventing, a "these two are too close" judgement) ask for it in Slack. Never report a review as clean on the strength of unchanged fills alone: unchanged fills mean nothing was recolored, which is not the same as nothing being said.

### Renaming existing regions (not a fresh add)

Occasionally you're not adding a provider but **renaming** its already-published regions (e.g. WID's `MENA (WID)` → `Middle East and North Africa (WID)`, or `&` → `and`). The Step 9 flow is the same, with two wrinkles:

- **Finish with `runRegionsUpdater` from prod — never merge on a hand-edit.** Renaming a region's `name` shifts the derived `SuffixedRegionName` union type, so it's tempting to hand-edit the `name`s directly in `regions.data.ts` to keep `yarn typecheck` green before the prod catalog has rebuilt. That stopgap is **always incomplete**: the updater also regenerates each region's `shortName` and `slug` *from* the name, which a hand-edit silently misses (it keeps the stale slug and can drop the `shortName`). Once the rename is live on prod, run `runRegionsUpdater` and let it overwrite the file — the diff exposes any derived field the stopgap got wrong. Treat the regenerated file as the source of truth, not the hand-edit.
- **Ignore the "set up redirects" message for provider regions.** The updater unconditionally prints *"Be sure to set up redirects for any slugs that have changed"* on **any** change to `regions.data.ts`. But a `slug` only drives a URL for a **country** profile page (`/country/<slug>`, baked only for `regionType: "country"` — see `countries` in `regionsUtils.ts`). Provider regions are `regionType: "aggregate"` and have no country page, so their slug changes need **no** redirect. Only act on that warning if a real *country's* slug changed.

---

## Step 10 — Add the provider to the world-region-map-definitions article

The [world-region-map-definitions](https://ourworldindata.org/world-region-map-definitions) article is the public, human-readable home for every provider's regions — and the target of the hover `descriptions` links (Step 9) and indicator text. Add a section for the new provider there.

- It's an OWID **gdoc** (find its Google Doc ID in `posts_gdocs` by slug), not in this repo. **Propose the sections as suggestions** in the Google Doc, through the Google Docs connector in suggestion mode (load the `google-workspace` skill first), so the article's owner accepts or rejects them. Never edit the published text directly.
- **Copy the structure of the sections already there.** Each is an ArchieML `{.sticky-right}` block: `[.+left]` with a level-1 heading, a sentence or two on what the grouping is, a line on how the regions are named in our charts, and `Source\: <linked site>`; then `[.+right]` with a `{.chart}` whose `url:` is the map chart's production URL. Add the new sections after the last one, and a line on the change to the change log in the `:skip` block at the top.
- **Match the page's text format, not the markup's.** Text inserted through the API takes the style of the text at the insertion point, and the ArchieML lines there are green Courier New, so a new section comes out all green and monospaced. The page's prose (headings, descriptions, the `Source` line) is in its normal style (Arial), and only the markup lines are Courier New, each kind in its own color. In the same batch, after the insert, clear the font and color over every prose paragraph you added (`updateTextStyle` with an empty `textStyle` and `fields: "weightedFontFamily,foregroundColor"`), and leave the markup lines as they came. Check the result with `read_doc`: the new prose runs should carry no `weightedFontFamily` or `foregroundColor`, like the existing ones.
- **One section per map.** Head it `<Provider full name> (<PROVIDER>)` — e.g. *"Maddison Project Database (Maddison)"*. A provider with several maps that don't share a level (a donor map and a recipient map, say) gets one section each, headed in the article's `<Provider> (<ACR>), <what>` form (as *"World Bank (WB), income groups"*), so each hover can link to its own map.
- **The section anchor must match the link** used in `descriptions` (and any indicator text). The anchor is the heading slugged (`slugify`): lowercase, spaces → hyphens, every other punctuation mark dropped:
  - `Maddison Project Database (Maddison)` → `#maddison-project-database-maddison`
  - `World Inequality Database (WID)` → `#world-inequality-database-wid`
  - `World Bank (WB), continents` → `#world-bank-wb-continents`
- For a multi-tier provider whose tiers share one map section, both tiers' hovers can point at the **same** section (e.g. `ilo_1` and `ilo_2` both → `#international-labour-organization-ilo`).
- **Accept the suggestions only once the maps are on production** (after the ETL merge, which carries the new charts there), and before the owid-grapher PR merges, so the hover links land on real sections. Then open each link to confirm the anchor resolves.
- **Check the Details on Demand (DoD) that the new text links to** — in the hover, the indicator metadata and the article. A DoD that defines the same group can carry an older member list or count. Fix one in the admin's DoD editor on the ETL branch's staging server, as `.claude/rules/producer-documentation.md` says.

---

## Step 11 — Announce it in #tech-updates

Once the owid-grapher PR is deployed, tell the team in **#tech-updates** (`C014SGT6W9X`), the channel for new features and tweaks that get deployed. Not #data-updates-comms: that channel is for dataset updates and their announcement form, and new regions are a site feature, not a data update.

1. **Check the result on production first**: hover a region of each new set on a live chart, and open the article sections.
2. **Draft a short message**, a few lines in the user's voice, with **no attribution line**: the user reviews and sends it, so the words are theirs, as with `/draft-data-update-slack-post`. It covers:
   - what's new: which regions or groups now have a hover and a map, in one sentence;
   - two to four links to live charts where the hover shows, each with the regions selected (`?country=…&tab=line`), so a reader can hover straight away;
   - the link to the new section of the world-region-map-definitions article;
   - optionally, one line on what it took or what to reuse, such as `/add-provider-regions`.
3. **Pictures:** one to four snapshots of the hovers, taken on production as in Step 9 (*Show the hovers in the PR body*), named after the region set.
4. **Show the draft and the pictures to the user**, and post only once they approve it. Save it as a draft in the channel with `slack_send_message_draft`: the Slack connector can't attach files, and Slack can't add images to a message once it's sent, so the user opens the draft, drags in the snapshots (give their absolute paths) and sends it. If the call fails with `attached_draft_exists`, the user already has a draft there: ask them to send or clear it, and never write over it.

---

## Gotchas

- **`.venv/bin/`** for every `python` / `etl` / `etlr` call.
- **No `--force`** — `etlr` rebuilds on edited YAML/code automatically; `--force --only` only when nothing in the repo changed.
- **Grapher DB `%`-LIKE** needs `params={...}` (pymysql treats bare `%` as a format spec). Prefer `OWID_ENV.read_sql(...)` in Python over `make query` for `%`/quoted SQL.
- **`chart_configs.slug`**, not `charts.slug`.
- **Provider aggregates never go in `regions.codes.csv`.**
- If you write any helper that touches Tables, preserve metadata/origins: use `pr.*` (no `pd.concat`/`np.where`), and verify member lists with set-equality rather than eyeballing.
- **owid-grapher is a separate repo and a separate PR**, previewed from the ETL staging catalog and merged *after* the ETL regions are merged & on the prod catalog. `regions.data.ts` is auto-generated (`yarn runRegionsUpdater`) — never hand-edit it; the hand-maintained parts are the label/description registries and the two color dictionaries.
- **Region colors are keyed by name, not by legend position.** A map without `baseColorScheme: OwidCategoricalMap` falls back to `BuGn`, and any `customCategoryColors` block overrides the name lookup entirely — both silently, with a chart that still renders.
- **`MapContinentColors` spreads `ContinentColors`**, so a region added to only one dictionary looks right on the test page's line chart and wrong on its map (strong chart color where a muted one belongs). Add both.
- **Colors always go to a human** (`@mrwbkrm` for the design call, `@sophiamersmann` for the code review) — the skill's proposal is a first stab, never the final word. The agreed result then goes on **Frame 99** of the Color Explorations Figma file, one row per tier — and that write to a shared design file needs the user's explicit go-ahead.
- The grapher `RegionSet` / `RegionGroupKey` / `TooltipKey` types are exhaustive `Record<…>` unions, so a forgotten label is a **typecheck error**, not a silent gap — run `yarn typecheck` to find them.
