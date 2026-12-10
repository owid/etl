# Membership groups

A membership group is a set of countries defined by belonging to something: OECD members, EU members, the donors that report their aid to the OECD, the countries eligible for official development assistance (ODA). It follows the main steps of `SKILL.md`, with the differences below.

## Structure (Steps 3–4)

- **Each set is the group plus the countries outside it**, so its map covers every country. Compute the outside group as the universe minus the members, with a script; never list it by hand. The universe is every non-historical `region_type: country` entry in `regions.yml`, so that all sets partition the same countries.
- **Groups that overlap go in separate sets.** Donors and aid recipients share countries, so they are two `defined_by` values (two maps), not one. A set may still hold more than two groups when they are disjoint: DAC countries, non-DAC countries and the countries that report no aid.
- **Name each `defined_by` `<publisher>_<what>`** (`oecd_members`, `oecd_dac`, `eu_members`), never the bare publisher slug: owid-grapher keys sets and publishers in neighboring registries, and a set named `oecd` would read as the `(OECD)` publisher.
- **Keep the names the data already uses, without a suffix** ("OECD countries", "DAC countries", "European Union (27)"), so the charts that show them get the hover. Name the outside group short, so the legend fits: "Not in the OECD", "Not eligible for ODA".
- **An existing aggregate can join a set** (the EU's `OWID_EU27`): change only its `defined_by`. Then search the code for anything that selects aggregates by `defined_by == "owid"` (`etl/harmonize.py`, the garden and grapher regions steps, the owid-grapher export) and keep the aggregate working there.
- **Add a `# NOTE:` above each set** naming its source version and when to re-check it: a list's next scheduled review, an announced accession or graduation.

## Verification (Step 5)

- Check set-equality against the source list, as for regions.
- **Where the producer's data has a total for the group, sum the members and compare**, every year, to a relative tolerance of about 1e-6. A match shows the producer applies today's membership to past years, and a member you're missing (or one too many) shows up as a gap. A gap in some years only can mean the producer adds countries it doesn't name: report it, don't adjust the set.
- Membership changes over time, but the map shows today's members. Say so in the indicator's `description_key`, naming recent changes (a country that joined or left).

## Metadata (Step 6)

- Title the indicator for the group ("Members of the OECD", "Countries eligible to receive official development assistance (ODA)"), not "World regions according to …".
- `sort` puts the group first and the outside group last.
- **No `customCategoryLabels` and no `tooltipUseCustomLabels`**: the names have no suffix to strip. Keep `baseColorScheme: OwidCategoricalMap`.
- The origin points to the producer's membership page or list; `url_download` to the list's file when there is one.

## Aggregates already in our data

- **Rename the producer's aggregates that are the same group** to the set's name in the datasets that carry them (`.countries.json`, or the constant in the step), so charts use one name everywhere. Ask the user which ones are the same concept: an average or total across the members is; a subset ("EU countries in the OECD") gets its own clear name instead.
- **Fix every surface that names an old entity**, on the ETL branch's staging server, in the same PR: charts (selected entities, also in map and facet settings), MDim views, explorers and narrative charts. Find them in production through the internal Datasette (`query-grapher-db` skill), searching configs for the old name.
- **Entities that relate to a group but aren't one** (a group plus institutions, a total that also counts organizations) stay as they are, renamed only if the name misleads; give them an entity annotation that says what they include. They can still get the group's hover through an alias (below).

## Map charts (Step 7)

- Create one map chart per set on the ETL branch's staging server, with the indicator on the map tab. For a set inside one continent, set the map's region to it (the EU's map shows Europe).
- They reach production through chart-diff when the ETL PR merges. The article and the Figma board use them.

## owid-grapher (Step 9)

- **Register the publisher of each set** in `MEMBERSHIP_REGION_SET_PUBLISHERS` (`regionsUtils.ts`). The regions updater reads it before falling back to the name suffix; without it the set is dropped with a warning, and a name like "European Union (27)" parses as the publisher `27`.
- **The hover attaches to the name itself**: `SeriesLabelState.regionTooltipTarget` accepts a region whose set is a membership set (`checkIsMembershipRegionSet`) even though its name has no suffix.
- **Aliases** in `RegionTooltipData.ts` give the hover to entities that aren't regions: `tooltipRegionAliases` maps an entity to a region whose hover it shows, with that region highlighted; `tooltipSetAliases` maps an entity to a set whose hover it shows with nothing highlighted (an entity that stands for the whole set).
- **Zoom the mini map** for a set inside one continent with `mapRegions` (`getMapRegionForKey`), which takes the viewport from `MAP_VIEWPORTS`.
- **Entity presets**: a two-group set never reaches the preset minimum of three entities, so it is offered in the admin only when all its groups are available (`isCompleteSmallPreset`) and never auto-selected.
- **Colors**: the group gets a strong curated hue, as a region would. Every outside group ("Not in …") shares one light neutral, the same in every set, so the map reads as the group against the rest.
- **Descriptions** link each set to its own article section, and say in one clause what the map can't show: that a total also includes institutions, or aid not assigned to a single country.
