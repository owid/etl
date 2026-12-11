"""Load a meadow dataset and create a garden dataset."""

import owid.catalog.processing as pr
from owid.catalog import Table
from owid.catalog.core.meta import Annotation

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Comtrade reports Taiwan's trade as "Other Asia, not elsewhere specified". We keep the source's name, but count it in
# the totals for Asia and the World.
OTHER_ASIA = "Other Asia (not elsewhere specified)"
REGIONS = {
    "Africa": {},
    "Asia": {"additional_members": [OTHER_ASIA]},
    "Europe": {},
    "European Union (27)": {},
    "North America": {},
    "Oceania": {},
    "South America": {},
    "High-income countries": {},
    "Upper-middle-income countries": {},
    "Lower-middle-income countries": {},
    "Low-income countries": {},
    "World": {"additional_members": [OTHER_ASIA]},
}

# Flows, as named in the source, and the prefix of the indicators built from each.
FLOWS = {"Export": "exports", "Import": "imports"}

# Some countries report the weight of only part of their trade. We show a country's figure when it reported the weight
# of at least this share of its trade (by value)...
MIN_SHARE_WITH_WEIGHT_SHOWN = 0.5
# ... and add a note on the chart when the share is below this.
MIN_SHARE_WITH_WEIGHT_COMPLETE = 0.9

# Regional and global totals add up every weight that countries report. We keep a total only when the countries that
# have reported that year made up at least this share of the region's trade value in the previous year. This leaves out
# totals for recent years that many countries haven't reported yet.
MIN_AGGREGATE_COVERAGE = 0.9
# ... where "last year" is the last year a country reported, looking back up to this many years. A country that
# hasn't reported for two years in a row (like Vietnam for 2024 and 2025) still counts as missing.
LOOKBACK_YEARS = 3

# Indicators that get a note when a country's figure for a flow is incomplete.
INDICATORS_BY_FLOW = {
    flow: [flow, f"{flow}_per_capita", f"share_of_global_{flow}", "net_exports", "net_exports_per_capita"]
    for flow in FLOWS.values()
}


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset and read its tables.
    ds_meadow = paths.load_dataset("plastic_waste_trade")
    tb_world = ds_meadow.read("plastic_waste_trade")
    tb_by_partner = ds_meadow.read("plastic_waste_trade_by_partner")

    #
    # Process data.
    #
    sanity_check_inputs(tb_world=tb_world, tb_by_partner=tb_by_partner)

    # Get the weight of each flow, in kilograms, treating a missing or zero weight on a traded value as unknown.
    tb_world = add_weight(tb_world)
    tb_by_partner = add_weight(tb_by_partner)

    # Reshape to one row per country and year: trade by air and the total trade value.
    tb = reshape_by_flow(tb_world)

    # Add up each country's own partner rows to get its total weight, and the share of its trade that has a weight.
    tb = add_totals_from_partner_rows(tb=tb, tb_by_partner=tb_by_partner)

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb, country_col="country", countries_file=paths.country_mapping_path)

    # Remove known errors in the source data, before they reach regional and global totals.
    # NOTE: At each update, re-check every entry in plastic_waste_trade.corrections.yml against the new data, and drop
    # the ones UN Comtrade has fixed. Each entry's `expect` guard fails the step when the value is no longer anomalous.
    tb = paths.apply_corrections(tb)

    # Add regional and global totals, keeping them only for years with enough countries reporting.
    tb = add_regional_totals(tb)

    # Keep country figures only when most of their trade has a weight, and list the incomplete ones.
    tb, incomplete = hide_incomplete_country_figures(tb)

    # Add net exports, per capita figures, and shares.
    tb = add_derived_indicators(tb)

    # Add a note on charts for each country figure that is shown but incomplete.
    tb = add_annotations_for_incomplete_figures(tb, incomplete=incomplete)

    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "year"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save garden dataset.
    ds_garden.save()


def add_weight(tb: Table) -> Table:
    """Add a `weight` column (kg): net weight, or quantity when it's in kg, and unknown when neither is positive.

    Comtrade leaves net weight empty or at zero when a country reports only the value of a flow, so a zero weight on a
    positive value means "unknown", not "nothing traded".
    """
    tb = tb.copy()
    tb["weight"] = tb["net_weight"].where(tb["net_weight"] > 0)
    quantity_in_kg = tb["quantity"].where((tb["quantity_unit"] == "kg") & (tb["quantity"] > 0))
    tb["weight"] = tb["weight"].fillna(quantity_in_kg)
    # A flow with no value and no weight is a reported zero.
    tb.loc[(tb["value"] == 0) & tb["weight"].isna(), "weight"] = 0

    return tb


def reshape_by_flow(tb_world: Table) -> Table:
    """Pivot to one row per country and year, with trade by air (by weight) and the total trade value.

    Only some countries break their trade down by mode of transport. A country that does, but has no row for air,
    shipped nothing by air, so its trade by air is zero rather than unknown.
    """
    # Country-flow-years with a breakdown by mode of transport.
    has_breakdown = tb_world[tb_world["mode_of_transport"] != "TOTAL MOT"][
        ["country", "year", "flow"]
    ].drop_duplicates()
    has_breakdown["flow"] = has_breakdown["flow"].map(FLOWS)
    # Country-flow-years with a row for air (whose weight may still be unknown, and must then stay unknown).
    has_air_row = tb_world[tb_world["mode_of_transport"] == "Air"][["country", "year", "flow"]].drop_duplicates()
    has_air_row["flow"] = has_air_row["flow"].map(FLOWS)
    tb_world = tb_world[tb_world["mode_of_transport"].isin(["TOTAL MOT", "Air"])].copy()
    tb_world["mode_of_transport"] = tb_world["mode_of_transport"].map({"TOTAL MOT": "total", "Air": "air"})
    tb_world["flow"] = tb_world["flow"].map(FLOWS)

    tb = tb_world.pivot(
        index=["country", "country_code", "year"],
        columns=["flow", "mode_of_transport"],
        values=["weight", "value"],
        join_column_levels_with="_",
    )
    tb = tb.rename(
        columns={
            "weight_exports_air": "exports_by_air",
            "weight_imports_air": "imports_by_air",
            "value_exports_total": "exports_value",
            "value_imports_total": "imports_value",
        },
        errors="raise",
    )
    # The total weight comes from the partner rows instead (see add_totals_from_partner_rows), and value by air is not
    # needed.
    tb = tb.drop(columns=["weight_exports_total", "weight_imports_total", "value_exports_air", "value_imports_air"])
    # Pivoting stores the source's dimensions in each column's metadata, which doesn't apply to the new columns.
    for col in tb.columns:
        tb[col].metadata.dimensions = None

    # Set trade by air to zero for countries with a breakdown by mode of transport but no row for air.
    index = tb.set_index(["country", "year"]).index
    for flow in FLOWS.values():
        breakdown = has_breakdown.loc[has_breakdown["flow"] == flow].set_index(["country", "year"]).index
        air_row = has_air_row.loc[has_air_row["flow"] == flow].set_index(["country", "year"]).index
        no_air_row = index.isin(breakdown) & ~index.isin(air_row)
        tb.loc[no_air_row, f"{flow}_by_air"] = 0

    return tb


def add_totals_from_partner_rows(tb: Table, tb_by_partner: Table) -> Table:
    """Add each country's total weight, as the sum of the weights it reports for each trading partner.

    Comtrade's total row (partner "World") has no weight whenever any partner row has no weight. For example, the US
    reported the weight of its 2019 exports to 95 partners, but not of a $2,700 shipment to Hungary, so its total has no
    weight. Adding up the partner rows recovers the country's own figure.

    This adds, for each flow, the sum of the weights (`exports`, `imports`) and the share of the flow's value that comes
    with a weight (`exports_share_with_weight`, `imports_share_with_weight`).
    """
    tb_partners = tb_by_partner[tb_by_partner["partner_code"] != 0].copy()
    tb_partners["value_with_weight"] = tb_partners["value"].where(tb_partners["weight"].notna(), 0)
    tb_partners["flow"] = tb_partners["flow"].map(FLOWS)
    tb_partners = tb_partners.groupby(["country_code", "year", "flow"], observed=True, as_index=False).agg(
        {"weight": "sum", "value": "sum", "value_with_weight": "sum"}
    )
    tb_partners["share_with_weight"] = tb_partners["value_with_weight"] / tb_partners["value"]
    tb_partners = tb_partners.pivot(
        index=["country_code", "year"],
        columns="flow",
        values=["weight", "value", "share_with_weight"],
        join_column_levels_with="_",
    )

    tb = pr.merge(tb, tb_partners, on=["country_code", "year"], how="left")
    for flow in FLOWS.values():
        # The partner rows add up to the value in the total row.
        both = tb[f"{flow}_value"].notna() & tb[f"value_{flow}"].notna()
        ratio = tb.loc[both, f"value_{flow}"] / tb.loc[both, f"{flow}_value"]
        assert ratio.between(0.99, 1.01).mean() > 0.99, f"Partner rows don't add up to the total value of {flow}."

        tb[flow] = tb[f"weight_{flow}"]
        tb[f"{flow}_share_with_weight"] = tb[f"share_with_weight_{flow}"]
        # A flow reported with no value at all is zero, and complete.
        zero = tb[f"{flow}_value"] == 0
        tb.loc[zero, flow] = 0
        tb.loc[zero, f"{flow}_share_with_weight"] = 1

    tb = tb.drop(
        columns=[f"{prefix}_{flow}" for prefix in ["weight", "value", "share_with_weight"] for flow in FLOWS.values()]
    )

    return tb


def add_regional_totals(tb: Table) -> Table:
    """Add regional and global totals of every reported weight, keeping them only for years with enough reporters.

    Totals include the weights of countries whose own figure we don't show because it's incomplete: those weights are
    real trade, and leaving them out would make the totals less accurate.

    A region's coverage in a year compares the countries that have reported this year with those that reported in
    recent years. Each country is weighted by its trade value in the last year it reported, within the previous
    LOOKBACK_YEARS. If big traders haven't reported yet, coverage falls and we drop that year's total.
    """
    tb = tb.drop(columns=["country_code"])

    # Build helper columns: each country's trade value in the last year it reported (within LOOKBACK_YEARS), and the
    # part of it from countries that have reported this year. Countries that haven't reported this year need a row this
    # year, so that they count as missing.
    tb_lags = []
    for lag in range(1, LOOKBACK_YEARS + 1):
        tb_shifted = tb[["country", "year", "exports_value", "imports_value"]].copy()
        tb_shifted["year"] += lag
        tb_shifted["lag"] = lag
        tb_lags.append(tb_shifted)
    tb_lag = pr.concat(tb_lags, ignore_index=True)
    tb_lag = tb_lag[tb_lag["year"] <= tb["year"].max()].sort_values(["country", "year", "lag"])
    # For each flow, keep the most recent value (groupby's first() skips missing values).
    tb_lag = tb_lag.groupby(["country", "year"], as_index=False)[["exports_value", "imports_value"]].first()
    tb_lag = tb_lag.rename(
        columns={"exports_value": "exports_value_last_year", "imports_value": "imports_value_last_year"}
    )
    # Countries that no longer exist (like West Germany) are replaced by their successors, so they don't count as missing.
    historical = set(paths.regions.tb_regions.loc[paths.regions.tb_regions["is_historical"], "name"])
    tb_lag = tb_lag[~tb_lag["country"].isin(historical)]
    tb = pr.merge(tb, tb_lag, on=["country", "year"], how="outer")
    for flow in FLOWS.values():
        tb[f"{flow}_value_last_year_covered"] = tb[f"{flow}_value_last_year"].where(tb[f"{flow}_value"].notna(), 0)

    # Sum countries into regions.
    columns_to_sum = [
        "exports",
        "imports",
        "exports_by_air",
        "imports_by_air",
        "exports_value_last_year",
        "imports_value_last_year",
        "exports_value_last_year_covered",
        "imports_value_last_year_covered",
    ]
    # Shares of trade with a weight are only for countries, so they're set aside and added back after aggregating.
    columns_shares = ["exports_share_with_weight", "imports_share_with_weight"]
    tb_shares = tb[["country", "year"] + columns_shares].dropna(subset=columns_shares, how="all")
    tb = paths.regions.add_aggregates(
        tb[["country", "year"] + columns_to_sum],
        regions=REGIONS,
        aggregations={col: "sum" for col in columns_to_sum},
        min_num_values_per_year=1,
    )
    tb = pr.merge(tb, tb_shares, on=["country", "year"], how="left")

    # Drop regional totals for years with too little coverage.
    is_region = tb["country"].isin(REGIONS)
    for flow in FLOWS.values():
        coverage = tb[f"{flow}_value_last_year_covered"] / tb[f"{flow}_value_last_year"]
        drop = is_region & (coverage < MIN_AGGREGATE_COVERAGE)
        tb.loc[drop, [flow, f"{flow}_by_air"]] = None
        dropped = tb.loc[drop & (tb["country"] == "World"), "year"].tolist()
        paths.log.info(f"{flow}: dropped World totals for years with too few reporters: {dropped}")

    # Remove helper columns, and rows that only existed to count missing countries.
    tb = tb.drop(columns=[col for col in columns_to_sum if "value" in col])
    tb = tb.dropna(subset=["exports", "imports", "exports_by_air", "imports_by_air"], how="all").reset_index(drop=True)

    return tb


def hide_incomplete_country_figures(tb: Table) -> tuple[Table, list[dict]]:
    """Blank country figures whose trade mostly has no weight, and list the shown figures that are incomplete.

    Returns the table and a list of incomplete figures, each a dict with the country, year, flow and the share of the
    flow's value that has a weight.
    """
    tb = tb.copy()
    incomplete = []
    for flow in FLOWS.values():
        share = tb[f"{flow}_share_with_weight"]
        hidden = share < MIN_SHARE_WITH_WEIGHT_SHOWN
        tb.loc[hidden, flow] = None
        # Trade by air means little without the total, e.g. when the total was removed as a known source error.
        tb.loc[tb[flow].isna() & ~tb["country"].isin(REGIONS), f"{flow}_by_air"] = None
        # Trade by air can't be put in context without the total either.
        tb.loc[share < MIN_SHARE_WITH_WEIGHT_COMPLETE, f"{flow}_by_air"] = None
        shown_incomplete = (share >= MIN_SHARE_WITH_WEIGHT_SHOWN) & (share < MIN_SHARE_WITH_WEIGHT_COMPLETE)
        for _, row in tb[shown_incomplete].iterrows():
            incomplete.append(
                {
                    "country": row["country"],
                    "year": int(row["year"]),
                    "flow": flow,
                    "share": row[f"{flow}_share_with_weight"],
                }
            )
        paths.log.info(f"{flow}: hid {hidden.sum()} country figures; {shown_incomplete.sum()} are shown with a note.")
    tb = tb.drop(columns=[f"{flow}_share_with_weight" for flow in FLOWS.values()])

    return tb, incomplete


def add_derived_indicators(tb: Table) -> Table:
    """Add net exports, per capita figures, shares of global trade, and shares transported by air."""
    tb = tb.copy()

    # Net exports.
    tb["net_exports"] = tb["exports"] - tb["imports"]

    # Per capita figures (kg per person, as the weights are still in kg).
    tb = paths.regions.add_population(tb, warn_on_missing_countries=False)
    for col in ["exports", "imports", "net_exports"]:
        tb[f"{col}_per_capita"] = tb[col] / tb["population"]
    tb = tb.drop(columns=["population"])

    # Shares of global trade.
    tb_world = tb.loc[tb["country"] == "World", ["year", "exports", "imports"]].rename(
        columns={"exports": "world_exports", "imports": "world_imports"}
    )
    tb = pr.merge(tb, tb_world, on="year", how="left")
    for flow in FLOWS.values():
        tb[f"share_of_global_{flow}"] = 100 * tb[flow] / tb[f"world_{flow}"]
    tb.loc[tb["country"] == "World", ["share_of_global_exports", "share_of_global_imports"]] = None
    tb = tb.drop(columns=["world_exports", "world_imports"])

    # Shares transported by air.
    for flow in FLOWS.values():
        tb[f"share_of_{flow}_by_air"] = 100 * tb[f"{flow}_by_air"] / tb[flow]

    # Only about half of trade (by value) comes with a breakdown by mode of transport, so regional totals of trade by
    # air would mostly reflect which countries report one. Show trade by air for countries only.
    is_region = tb["country"].isin(REGIONS)
    air_columns = ["exports_by_air", "imports_by_air", "share_of_exports_by_air", "share_of_imports_by_air"]
    tb.loc[is_region, air_columns] = None
    # In reality, world exports equal world imports, so World net exports only measure disagreements between reports.
    tb.loc[tb["country"] == "World", ["net_exports", "net_exports_per_capita"]] = None

    # Convert weights from kilograms to tonnes.
    for col in ["exports", "imports", "exports_by_air", "imports_by_air", "net_exports"]:
        tb[col] = tb[col] / 1000

    return tb


def add_annotations_for_incomplete_figures(tb: Table, incomplete: list[dict]) -> Table:
    """Add a note on charts for each country figure that only covers part of the country's trade."""
    for col in set(sum(INDICATORS_BY_FLOW.values(), [])):
        tb[col].metadata.annotations = []
    for item in sorted(incomplete, key=lambda x: (x["country"], x["year"], x["flow"])):
        share = int(100 * item["share"])
        text = f"Incomplete: covers only {share}% of {item['flow']} by value."
        for col in INDICATORS_BY_FLOW[item["flow"]]:
            # Skip figures that ended up blank (e.g. net exports when the other flow is missing).
            has_data = tb.loc[(tb["country"] == item["country"]) & (tb["year"] == item["year"]), col].notna().any()
            if has_data:
                tb[col].metadata.annotations.append(
                    Annotation(entities=[item["country"]], time=item["year"], text=text)
                )

    return tb


def sanity_check_inputs(tb_world: Table, tb_by_partner: Table) -> None:
    """Check assumptions about the meadow tables."""
    assert set(tb_world["flow"]) == set(FLOWS), f"Unexpected flows: {set(tb_world['flow'])}"
    assert "TOTAL MOT" in set(tb_world["mode_of_transport"]) and "Air" in set(tb_world["mode_of_transport"])
    for tb in [tb_world, tb_by_partner]:
        assert (tb["value"].dropna() >= 0).all(), "Negative trade values."
        assert (tb["net_weight"].dropna() >= 0).all(), "Negative weights."
        assert set(tb["quantity_unit"].dropna()) <= {"kg"}, (
            f"Unexpected quantity units: {set(tb['quantity_unit'].dropna())}"
        )
    # Every reporter code maps to one name, so partner rows (matched by code) line up with the totals.
    assert (tb_world.groupby("country_code", observed=True)["country"].nunique() == 1).all()


def sanity_check_outputs(tb: Table) -> None:
    """Check the garden table before saving."""
    assert not tb.duplicated(subset=["country", "year"]).any(), "Duplicate (country, year) rows."
    for col in ["exports", "imports", "exports_by_air", "imports_by_air"]:
        assert (tb[col].dropna() >= 0).all(), f"Negative values in {col}."
    for col in [
        "share_of_global_exports",
        "share_of_global_imports",
        "share_of_exports_by_air",
        "share_of_imports_by_air",
    ]:
        assert (tb[col].dropna() >= 0).all(), f"Negative values in {col}."
    # A country's share of the World total can't exceed 100%.
    for flow in FLOWS.values():
        assert (tb[f"share_of_global_{flow}"].dropna() <= 100 + 1e-6).all(), f"Share of global {flow} above 100%."
    # Air trade above the total points to a reporting error worth a look.
    for flow in FLOWS.values():
        too_high = tb[f"share_of_{flow}_by_air"] > 100 + 1e-6
        if too_high.any():
            paths.log.warning(f"Air {flow} above total for: {tb.loc[too_high, ['country', 'year']].values.tolist()}")
    # Soft check for outliers: a one-year spike, over ten times both neighboring years (the OECD drops such entries).
    tb_countries = tb[~tb["country"].isin(REGIONS)].sort_values(["country", "year"])
    for flow in FLOWS.values():
        previous = tb_countries.groupby("country")[flow].shift(1)
        following = tb_countries.groupby("country")[flow].shift(-1)
        values = tb_countries[flow]
        spikes = tb_countries[(values > 10 * previous) & (values > 10 * following) & (values > 10_000)]
        if not spikes.empty:
            paths.log.warning(
                f"Possible {flow} outliers (one-year spikes): {spikes[['country', 'year']].values.tolist()}"
            )
    # World totals: global trade was about 15 million tonnes a year before China's 2018 import ban.
    world = tb[tb["country"] == "World"].set_index("year")
    for flow in FLOWS.values():
        assert 1e7 < world.loc[2014, flow] < 2e7, f"World {flow} in 2014 outside the plausible range (in tonnes)."
