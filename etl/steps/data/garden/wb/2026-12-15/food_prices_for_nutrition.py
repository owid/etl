"""Load a meadow dataset and create a garden dataset."""

from owid.catalog import Table, VariableMeta

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


# Expected classifications, sorted from oldest to newest.
EXPECTED_CLASSIFICATIONS = ["FPN 5.0"]
# Classification to adopt (by default, the latest one).
CLASSIFICATION = EXPECTED_CLASSIFICATIONS[-1]

# All costs are given in local currency units and in "PPP dollars".
# The producer reports the latter in current PPP$ (international-$ of each year), so they are not adjusted for inflation.
# This only matters for the cost of a healthy diet, since all other costs are given for just a single year.
# We adjust the cost of a healthy diet for inflation with the US consumer price index, to express it in constant PPP$ of PPP_YEAR.
# NOTE: If a future release reports the cost of a healthy diet in constant PPP$, remove this adjustment.
PPP_YEAR = 2021

# Alternative attribution for share and number who cannot afford a healthy diet.
ATTRIBUTION_CANNOT_AFFORD = "FAO and World Bank (2026), using data and methods from Bai et al. (2024)"


def adapt_units(tb: Table) -> Table:
    # Change units from million people to people.
    for column in [column for column in tb.columns if column.startswith("millions_of_people")]:
        tb[column] *= 1e6
        tb = tb.rename(columns={column: column.replace("millions_of_people", "people")}, errors="raise")

    # Convert units expressed as fractions to percentages.
    for column in [
        column
        for column in tb.columns
        if (column.startswith(("cost_share_", "affordability_")) or "relative_to_the_" in column)
    ]:
        tb[column] *= 100

    return tb


def use_population_weighted_averages(tb: Table) -> Table:
    # For regions, income groups, and the World, the producer gives two averages of each cost across countries:
    # a simple average, and (since the 2026 update) a population-weighted average.
    # Use the population-weighted average in the cost indicators, and keep the simple average in separate indicators.
    groups_expected = {
        "World",
        "High-income countries",
        "Upper-middle-income countries",
        "Lower-middle-income countries",
        "Low-income countries",
        "East Asia and Pacific (WB)",
        "Europe and Central Asia (WB)",
        "Latin America and Caribbean (WB)",
        "Middle East, North Africa, Afghanistan and Pakistan (WB)",
        "North America (WB)",
        "South Asia (WB)",
        "Sub-Saharan Africa (WB)",
    }
    is_group = tb["country"].isin(groups_expected)
    columns_weighted = [column for column in tb.columns if column.startswith("population_weighted_")]
    assert len(columns_weighted) > 0, "Population-weighted costs not found."
    for column_weighted in columns_weighted:
        column = column_weighted.replace("population_weighted_", "")
        is_weighted = tb[column_weighted].notnull()
        error = f"Expected a simple and a population-weighted average of {column} for the same groups and years."
        assert set(tb[is_weighted]["country"]) == groups_expected, error
        assert (tb[is_group][column].notnull() == is_weighted[is_group]).all(), error
        tb[f"simple_average_{column}"] = tb[column].copy()
        tb.loc[~is_weighted, f"simple_average_{column}"] = None
        tb.loc[is_weighted, column] = tb.loc[is_weighted, column_weighted]
        tb = tb.drop(columns=[column_weighted], errors="raise")

    return tb


def adjust_cost_for_inflation(tb: Table, tb_cpi: Table) -> Table:
    # An international-$ of a given year is worth one US dollar of that year, so the inflation left in the cost is US inflation.
    # Multiply the cost of each year by CPI(PPP_YEAR) / CPI(year), where CPI is the US consumer price index.
    tb_cpi = tb_cpi[["year", "all_items"]].rename(columns={"all_items": "cpi"}, errors="raise")
    cpi_base_value = tb_cpi[tb_cpi["year"] == PPP_YEAR]["cpi"].item()
    tb_cpi["cpi_adjustment_factor"] = cpi_base_value / tb_cpi["cpi"]
    # Keep only the origin of the consumer price index, so that its descriptions do not end up in the cost indicators.
    tb_cpi["cpi_adjustment_factor"].metadata = VariableMeta(origins=tb_cpi["cpi"].metadata.origins)
    tb = tb.merge(tb_cpi[["year", "cpi_adjustment_factor"]], on=["year"], how="left")
    error = "The US consumer price index does not cover all years of the cost of a healthy diet."
    assert tb["cpi_adjustment_factor"].notnull().all(), error
    for column in ["cost_of_a_healthy_diet_in_ppp_dollars", "simple_average_cost_of_a_healthy_diet_in_ppp_dollars"]:
        tb[column] *= tb["cpi_adjustment_factor"]
    tb = tb.drop(columns=["cpi_adjustment_factor"], errors="raise")

    return tb


def sanity_check_inputs(tb: Table) -> None:
    # In the United States, one international-$ of a given year is one US dollar of that year.
    # So the cost in PPP$ equals the cost in local currency only while the producer reports current PPP$.
    tb_us = tb[tb["country"] == "United States"].dropna(subset=["cost_of_a_healthy_diet_in_ppp_dollars"])
    error = "The cost of a healthy diet is no longer given in current PPP$, so it should not be adjusted for inflation."
    assert len(tb_us) > 1, error
    difference = tb_us["cost_of_a_healthy_diet_in_ppp_dollars"] - tb_us["cost_of_a_healthy_diet_in_local_currency_unit"]
    assert (difference.abs() < 0.005).all(), error


def sanity_check_outputs(tb: Table) -> None:
    # Check data coverage is as expected.
    # All cost columns are given for just a single year, except the cost of a healthy diet, which is given for multiple years.
    for column in tb.columns:
        if ("cost_of_a" in column) and ("relative" not in column):
            if "healthy" not in column:
                assert set(tb.dropna(subset=column)["year"]) == {PPP_YEAR}
            else:
                assert len(set(tb.dropna(subset=column)["year"])) > 1

    # Other sanity checks.
    for column in tb.columns:
        if column.startswith("cost_of_"):
            assert (tb[column] > 0).all(), f"{column} has non-positive values"
        if column.startswith(("percent_of_the_population", "cost_share_")):
            assert tb[column].dropna().between(0, 100).all(), f"{column} has values outside the range 0-100%"
        if column.startswith("people_who_cannot_afford"):
            assert (tb[column].dropna() >= 0).all(), f"{column} has negative values"

    error = "The cost of a healthy diet was expected to be larger than the cost of a nutrient-adequate diet."
    assert (
        tb["cost_of_a_healthy_diet_in_ppp_dollars"] >= tb["cost_of_a_nutrient_adequate_diet_in_ppp_dollars"]
    ).all(), error

    error = "The cost of a nutrient-adequate diet was expected to be larger than the cost of an energy-sufficient diet."
    assert (
        tb["cost_of_a_nutrient_adequate_diet_in_ppp_dollars"] >= tb["cost_of_an_energy_sufficient_diet_in_ppp_dollars"]
    ).all()

    column = "cost_of_a_healthy_diet_in_ppp_dollars"
    check = tb.dropna(subset=column).sort_values(["country", "year"]).reset_index(drop=True)
    check["pct_change"] = abs(check.groupby("country")[column].pct_change())
    abrupt_changes = check[check["pct_change"].abs() > 0.3]
    error = "Abrupt variation in the cost of a healthy diet in unexpected countries."
    assert set(abrupt_changes["country"]) == {"Lebanon", "Syria"}, error


def change_attribution(tb: Table, columns: list[str], attribution_text: str) -> Table:
    """
    Change attribution for some indicators as suggested by authors.
    """
    for col in columns:
        tb[col].m.origins[0].attribution = attribution_text

    return tb


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset and read its main table.
    ds_meadow = paths.load_dataset("food_prices_for_nutrition")
    tb = ds_meadow.read("food_prices_for_nutrition")

    # Load the US consumer price index, used to adjust the cost of a healthy diet for inflation.
    ds_cpi = paths.load_dataset("us_consumer_prices")
    tb_cpi = ds_cpi.read("us_consumer_prices")

    #
    # Process data.
    #
    # Sanity check.
    error = "Expected classifications have changed."
    assert set(tb["classification"]) == set(EXPECTED_CLASSIFICATIONS), error

    # Select the latest classification.
    tb = (
        tb[tb["classification"] == CLASSIFICATION]
        .drop(columns=["classification"], errors="raise")
        .reset_index(drop=True)
    )

    # Rename columns conveniently.
    tb = tb.rename(columns={"economy": "country"}, errors="raise")

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb)

    # Adapt units.
    tb = adapt_units(tb=tb)

    # Sanity check inputs.
    sanity_check_inputs(tb=tb)

    # Use the population-weighted averages of costs for regions, income groups, and the World.
    tb = use_population_weighted_averages(tb=tb)

    # Adjust the cost of a healthy diet for inflation.
    tb = adjust_cost_for_inflation(tb=tb, tb_cpi=tb_cpi)

    # Change attributions for share and number of people who cannot afford a healthy diet.
    tb = change_attribution(
        tb=tb,
        columns=[
            "people_who_cannot_afford_a_healthy_diet",
            "percent_of_the_population_who_cannot_afford_a_healthy_diet",
        ],
        attribution_text=ATTRIBUTION_CANNOT_AFFORD,
    )

    # Remove attributions for cost_of_an_energy_sufficient_diet and cost_of_a_nutrient_adequate_diet.
    for diet in ["an_energy_sufficient", "a_nutrient_adequate"]:
        for currency in ["in_ppp_dollars", "in_local_currency_unit"]:
            tb = change_attribution(
                tb=tb,
                columns=[f"cost_of_{diet}_diet_{currency}"],
                attribution_text=None,
            )

    # Sanity check outputs.
    sanity_check_outputs(tb=tb)

    # Set an appropriate index and sort conveniently.
    tb = tb.format()

    # The costs in the original data (since the 2025 update) are given in local currency unit, and in PPP$.
    # For simplicity, since we are only using costs in PPP$, remove local currency unit.
    columns_to_drop = [
        column
        for column in tb.columns
        if (("in_local_currency_unit" in column) or ("in_current_ppp_dollars" in column))
    ]
    tb = tb.drop(columns=columns_to_drop, errors="raise")

    # Since the 2026 update, the original data also includes GDP and GNI per capita, which are empty. Remove them.
    columns_empty = [column for column in tb.columns if column.startswith(("gdp_per_capita", "gni_per_capita"))]
    assert tb[columns_empty].isna().all().all(), "GDP and GNI per capita were expected to be empty."
    tb = tb.drop(columns=columns_empty, errors="raise")

    #
    # Save outputs.
    #
    # Create a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb])
    ds_garden.save()
