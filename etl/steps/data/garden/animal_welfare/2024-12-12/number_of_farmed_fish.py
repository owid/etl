"""Load a meadow dataset and create a garden dataset.

NOTES:
- Fishcount also published estimates by country for 2015 to 2017, but we don't use them. In 2016 and 2017, they only count fish with an estimated mean weight (EMW), leaving out about 17% of the global tonnage, and they use older weights. From 2020 onwards, Fishcount uses generic mean weights (GEMWs) whenever there is no EMW. Combining both sets of data created large jumps (both up and down) that came from these changes in method, not from real changes. So we keep only the data from 2020 onwards.
- There are cases of "< 1" (million fish) in the data. Fishcount rounds its estimates to 2 significant figures or to the nearest million, and shows as "< 1" those that round to zero, namely estimates below 500,000 fish (an estimate between 500,000 and 1 million is shown as "1"). We replace "< 1" with zero in the lower limit, with 500,000 fish in the upper limit, and with 250,000 fish (the middle of that range) in the midpoint.
- We take the global data from Mood et al. (2023) and combine it with the latest global data from fishcount.

"""

import owid.catalog.processing as pr
from owid.catalog import Table
from owid.datautils.dataframes import combine_two_overlapping_dataframes

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns to select and how to rename them, for data from 2020 onwards.
COLUMNS_FROM_2020 = {
    "country": "country",
    "year": "year",
    "numbers__lower__in_millions": "n_farmed_fish_low",
    "numbers__midpoint__in_millions": "n_farmed_fish",
    "numbers__upper__in_millions": "n_farmed_fish_high",
}

# Label of the estimates that round to zero million fish (namely estimates below 500,000 fish), in data from 2020 onwards.
LABEL_BELOW_HALF_MILLION = "< 1"
# Value (in million fish) that replaces that label in each column: the lowest and the highest values it can stand for in
# the lower and upper limits, and the middle of that range in the midpoint.
VALUES_BELOW_HALF_MILLION = {
    "n_farmed_fish_low": 0,
    "n_farmed_fish": 0.25,
    "n_farmed_fish_high": 0.5,
}
# Countries with fewer people than this lose their per capita estimates where the source shows "< 1", since "< 1" could
# then mean anything from zero to more than one fish per person.
MIN_POPULATION_FOR_PER_CAPITA_BELOW_HALF_MILLION = 500_000

# Columns to select and how to rename them, for historical data from Mood et al. (2023).
COLUMNS_HISTORICAL = {
    "country": "country",
    "year": "year",
    "n_fish_low": "n_farmed_fish_low",
    "n_fish": "n_farmed_fish",
    "n_fish_high": "n_farmed_fish_high",
}

# Regions to create aggregates for.
REGIONS_TO_ADD = [
    "North America",
    "South America",
    "Europe",
    "European Union (27)",
    "Africa",
    "Asia",
    "Oceania",
    "Low-income countries",
    "Upper-middle-income countries",
    "Lower-middle-income countries",
    "High-income countries",
    "World",
]


def sanity_check_inputs_from_2020(tb_from_2020: Table) -> None:
    # Sanity checks for data from 2020 onwards.
    error = "Expected lower limit < midpoint < upper limit."
    assert (tb_from_2020["n_farmed_fish_low"] <= tb_from_2020["n_farmed_fish"]).all(), error
    assert (tb_from_2020["n_farmed_fish"] <= tb_from_2020["n_farmed_fish_high"]).all(), error
    error = "Expected values to be between 0 and 1e12."
    for column in ["n_farmed_fish_low", "n_farmed_fish", "n_farmed_fish_high"]:
        assert (0 <= tb_from_2020[column]).all(), error
        assert (tb_from_2020[column] < 1e12).all(), error
    # The source rounds to the nearest million, so the only values below one million are those that replace "< 1".
    # NOTE: If this fails, the source may have changed how it rounds; then revisit VALUES_BELOW_HALF_MILLION.
    for column, value in VALUES_BELOW_HALF_MILLION.items():
        below_one_million = tb_from_2020[column] < 1e6
        error = f"Unexpected values below one million fish in column {column}."
        assert (tb_from_2020.loc[below_one_million, column] == value * 1e6).all(), error


def add_per_capita_variables(tb: Table) -> Table:
    tb = paths.regions.add_population(tb, warn_on_missing_countries=False)
    tb["n_farmed_fish_low_per_capita"] = tb["n_farmed_fish_low"] / tb["population"]
    tb["n_farmed_fish_per_capita"] = tb["n_farmed_fish"] / tb["population"]
    tb["n_farmed_fish_high_per_capita"] = tb["n_farmed_fish_high"] / tb["population"]
    # Remove per capita estimates where the source shows "< 1" in a country with few people (see description_processing).
    remove = (tb["n_farmed_fish"] == VALUES_BELOW_HALF_MILLION["n_farmed_fish"] * 1e6) & (
        tb["population"] < MIN_POPULATION_FOR_PER_CAPITA_BELOW_HALF_MILLION
    )
    tb.loc[remove, [f"{column}_per_capita" for column in VALUES_BELOW_HALF_MILLION]] = None
    # Drop population column.
    tb = tb.drop(columns=["population"], errors="raise")
    return tb


def sanity_check_outputs(tb: Table) -> None:
    # Check that the total agrees with the sum of aggregates from each continent, for non per capita columns.
    tb = tb[[column for column in tb.columns if "per_capita" not in column]].copy()
    # NOTE: Before 2020 there is only global data (from Mood et al. (2023)), so there are no continents to compare with.
    for year in tb[tb["year"] >= 2020]["year"].unique():
        world = tb[(tb["country"] == "World") & (tb["year"] == year)].reset_index(drop=True).drop(columns=["country"])
        test = (
            tb[
                (tb["year"] == year)
                & (tb["country"].isin(["Africa", "North America", "South America", "Asia", "Europe", "Oceania"]))
            ]
            .groupby("year", as_index=False)
            .sum(numeric_only=True)
        )
        assert (100 * abs(world - test) / world < 1).all().all()


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset and read its main table.
    ds_meadow = paths.load_dataset("number_of_farmed_fish")
    tb_from_2020 = ds_meadow.read("number_of_farmed_fish_from_2020")

    # Load Mood et al. (2023) historical data and read its main table.
    ds_historical = paths.load_dataset("farmed_finfishes_used_for_food")
    tb_historical = ds_historical.read("farmed_finfishes_used_for_food")

    #
    # Process data.
    #
    # Select and rename columns for data from 2020.
    tb_from_2020 = tb_from_2020[list(COLUMNS_FROM_2020)].rename(columns=COLUMNS_FROM_2020, errors="raise")

    # Prepare data from 2020 onwards.
    # There are cases of "< 1" in the data (estimates below 500,000 fish). Replace them (see VALUES_BELOW_HALF_MILLION).
    # Convert to float and change from million fish to fish.
    for column, value in VALUES_BELOW_HALF_MILLION.items():
        tb_from_2020[column] = (
            tb_from_2020[column].replace(LABEL_BELOW_HALF_MILLION, str(value)).astype("Float64") * 1e6
        )

    # Run sanity checks on inputs for data from 2020.
    sanity_check_inputs_from_2020(tb_from_2020=tb_from_2020)

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb_from_2020)

    # In data from 2020 onwards, Zanzibar is separate from Tanzania. Merge it with Tanzania (the difference is tiny in any case).
    tb = pr.concat(
        [
            tb[tb["country"] != "Tanzania"],
            tb[tb["country"] == "Tanzania"]
            .groupby("year", as_index=False)
            .agg({column: "sum" for column in ["n_farmed_fish_low", "n_farmed_fish", "n_farmed_fish_high"]})
            .assign(**{"country": "Tanzania"}),
        ],
        ignore_index=True,
    )

    # Add region aggregates.
    # NOTE: Data from 2020 onwards contains global data. We will ignore it to create our own aggregate.
    tb = paths.regions.add_aggregates(
        tb=tb[~tb["country"].isin(REGIONS_TO_ADD)], regions=REGIONS_TO_ADD, min_num_values_per_year=1
    )

    # Select and rename columns in historical global data from Mood et al. (2023).
    tb_historical = (
        tb_historical[list(COLUMNS_HISTORICAL)]
        .rename(columns=COLUMNS_HISTORICAL, errors="raise")
        .astype({column: "Float64" for column in ["n_farmed_fish_low", "n_farmed_fish", "n_farmed_fish_high"]})
    )

    # Combine with historical (only global) data from Mood et al. (2023). Where there is overlap (prior to 2019) prioritize historical data (which contains data for fish without an EMW).
    tb = combine_two_overlapping_dataframes(df1=tb_historical, df2=tb, index_columns=["country", "year"])

    # Add per capita number of farmed fish.
    tb = add_per_capita_variables(tb=tb)

    # Run sanity checks on outputs.
    sanity_check_outputs(tb=tb)

    # Improve table format.
    tb = tb.format(sort_columns=True, short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Instead of having an attribution for each individual snapshot, add a single attribution, with the latest year of all origins.
    publication_year = max([origin.date_published for origin in tb["n_farmed_fish"].m.origins])

    # Create a new garden dataset.
    ds_garden = paths.create_dataset(
        tables=[tb], check_variables_metadata=True, yaml_params={"publication_year": publication_year}
    )
    ds_garden.save()
