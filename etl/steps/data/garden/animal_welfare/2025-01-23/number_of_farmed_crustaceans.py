"""Load a meadow dataset and create a garden dataset."""

from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Column names to select and how to rename them.
COLUMNS = {
    "country": "country",
    "year": "year",
    "numbers__lower__in_millions": "n_farmed_crustaceans_low",
    "numbers__midpoint__in_millions": "n_farmed_crustaceans",
    "numbers__upper__in_millions": "n_farmed_crustaceans_high",
}

# Label of the estimates that round to zero million crustaceans (namely estimates below 500,000 crustaceans).
# Fishcount rounds its estimates to 2 significant figures or to the nearest million, so an estimate between 500,000 and
# 1 million is shown as "1".
LABEL_BELOW_HALF_MILLION = "< 1"
# Value (in million crustaceans) that replaces that label in each column: the lowest and the highest values it can stand
# for in the lower and upper limits, and the middle of that range in the midpoint.
VALUES_BELOW_HALF_MILLION = {
    "n_farmed_crustaceans_low": 0,
    "n_farmed_crustaceans": 0.25,
    "n_farmed_crustaceans_high": 0.5,
}
# Countries with fewer people than this lose their per capita estimates where the source shows "< 1", since "< 1" could
# then mean anything from zero to more than one crustacean per person.
MIN_POPULATION_FOR_PER_CAPITA_BELOW_HALF_MILLION = 500_000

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
]


def sanity_check_inputs(tb: Table) -> None:
    error = "Expected values to be between 0 and 1e12."
    for column in VALUES_BELOW_HALF_MILLION:
        assert (0 <= tb[column]).all(), error
        assert (tb[column] < 1e12).all(), error
    # The source rounds to the nearest million, so the only values below one million are those that replace "< 1".
    # NOTE: If this fails, the source may have changed how it rounds; then revisit VALUES_BELOW_HALF_MILLION.
    for column, value in VALUES_BELOW_HALF_MILLION.items():
        below_one_million = tb[column] < 1e6
        error = f"Unexpected values below one million crustaceans in column {column}."
        assert (tb.loc[below_one_million, column] == value * 1e6).all(), error
    error = "Expected lower limit <= midpoint <= upper limit."
    assert (tb["n_farmed_crustaceans_low"] <= tb["n_farmed_crustaceans"]).all(), error
    assert (tb["n_farmed_crustaceans"] <= tb["n_farmed_crustaceans_high"]).all(), error


def sanity_check_outputs(tb: Table) -> None:
    # Check that the total agrees (within a few percent) with the sum of aggregates from each continent, for non per capita columns.
    tb = tb[[column for column in tb.columns if "per_capita" not in column]].copy()
    world = tb[tb["country"] == "World"].reset_index(drop=True).drop(columns=["country"])
    test = (
        tb[tb["country"].isin(["Africa", "North America", "South America", "Asia", "Europe", "Oceania"])]
        .groupby("year", as_index=False)
        .sum(numeric_only=True)
    )
    assert (100 * abs(world - test) / world < 2).all().all()


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset and read its main table.
    ds_meadow = paths.load_dataset("number_of_farmed_crustaceans")
    tb = ds_meadow.read("number_of_farmed_crustaceans")

    #
    # Process data.
    #
    # Select and rename columns.
    tb = tb[list(COLUMNS)].rename(columns=COLUMNS, errors="raise")

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb=tb)

    # There are cases of "< 1" in the data (estimates below 500,000 crustaceans). Replace them (see
    # VALUES_BELOW_HALF_MILLION). Convert to float and change from million to units.
    for column, value in VALUES_BELOW_HALF_MILLION.items():
        tb[column] = tb[column].replace(LABEL_BELOW_HALF_MILLION, str(value)).astype("Float64") * 1e6

    # Run sanity checks on inputs.
    sanity_check_inputs(tb=tb)

    # Both Tanzania rows (mainland and Zanzibar) are now called "Tanzania"; add them up into one row.
    duplicated = set(tb[tb.duplicated(subset=["country", "year"])]["country"])
    assert duplicated == {"Tanzania"}, f"Unexpected countries with more than one row: {duplicated}"
    tb = tb.groupby(["country", "year"], as_index=False, observed=True).sum(min_count=1)

    # Add region aggregates.
    tb = paths.regions.add_aggregates(tb=tb, regions=REGIONS_TO_ADD, min_num_values_per_year=1)

    # Add per capita number of farmed decapod crustaceans.
    tb = paths.regions.add_per_capita(tb=tb, warn_on_missing_countries=False, drop_population=False)

    # Remove per capita estimates where the source shows "< 1" in a country with few people (see description_processing).
    remove = (tb["n_farmed_crustaceans"] == VALUES_BELOW_HALF_MILLION["n_farmed_crustaceans"] * 1e6) & (
        tb["population"] < MIN_POPULATION_FOR_PER_CAPITA_BELOW_HALF_MILLION
    )
    tb.loc[remove, [f"{column}_per_capita" for column in VALUES_BELOW_HALF_MILLION]] = None
    tb = tb.drop(columns=["population"], errors="raise")

    # Run sanity checks on outputs.
    sanity_check_outputs(tb=tb)

    # Set an appropriate index and sort conveniently.
    tb = tb.format(sort_columns=True)

    #
    # Save outputs.
    #
    # Create a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], check_variables_metadata=True)
    ds_garden.save()
