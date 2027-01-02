"""Load a meadow dataset and create a garden dataset."""

import numpy as np
from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Single years of age in the deaths table: 0 to 109, and an open group from 110. Total deaths add up these, since the
# 5-year groups (which leave out age 0 and the open group) repeat the same deaths.
AGES_SINGLE = {str(age) for age in range(110)} | {"110+"}
# Fewest countries and areas a table may hold. A drop usually means a parsing or mapping error.
COUNTRIES_MIN = 46
# Life expectancy at birth, in years. The lowest value on record is about 17 (an epidemic year), the highest about 89.
LIFE_EXPECTANCY_AT_BIRTH_RANGE = (15, 95)
# Births and deaths per 1,000 people. The highest values on record are about 45; a value in another unit is far above.
CRUDE_RATE_MAX = 60


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("hmd")

    # Read table from meadow dataset.
    paths.log.info("reading tables")
    tb_lt = ds_meadow.read("life_tables")
    tb_exp = ds_meadow.read("exposures")
    tb_mort = ds_meadow.read("deaths")
    tb_pop = ds_meadow.read("population")
    tb_pop_before = ds_meadow.read("population_before_border_change")
    tb_births = ds_meadow.read("births")

    # Drop NaNs
    tb_exp = tb_exp.dropna(subset="exposure")
    tb_births = tb_births.dropna(subset="births")

    #
    # Process data.
    #
    paths.log.info("processing tables")

    # 1/ Life tables
    tb_lt = process_table(
        tb=tb_lt,
        col_index=["country", "year", "sex", "age", "type"],
        sex_expected={"females", "males", "total"},
    )
    # Scale central death rates
    tb_lt["central_death_rate"] = tb_lt["central_death_rate"] * 1_000
    tb_lt["probability_of_death"] = tb_lt["probability_of_death"] * 100

    # 2/ Exposures
    tb_exp = process_table(
        tb=tb_exp,
        col_index=["country", "year", "sex", "age", "type"],
    )

    # 3/ Mortality
    tb_mort = process_table(
        tb=tb_mort,
        col_index=["country", "year", "sex", "age", "type"],
    )
    assert set(tb_mort["type"].unique()) == {"period"}, "Unexpected values in column 'type' in mortality tables!"
    tb_mort = tb_mort.drop(columns="type")

    # 4/ Population
    tb_pop = process_table(
        tb=tb_pop,
        col_index=["country", "year", "sex", "age"],
    )
    tb_pop = add_total_population(tb_pop)
    # Total population just before each border change, within the old borders. The monthly birth rates use it.
    tb_pop_before = process_table(
        tb=tb_pop_before,
        col_index=["country", "year", "sex", "age"],
        # Only the countries whose borders changed are in this table.
        warn_on_unused_countries=False,
    )
    tb_pop_before = add_total_population(tb_pop_before)
    tb_pop_before = tb_pop_before.loc[tb_pop_before["age"] == "total"].drop(columns="age")

    # 5/ Births
    tb_births = process_table(
        tb=tb_births,
        col_index=["country", "year", "sex"],
    )

    # Add birth rates
    tb_births = add_birth_rate(tb_pop, tb_births)

    # 6/ Create table with differences and ratios
    tb_ratios = make_table_diffs_ratios(tb_lt)

    # 7/ Death aggregates (absolute and rate)
    ## Aggregate deaths (only use single-year age groups, and not ranges, to avoid double-counting)
    tb_mort_all = tb_mort.loc[tb_mort["age"].isin(AGES_SINGLE)]
    assert set(tb_mort_all["age"]) == AGES_SINGLE, "The deaths table lacks some single years of age."
    # NOTE: skipna=False keeps a total missing when any age is missing (e.g. Belgium 1914–1918, which HMD doesn't
    # publish), instead of summing the missing ages as zero.
    tb_mort_all = tb_mort_all.groupby(["country", "year", "sex"], as_index=False)["deaths"].sum(skipna=False)
    assert (tb_mort_all["deaths"].dropna() > 0).all(), "Some total deaths are zero or negative."
    ## Population table already provides total population
    tb_pop_all = tb_pop.loc[tb_pop["age"] == "total"]
    ## Merge & estimate rate
    tb_deaths = tb_mort_all.merge(tb_pop_all, on=["country", "year", "sex"])
    tb_deaths["death_rate"] = tb_deaths["deaths"] / tb_deaths["population"] * 1_000
    tb_deaths = tb_deaths.drop(columns=["age", "population"])

    # Check coverage, units and value ranges.
    sanity_check_outputs(tb_lt=tb_lt, tb_births=tb_births, tb_deaths=tb_deaths, tb_pop=tb_pop, tb_mort=tb_mort)

    # Create list with tables
    paths.log.info("saving tables")
    tables = [
        tb_lt.format(["country", "year", "sex", "age", "type"]),
        tb_exp.format(["country", "year", "sex", "age", "type"]),
        tb_mort.format(["country", "year", "sex", "age"]),
        tb_pop.format(["country", "year", "sex", "age"]),
        tb_pop_before.format(["country", "year", "sex"], short_name="population_before_border_change"),
        tb_births.format(["country", "year", "sex"]),
        tb_ratios.format(["country", "year", "age", "type"], short_name="diff_ratios"),
        tb_deaths.format(["country", "year", "sex"], short_name="deaths_agg"),
    ]

    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the meadow dataset.
    ds_garden = paths.create_dataset(
        tables=tables,
        check_variables_metadata=True,
    )

    # Save changes in the new garden dataset.
    ds_garden.save()


def sanity_check_outputs(tb_lt: Table, tb_births: Table, tb_deaths: Table, tb_pop: Table, tb_mort: Table) -> None:
    """Check that no country was lost, and that values are in the unit and range the metadata describes."""
    # Coverage.
    for name, tb in {"life tables": tb_lt, "births": tb_births, "deaths": tb_deaths, "population": tb_pop}.items():
        n_countries = tb["country"].nunique()
        assert n_countries >= COUNTRIES_MIN, f"{name}: {n_countries} countries, expected at least {COUNTRIES_MIN}."

    # Life tables: probabilities are in percent and survivors are out of 100,000.
    assert_in_range(tb_lt, "probability_of_death", 0, 100)
    assert_in_range(tb_lt, "number_survivors", 0, 100_000)
    assert_in_range(tb_lt[tb_lt["age"].astype(str) == "0"], "life_expectancy", *LIFE_EXPECTANCY_AT_BIRTH_RANGE)

    # Births, deaths and population: counts are not negative, rates are per 1,000 people.
    assert_in_range(tb_births, "births", 0, float("inf"))
    assert_in_range(tb_births, "birth_rate", 0, CRUDE_RATE_MAX)
    assert_in_range(tb_deaths, "death_rate", 0, CRUDE_RATE_MAX)
    assert_in_range(tb_pop, "population", 0, float("inf"))

    # Total deaths cover every age: they equal the 5-year groups plus age 0 and the open group from 110.
    ages_grouped = tb_mort["age"].str.contains("-") | tb_mort["age"].isin(["0", "110+"])
    keys = ["country", "year", "sex"]
    tb_check = tb_mort[ages_grouped].groupby(keys, as_index=False)["deaths"].sum(skipna=False)
    tb_check = tb_check.merge(tb_deaths[keys + ["deaths"]], on=keys, suffixes=("_groups", "_total")).dropna()
    difference = (tb_check["deaths_groups"] - tb_check["deaths_total"]).abs() / tb_check["deaths_total"]
    assert (difference < 1e-4).all(), (
        f"Total deaths differ from the sum over age groups:\n{tb_check[difference >= 1e-4]}"
    )


def assert_in_range(tb: Table, column: str, lower: float, upper: float) -> None:
    """Fail when a non-missing value of `column` is outside [lower, upper], and show the rows."""
    values = tb[column].astype(float)
    outside = tb[(values < lower) | (values > upper)]
    assert outside.empty, f"`{column}` has values outside [{lower}, {upper}]:\n{outside.head(10)}"


def process_table(tb, col_index, sex_expected=None, callback_post=None, warn_on_unused_countries=True):
    """Reshape a table.

    Input table has column `format`, which is sort-of redundant. This function ensures we can safely drop it (i.e. no duplicate rows).

    Additionally, it standardizes the dimension values.
    """
    paths.log.info(f"processing table {tb.m.short_name}")

    # Rename country column
    tb = tb.rename(columns={"popname": "country"})

    if sex_expected is None:
        sex_expected = {"female", "male", "total"}

    # Standardize dimension values
    tb = standardize_sex_cat_names(tb, sex_expected)

    # Drop duplicate rows
    tb = tb.sort_values("format").drop_duplicates(subset=[col for col in tb.columns if col != "format"], keep="first")

    # Check no duplicates
    if callback_post is not None:
        tb = callback_post(tb)
    else:
        summary = tb.groupby(col_index, as_index=False).size().sort_values("size")
        row_dups = summary.loc[summary["size"] != 1]
        assert row_dups.empty, "Found duplicated rows in life tables!"

    # Final dropping of columns
    tb = tb.drop(columns="format")

    # Country name standardization
    tb = paths.regions.harmonize_names(tb, warn_on_unused_countries=warn_on_unused_countries)

    # Make year column integer
    tb["year"] = tb["year"].astype(int)

    return tb


def standardize_sex_cat_names(tb, sex_expected):
    # Define expected sex categories
    sex_expected = {s.lower() for s in sex_expected}

    # Set sex categories to lowercase
    tb["sex"] = tb["sex"].str.lower()

    # Sanity check categories
    sex_found = set(tb["sex"].unique())
    assert sex_found == sex_expected, f"Unexpected sex categories! Found {sex_found} but expected {sex_expected}"

    # Rename
    tb["sex"] = tb["sex"].replace({"females": "female", "males": "male"})

    return tb


def add_total_population(tb_pop):
    flag = tb_pop["age"].str.match(r"^(\d{1,3}|\d{3}\+)$")
    tb_pop_total = tb_pop[flag]
    # Keep the total missing when any age is missing, instead of summing the missing ages as zero.
    tb_pop_total = tb_pop_total.groupby(["country", "year", "sex"], as_index=False)["population"].sum(skipna=False)
    assert (tb_pop_total["population"].dropna() > 0).all(), "Some total populations are zero or negative."
    tb_pop_total["age"] = "total"
    tb_pop = pr.concat([tb_pop, tb_pop_total], ignore_index=True)
    return tb_pop


def make_table_diffs_ratios(tb: Table) -> Table:
    """Create table with metric differences and ratios.

    Currently, we estimate:

    - female - male: Life expectancy
    - male/female: Life Expectancy, Central Death Rate
    """
    # Pivot & obtain differences and ratios
    cols_index = ["country", "year", "age", "type"]
    tb_new = (
        tb.pivot_table(
            index=cols_index,
            columns="sex",
            values=["life_expectancy", "central_death_rate"],
        )
        .assign(
            life_expectancy_fm_diff=lambda df: df[("life_expectancy", "female")] - df[("life_expectancy", "male")],
            life_expectancy_fm_ratio=lambda df: df[("life_expectancy", "female")] / df[("life_expectancy", "male")],
            central_death_rate_mf_ratio=lambda df: (
                df[("central_death_rate", "male")] / df[("central_death_rate", "female")]
            ),
        )
        .reset_index()
    )

    # Keep relevant columns
    cols = [col for col in tb_new.columns if col[1] == ""]
    tb_new = tb_new.loc[:, cols]

    # Rename columns
    tb_new.columns = [col[0] for col in tb_new.columns]

    # Add metadata back
    for col in tb_new.columns:
        if col not in cols_index:
            tb_new[col].metadata.origins = tb["life_expectancy"].m.origins.copy()
            tb_new[col] = tb_new[col].replace([np.inf, -np.inf], np.nan)

    return tb_new


def add_birth_rate(tb_pop, tb_births):
    tb_pop_agg = tb_pop[tb_pop["age"] == "total"].drop(columns="age")
    tb_births = tb_births.merge(tb_pop_agg, on=["country", "year", "sex"], how="left")
    tb_births["birth_rate"] = tb_births["births"] / tb_births["population"] * 1_000
    tb_births["birth_rate"] = tb_births["birth_rate"].replace([np.inf, -np.inf], np.nan)
    tb_births = tb_births.drop(columns=["population"])
    return tb_births
