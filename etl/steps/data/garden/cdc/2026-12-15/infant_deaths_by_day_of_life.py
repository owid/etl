"""Infant deaths in the United States by day of life, from CDC WONDER's linked birth and infant death records."""

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# The source covers the whole United States, so it has no country column.
COUNTRY = "United States"

# Days of age in the first year of life: from 0 (the first 24 hours) to 364.
DAYS = range(0, 365)

# Labels the source uses for deaths outside those days.
LABELS_OUTSIDE_FIRST_YEAR = ["365 days", "Unknown or Not Stated"]


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("infant_deaths_by_day_of_life")
    tb = ds_meadow.read("infant_deaths_by_day_of_life")

    #
    # Process data.
    #
    sanity_check_inputs(tb)

    # Keep the days of the first year of life (the other rows have no deaths).
    tb = tb[~tb["age_at_death"].isin(LABELS_OUTSIDE_FIRST_YEAR)].reset_index(drop=True)

    # Turn labels such as "12 days" into numbers, and sort by age.
    days = tb["age_at_death"].astype(str).str.extract(r"^(\d+) days?$", expand=False)
    tb["days_since_birth"] = pr.to_numeric(days).astype(int).copy_metadata(tb["age_at_death"])
    tb = tb.drop(columns="age_at_death").sort_values("days_since_birth").reset_index(drop=True)
    tb["country"] = COUNTRY

    # Add cumulative deaths, as a share of births and of all deaths in the first year.
    cumulative_deaths = tb["deaths"].cumsum()
    tb["cumulative_share_of_births"] = 100 * cumulative_deaths / tb["births"]
    tb["cumulative_share_of_infant_deaths"] = 100 * cumulative_deaths / tb["deaths"].sum()

    sanity_check_outputs(tb)

    tb = tb.format(["country", "years", "days_since_birth"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()


def sanity_check_inputs(tb: Table) -> None:
    assert tb["years"].nunique() == 1, "Expected a single period."
    assert tb["births"].nunique() == 1, "Every row should have the same births: all those in the period."

    # WONDER's form selects only the latest year by default, so check that births add up to the whole period.
    first_year, last_year = (int(year) for year in str(tb["years"].iloc[0]).split("-"))
    births_per_year = tb["births"].iloc[0] / (last_year - first_year + 1)
    assert 3.3e6 < births_per_year < 4.2e6, f"Implausible births per year: {births_per_year:,.0f}."

    # The rows this step drops must be empty.
    outside = tb[tb["age_at_death"].isin(LABELS_OUTSIDE_FIRST_YEAR)]
    assert len(outside) == len(LABELS_OUTSIDE_FIRST_YEAR), "Unexpected labels for ages outside the first year."
    assert outside["deaths"].sum() == 0, "There are deaths at 365 days or at an unknown age."

    # WONDER hides counts of 1 to 9, and NCHS considers rates based on fewer than 20 deaths unreliable.
    fewest_deaths = tb.loc[~tb["age_at_death"].isin(LABELS_OUTSIDE_FIRST_YEAR), "deaths"].min()
    assert fewest_deaths >= 20, f"A day has only {fewest_deaths} deaths: combine more years."


def sanity_check_outputs(tb: Table) -> None:
    assert list(tb["days_since_birth"]) == list(DAYS), "Expected one row for each day from 0 to 364."

    # The source's rate must match its own deaths and births.
    difference = (tb["death_rate"] - 1000 * tb["deaths"] / tb["births"]).abs().max()
    assert difference < 1e-6, f"Death rates don't match deaths and births (difference: {difference})."

    # The infant mortality rate has been between 5 and 6 deaths per 1,000 births since 2017.
    infant_mortality_rate = tb["death_rate"].sum()
    assert 4.5 < infant_mortality_rate < 6.5, f"Implausible infant mortality rate: {infant_mortality_rate}."
    assert abs(tb["cumulative_share_of_infant_deaths"].iloc[-1] - 100) < 1e-6, "Deaths don't add up to 100%."
