"""Load a meadow dataset and create a garden dataset."""

import owid.catalog.processing as pr
from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Dummy indicators stored as No/Yes categories, so the Swimlane chart can show them.
COLUMNS_NO_YES = ["statagency", "civreg", "popreg", "census_10_years", "register_based_census_10_years"]

# Indicators counted by region, as the number of countries where they take the value 1.
COLUMNS_TO_COUNT = [
    "civreg",
    "popreg",
    "statagency",
    "census",
    "register_based_census",
    "census_10_years",
    "register_based_census_10_years",
]

# Regions to aggregate.
REGIONS = [
    "Europe",
    "Asia",
    "North America",
    "South America",
    "Africa",
    "Oceania",
    "High-income countries",
    "Low-income countries",
    "Lower-middle-income countries",
    "Upper-middle-income countries",
    "European Union (27)",
    "World",
]

# Dummy indicators in the source, which can only be 0 or 1. The source codes `first_moderncensus` as 1 or missing.
COLUMNS_DUMMY = [
    "statagency",
    "census",
    "first_moderncensus",
    "register_based_census",
    "yearbook_published",
    "yearbook_coverage",
    "civreg",
    "popreg",
    "statag_intro",
]

# Graded and aggregate indexes in the source, with the range given in the codebook.
COLUMNS_RANGE = {
    "censusgraded_ability": (0, 30),
    "ybcov_ability": (0, 10),
    "infcap_irt": (0, 1),
    "infcap_pca": (0, 1),
}


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("information_capacity_dataset")
    tb = ds_meadow.read("information_capacity_dataset")

    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Drop country id columns.
    tb = tb.drop(columns=["ccodecow", "vdemcode"])

    # Add the indicators on censuses run within the last 10 years.
    tb = add_new_indicators(tb)

    # Harmonize country names (dropping the historical German and Italian states listed as excluded).
    tb = paths.regions.harmonize_names(tb)

    # Add regional counts.
    tb = regional_aggregations(tb)

    sanity_check_outputs(tb)

    # Store dummy indicators as No/Yes categories. Done after the regional aggregations, which sum the numeric values.
    tb = dummies_to_no_yes(tb, COLUMNS_NO_YES)

    # Set an index and sort.
    tb = tb.format(["country", "year"])

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()


def add_new_indicators(tb: Table) -> Table:
    """Add indicators on whether a census, and a register-based census, were run in the last 10 years."""
    # Build every country-year combination, so the 10-year windows count calendar years even where the source has gaps.
    tb["year"] = tb["year"].astype(int)
    tb_years = Table({"year": range(tb["year"].min(), tb["year"].max() + 1)})
    tb_countries = Table({"country": tb["country"].unique().tolist()})
    tb_countries_years = pr.merge(tb_years, tb_countries, how="cross")
    tb = pr.merge(tb_countries_years, tb, how="left", on=["country", "year"], short_name=tb.metadata.short_name)
    tb = tb.sort_values(by=["country", "year"]).reset_index(drop=True)

    # Flag the years with at least one census (or register-based census) in the current year or the previous nine.
    for column in ["census", "register_based_census"]:
        new_column = f"{column}_10_years"
        tb[new_column] = tb.groupby("country")[column].transform(lambda s: s.rolling(10, min_periods=1).sum())
        tb[new_column] = (tb[new_column] > 0).astype(int)
        tb[new_column] = tb[new_column].copy_metadata(tb[column])

    return tb


def dummies_to_no_yes(tb: Table, columns: list[str]) -> Table:
    """Replace the 0/1 values of dummy indicators with "No"/"Yes", as a categorical indicator (`sort` is ignored by Grapher)."""
    # NOTE: On each update, check in the source's codebook (or in this step, for codes we build) that every code still
    #   means the category labeled here, and that no codes were added or removed. The recoding fails on a code with no
    #   label, but not on a code whose meaning changed.
    labels = {0: "No", 1: "Yes"}
    for column in columns:
        unknown = set(tb[column].dropna().unique()) - set(labels)
        assert not unknown, f"Column `{column}` has values other than 0 and 1: {unknown}"
        metadata = tb[column].metadata
        tb[column] = tb[column].map(labels).astype("category")
        tb[column].metadata = metadata
        tb[column].metadata.type = "string"
        tb[column].metadata.sort = list(labels.values())
    return tb


def regional_aggregations(tb: Table) -> Table:
    """Add, for each region, the number of countries where each indicator in COLUMNS_TO_COUNT takes the value 1."""
    # Count into separate `<indicator>_region` columns, so the country-level indicators stay empty for regions.
    columns_region = {column: f"{column}_region" for column in COLUMNS_TO_COUNT}
    tb_regions = tb[["country", "year"] + COLUMNS_TO_COUNT].rename(columns=columns_region)

    # Sum over member countries. No coverage threshold, since the indicator is a count of countries with data.
    tb_regions = paths.regions.add_aggregates(
        tb_regions,
        regions=REGIONS,
        aggregations=dict.fromkeys(columns_region.values(), "sum"),
    )

    # Keep only the regions, and add them to the country-level table.
    tb_regions = tb_regions[tb_regions["country"].isin(REGIONS)].reset_index(drop=True)
    tb = pr.concat([tb, tb_regions], ignore_index=True)

    return tb


def sanity_check_inputs(tb: Table) -> None:
    """Check the meadow table against the codebook."""
    expected_columns = {"country", "year", "ccodecow", "vdemcode"} | set(COLUMNS_DUMMY) | set(COLUMNS_RANGE)
    assert set(tb.columns) == expected_columns, f"Unexpected columns: {set(tb.columns) ^ expected_columns}"
    assert not tb.duplicated(subset=["country", "year"]).any(), "Duplicate (country, year) rows in the source."
    for column in COLUMNS_DUMMY:
        unknown = set(tb[column].dropna().unique()) - {0, 1}
        assert not unknown, f"Dummy `{column}` has values other than 0 and 1: {unknown}"
    for column, (low, high) in COLUMNS_RANGE.items():
        assert tb[column].dropna().between(low, high).all(), f"`{column}` has values outside [{low}, {high}]."


def sanity_check_outputs(tb: Table) -> None:
    """Check the regional counts and the 10-year flags."""
    is_region = tb["country"].isin(REGIONS)
    assert set(tb.loc[is_region, "country"]) == set(REGIONS), "Some regions are missing from the output."
    n_countries = tb.loc[~is_region, "country"].nunique()
    for column in COLUMNS_TO_COUNT:
        counts = tb.loc[is_region, f"{column}_region"].dropna()
        assert counts.between(0, n_countries).all(), f"`{column}_region` counts fall outside [0, {n_countries}]."
        # World counts every country, so no region can count more than World in the same year.
        tb_world = tb[tb["country"] == "World"].set_index("year")[f"{column}_region"]
        tb_max = tb[is_region].groupby("year")[f"{column}_region"].max()
        assert (tb_max <= tb_world.reindex(tb_max.index)).all(), (
            f"A region counts more than World in `{column}_region`."
        )
    for column in ["census_10_years", "register_based_census_10_years"]:
        assert set(tb.loc[~is_region, column].unique()) <= {0, 1}, f"`{column}` has values other than 0 and 1."
