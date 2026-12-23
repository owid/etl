"""Combine the USPTO table of patent activity since 1790 with patent counts from PatentsView for the years after 2020."""

import pandas as pd
from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# Columns of the USPTO table.
APPLICATION_COLUMNS = [
    "utility__patent__applications__e__inventions",
    "design__patent_applications",
    "plant_patent__applications",
]
FOREIGN_COLUMN = "patent_grants__to_foreign_residents__a"
# Columns of patent grants in the USPTO table, and the PatentsView patent type that extends each of them.
GRANT_COLUMNS = {
    "utility_patents__e__inventions": "utility",
    "design_patents": "design",
    "plant_patents": "plant",
}

# Last year of the USPTO table, which the USPTO stopped updating before taking it offline.
LAST_YEAR_USPTO = 2020

# Years in which both sources overlap, used to check that they count patents the same way. PatentsView's 1976 counts
# of design and plant patents are incomplete (e.g. 298 design patents, against 4,564 in the USPTO table), so we
# compare from 1977 on.
OVERLAP_YEARS = range(1977, LAST_YEAR_USPTO + 1)
# Largest difference allowed between the two sources in any overlapping year: 0.5%, or 5 patents for the small counts
# of plant patents (the largest differences found are 0.1% for utility patents and 2 plant patents).
MAX_RELATIVE_DIFFERENCE = 0.005
MAX_ABSOLUTE_DIFFERENCE = 5

# First day of the last week of December: a year whose latest grant date is earlier is incomplete.
LAST_WEEK_START_DAY = 24


def run() -> None:
    # Load the meadow tables.
    ds_meadow = paths.load_dataset("us_patents")
    tb = ds_meadow.read("us_patents")
    tb_patentsview = ds_meadow.read("patentsview_granted_patents", safe_types=False)

    sanity_check_inputs(tb=tb, tb_patentsview=tb_patentsview)

    # In the USPTO table, design patents from 1836 to 1842 are marked "(b)": they are counted with utility patents.
    tb["design_patents"] = pr.to_numeric(
        tb["design_patents"].astype("string").replace({"(b)": None}), errors="raise"
    ).astype("Float64")

    # Count the patents PatentsView records as granted each year, by type. We leave out the patents that the USPTO
    # withdrew after announcing them, which makes the counts match the USPTO table.
    tb_counts = count_patentsview_grants(tb_patentsview=tb_patentsview)

    # PatentsView releases data every quarter, so its latest year can stop partway through: keep complete years only.
    tb_counts = drop_incomplete_last_year(tb_counts=tb_counts, tb_patentsview=tb_patentsview)

    sanity_check_overlap(tb=tb, tb_counts=tb_counts)

    # Extend the patent grants after the last year of the USPTO table with the PatentsView counts.
    tb_counts = tb_counts[tb_counts["year"] > LAST_YEAR_USPTO].reset_index(drop=True)
    tb = pr.concat([tb, tb_counts], ignore_index=True)

    sanity_check_outputs(tb=tb)

    # Improve table format.
    tb = tb.format(["country", "year"], short_name="us_patents")

    # Save the garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()


def count_patentsview_grants(tb_patentsview: Table) -> Table:
    """Count non-withdrawn utility, design, and plant patents granted in each calendar year."""
    tb = tb_patentsview[tb_patentsview["withdrawn"] == 0].reset_index(drop=True)
    tb["year"] = tb["patent_date"].astype("string").str[:4].astype(int)
    tb = tb[tb["patent_type"].isin(GRANT_COLUMNS.values())]
    tb_counts = tb.groupby(["year", "patent_type"], observed=True, as_index=False).agg(n_patents=("patent_id", "count"))
    tb_counts = tb_counts.pivot(index="year", columns="patent_type", values="n_patents", join_column_levels_with="_")
    tb_counts = tb_counts.rename(
        columns={patent_type: column for column, patent_type in GRANT_COLUMNS.items()}, errors="raise"
    )
    tb_counts["country"] = "United States"

    return tb_counts[["country", "year", *GRANT_COLUMNS]]


def drop_incomplete_last_year(tb_counts: Table, tb_patentsview: Table) -> Table:
    """Drop the latest year when the data doesn't reach its last week of December.

    The USPTO grants patents every Tuesday, so a complete year has a grant date on or after December 24.
    """
    last_date = pd.Timestamp(str(tb_patentsview["patent_date"].astype("string").max()))
    if (last_date.month, last_date.day) < (12, LAST_WEEK_START_DAY):
        paths.log.warning(
            f"PatentsView data ends on {last_date.date()}, so we drop the incomplete year {last_date.year}."
        )
        tb_counts = tb_counts[tb_counts["year"] < last_date.year].reset_index(drop=True)

    return tb_counts


def sanity_check_inputs(tb: Table, tb_patentsview: Table) -> None:
    expected_columns = {"country", "year", *APPLICATION_COLUMNS, *GRANT_COLUMNS, FOREIGN_COLUMN}
    assert set(tb.columns) == expected_columns, (
        f"Unexpected columns in the USPTO table: {set(tb.columns) ^ expected_columns}"
    )
    years = sorted(tb["year"])
    assert years == list(range(1790, LAST_YEAR_USPTO + 1)), "The USPTO table should have one row per year, 1790-2020."
    assert set(tb_patentsview["patent_type"].dropna()) >= set(GRANT_COLUMNS.values()), (
        "Patent types missing in PatentsView."
    )
    assert set(tb_patentsview["withdrawn"].dropna()) <= {0, 1}, "Unexpected values in PatentsView's withdrawn flag."
    assert tb_patentsview["patent_date"].notna().all(), "PatentsView patents without a grant date."
    assert not tb_patentsview["patent_id"].duplicated().any(), "Duplicate patent numbers in PatentsView."


def sanity_check_overlap(tb: Table, tb_counts: Table) -> None:
    """Check that the USPTO table and PatentsView agree in the years both cover."""
    tb_compare = pr.merge(tb, tb_counts, on=["country", "year"], how="inner", suffixes=("_uspto", "_patentsview"))
    tb_compare = tb_compare[tb_compare["year"].isin(OVERLAP_YEARS)]
    assert set(tb_compare["year"]) == set(OVERLAP_YEARS), "Some overlapping years are missing in one of the sources."
    for column in GRANT_COLUMNS:
        uspto = tb_compare[f"{column}_uspto"].astype(float)
        patentsview = tb_compare[f"{column}_patentsview"].astype(float)
        difference = (patentsview - uspto).abs()
        too_large = difference > (MAX_RELATIVE_DIFFERENCE * uspto).clip(lower=MAX_ABSOLUTE_DIFFERENCE)
        assert not too_large.any(), (
            f"{column}: PatentsView differs from the USPTO table by more than allowed in "
            f"{sorted(tb_compare.loc[too_large, 'year'])}."
        )


def sanity_check_outputs(tb: Table) -> None:
    years = sorted(tb["year"])
    assert years == list(range(1790, years[-1] + 1)), "Years should run without gaps or duplicates."
    assert years[-1] > LAST_YEAR_USPTO, "PatentsView should add years after 2020."
    numeric_columns = [*APPLICATION_COLUMNS, *GRANT_COLUMNS, FOREIGN_COLUMN]
    assert (tb[numeric_columns].fillna(0) >= 0).all().all(), "Negative patent counts."
    recent = tb[tb["year"] > LAST_YEAR_USPTO]
    assert recent[list(GRANT_COLUMNS)].notna().all().all(), "Missing patent grants after 2020."
    # Since 2000, the USPTO has granted between about 100,000 and 400,000 utility patents a year.
    assert recent["utility_patents__e__inventions"].between(1e5, 4e5).all(), "Implausible number of utility patents."
