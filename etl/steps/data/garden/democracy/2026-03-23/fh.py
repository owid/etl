"""Load a meadow dataset and create a garden dataset."""

import ast
from typing import cast

import pandas as pd
from owid.catalog import Dataset, Table
from owid.catalog.tables import concat

from etl.helpers import PathFinder
from etl.steps.data.garden.democracy.shared import (
    add_imputes,
    add_population_in_dummies,
    add_regions_and_global_aggregates,
    codes_to_categories,
    expand_observations,
    from_wide_to_long,
    make_table_with_dummies,
)

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)
PATH_IMPUTE = paths.directory / "fh.countries_impute.yml"
# Minimum dataset year expected
YEAR_MIN = 1972

# Regions. Territories have no additional members: the aggregates include countries only.
REGIONS = {
    "Africa": {},
    "Asia": {},
    "North America": {},
    "South America": {},
    "Europe": {},
    "Oceania": {},
}
# Scores with regional and world averages (simple and population-weighted).
COLUMNS_AVERAGES = ["total_score", "polrights_score", "civlibs_score"]
# Value of `country_flag` for countries (territories are 0).
FLAG_COUNTRY = 1


# Labels of categorical indicators, in order. They are stored as text, so the Swimlane chart can show them.
# NOTE: On each update, check in the source's codebook (or in this step, for codes we build) that every code still
#   means the category labeled here, and that no codes were added or removed. The recoding fails on a code with no
#   label, but not on a code whose meaning changed.
LABELS = {
    "regime": {
        0: "Not free",
        1: "Partly free",
        2: "Free",
    },
}
# Categories with no ranking, stored as plain categorical indicators.
LABELS_UNORDERED = {
    "electdem": {
        0: "No",
        1: "Yes",
    },
}


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("fh")
    ds_regions = paths.load_dataset("regions")
    ds_population = paths.load_dataset("population")

    # Read table from meadow dataset.
    tb_ratings = ds_meadow.read("fh_ratings")
    tb_scores = ds_meadow.read("fh_scores")

    #
    # Process data.
    #
    tb_ratings = paths.regions.harmonize_names(tb_ratings)
    tb_scores = paths.regions.harmonize_names(tb_scores)

    # Create indicator for electoral democracy
    tb_scores = add_electdem(tb_scores)

    # Merge
    tb = tb_ratings.merge(tb_scores, on=["country", "year"], how="outer")

    # Drop rows without values
    columns_excluded = ["country", "year", "country_flag"]
    tb = tb.dropna(subset=[col for col in tb.columns if col not in columns_excluded], how="all")

    # Impute values
    col_flag_imputed = "values_imputed"
    assert tb["year"].min() == YEAR_MIN, (
        f"Minimum year is not as expected (should be {YEAR_MIN}! Imputing might behave unexpectedly."
    )
    tb = add_imputes(tb=tb, path=PATH_IMPUTE, col_flag_imputed=col_flag_imputed)

    # The aggregates count countries only, as in Freedom House's own reporting (it counts territories separately).
    is_country = (tb["country_flag"] == FLAG_COUNTRY).fillna(False)
    sanity_check_country_flags(tb)

    # Get region data (territories are kept here only to count their people as "without data").
    tb_regions = tb.loc[~tb[col_flag_imputed]].drop(columns=[col_flag_imputed]).copy()
    tb_regions = get_region_aggregates(tb_regions, ds_regions, ds_population)

    # Clear variables before they are included
    # tb_regions.loc[tb_regions["year"] < 2005, "num_regime"] = pd.NA
    tb_regions.loc[tb_regions["year"] < 2005, "num_electdem"] = pd.NA
    tb_regions.loc[tb_regions["year"] < 2005, "pop_electdem"] = pd.NA
    tb_regions.loc[(tb_regions["year"] == 1981) | (tb_regions["year"] < 1972), "pop_regime"] = pd.NA
    # tb_regions.loc[(tb_regions["year"] == 1981) & (tb_regions["year"] < 1972), "pop_electdem"] = pd.NA

    # Get regional and world averages of the scores, from countries only (as in Freedom House's own reporting).
    tb_countries = tb.loc[~tb[col_flag_imputed] & is_country].copy()
    ## Freedom House's "Yugoslavia" in 2002 is Serbia and Montenegro, which has population estimates (Yugoslavia hasn't).
    tb_countries["country"] = tb_countries["country"].astype(str)
    tb_countries.loc[(tb_countries["country"] == "Yugoslavia") & (tb_countries["year"] > 1991), "country"] = (
        "Serbia and Montenegro"
    )
    tb_avg = get_region_averages(tb_countries, ds_regions)
    tb_avg_weighted = get_region_averages_population_weighted(tb_countries, ds_regions, ds_population)

    # Remove imputed flag
    tb = tb.drop(columns=[col_flag_imputed])

    # Add averages to the main table
    tb = concat([tb, tb_avg, tb_avg_weighted], ignore_index=True)

    # Store categorical indicators as text. Done after the regional aggregates, which use the numeric codes. The numeric
    # regime score is kept for the chart that compares the classifications of several sources.
    tb["regime_score"] = tb["regime"].copy()
    tb = codes_to_categories(tb, LABELS)
    tb = codes_to_categories(tb, LABELS_UNORDERED, ordered=False)

    # Table list
    tables = [
        tb.format(["country", "year"], short_name=paths.short_name),
        tb_regions.format(["country", "year", "category"], short_name=paths.short_name + "_regions"),
    ]

    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the meadow dataset.
    ds_garden = paths.create_dataset(
        tables=tables,
        check_variables_metadata=True,
        default_metadata=ds_meadow.metadata,
    )

    # Save changes in the new garden dataset.
    ds_garden.save()


def add_electdem(tb: Table) -> Table:
    """Add electoral democracy indicator."""
    mask = (tb["electprocess"] >= 7) & (tb["polrights_score"] >= 20) & (tb["civlibs_score"] >= 30)
    tb.loc[mask, "electdem"] = 1
    tb.loc[
        ~mask & (tb[["electprocess", "polrights_score", "civlibs_score"]].notna().all(axis=1)),
        "electdem",
    ] = 0

    tb["electdem"] = tb["electdem"].copy_metadata(tb["electprocess"])
    return tb


def get_region_aggregates(
    tb: Table,
    ds_regions: Dataset,
    ds_population: Dataset,
) -> Table:
    """Create table with region aggregates.

    Includes counts of countries and counts of people living in countries. Territories are left out of the counts of
    countries. Their people are counted as living in places without data, where our population data has estimates for
    them separately from countries (e.g. Hong Kong). Others (e.g. Tibet) are already part of a country's population.
    """
    tb_ = tb.copy()

    # Set INTs
    tb_ = tb_.astype(
        {
            "regime": "Int64",
            "electdem": "Int64",
        }
    )
    tb_ = cast(Table, tb_)

    # Define columns on which we will estimate (i) "number of countries" and (ii) "number of people living in ..."
    indicators = [
        {
            "name": "regime",
            "values_expected": {
                "0": "Not free",
                "1": "Partly free",
                "2": "Free",
            },
            # Every country has a regime classification (the people counts below set this to True again).
            "has_na": False,
        },
        {
            "name": "electdem",
            "values_expected": {
                "0": "Non-electoral democracy",
                "1": "Electoral democracy",
            },
            "has_na": True,
        },
    ]
    indicator_names = [indicator["name"] for indicator in indicators]

    # 1) numbers
    ## Make dummies
    tb_num = make_table_with_dummies(tb_.loc[tb_["country_flag"] == FLAG_COUNTRY], indicators)

    ## Count
    tb_num = add_regions_and_global_aggregates(tb_num, ds_regions, regions=REGIONS)
    tb_num = from_wide_to_long(tb_num)
    tb_num = tb_num.rename(columns=dict(zip(indicator_names, [f"num_{i}" for i in indicator_names])))
    ## Drop the "unknown" category: countries lack an electoral democracy classification only before 2005, which isn't
    ## shown (the regime classification has no unknown category).
    tb_num = tb_num.loc[tb_num["category"] != "-1"]

    # 2) Get people
    ## Territories count as places without data
    tb_.loc[tb_["country_flag"] != FLAG_COUNTRY, ["regime", "electdem"]] = pd.NA
    ## Get missing years (not to miss anyone!) -- Note that this can lead to country overlaps (e.g. USSR and Latvia)
    tb_pop = expand_observations_without_duplicates(tb_)
    print(f"{tb_.shape} -> {tb_pop.shape}")

    ## Make dummies
    for ind in indicators:
        ind["has_na"] = True
    tb_pop = make_table_with_dummies(tb_pop, indicators)

    # Replace USSR -> current states
    tb_pop = replace_ussr(tb_pop, ds_regions)

    ## Counts
    tb_pop = add_population_in_dummies(tb_pop, ds_population)
    tb_pop = add_regions_and_global_aggregates(tb_pop, ds_regions, regions=REGIONS)
    tb_pop = from_wide_to_long(tb_pop)
    tb_pop = tb_pop.rename(columns=dict(zip(indicator_names, [f"pop_{i}" for i in indicator_names])))

    # 3) Merge
    tb_regions = tb_num.merge(tb_pop, on=["country", "year", "category"], how="outer")

    return tb_regions


def sanity_check_country_flags(tb: Table) -> None:
    """Check that every entity with data is flagged as a country or a territory, so none is dropped by mistake.

    An entity without a flag is usually a second spelling in one of the source files, missing from fh.countries.json.
    """
    unflagged = set(tb.loc[tb["country_flag"].isna(), "country"].astype(str))
    assert not unflagged, f"Entities without a country/territory flag (add their spelling to the mapping): {unflagged}"


def get_region_averages(tb: Table, ds_regions: Dataset) -> Table:
    """Simple averages of the scores, where each country counts the same (e.g. Luxembourg = Germany)."""
    tb_ = tb.loc[:, ["country", "year"] + COLUMNS_AVERAGES]
    tb_ = tb_.dropna(subset=COLUMNS_AVERAGES, how="all")

    tb_avg = add_regions_and_global_aggregates(
        tb=tb_,
        ds_regions=ds_regions,
        regions=REGIONS,
        aggregations={col: "mean" for col in COLUMNS_AVERAGES},  # ty: ignore
        aggregations_world={col: "mean" for col in COLUMNS_AVERAGES},  # ty: ignore
    )
    sanity_check_averages(tb_avg)
    return tb_avg


def get_region_averages_population_weighted(tb: Table, ds_regions: Dataset, ds_population: Dataset) -> Table:
    """Population-weighted averages of the scores, where each country counts by its population.

    For each score, the sum of score × population is divided by the population of the region's countries with that
    score. Example: Asia's average is pulled towards the scores of China and India.
    """
    tb_ = tb.loc[:, ["country", "year"] + COLUMNS_AVERAGES]
    tb_ = tb_.dropna(subset=COLUMNS_AVERAGES, how="all")

    # Add a 0/1 column per score marking countries with that score, so that they become each country's population
    # with data. A country without a score then adds neither to the numerator nor to the denominator.
    columns_weights = {col: f"{col}__population" for col in COLUMNS_AVERAGES}
    for col, col_weight in columns_weights.items():
        tb_[col_weight] = tb_[col].notna().astype(int)
        tb_[col_weight] = tb_[col_weight].copy_metadata(tb_[col])

    # Multiply scores and 0/1 columns by population. This drops rows without population estimates, so check none is.
    num_rows = len(tb_)
    tb_ = add_population_in_dummies(tb_, ds_population)
    assert len(tb_) == num_rows, "Some country-years with scores have no population estimate."

    # Sum both over regions and the world
    columns = COLUMNS_AVERAGES + list(columns_weights.values())
    tb_ = add_regions_and_global_aggregates(
        tb=tb_,
        ds_regions=ds_regions,
        regions=REGIONS,
        aggregations={col: "sum" for col in columns},  # ty: ignore
        min_num_values_per_year=1,
    )

    # Divide by the population with data
    for col, col_weight in columns_weights.items():
        population_with_data = tb_[col_weight].astype("float64")
        tb_[col] = tb_[col] / population_with_data.where(population_with_data > 0)
    tb_ = tb_.drop(columns=list(columns_weights.values()))
    sanity_check_averages(tb_)

    tb_["country"] = tb_["country"] + " (population-weighted)"
    return tb_


def sanity_check_averages(tb: Table) -> None:
    """Check that the averages cover every region and year with data, and stay within the scores' ranges."""
    regions_expected = set(REGIONS) | {"World"}
    assert set(tb["country"]) == regions_expected, f"Unexpected regions: {set(tb['country']) ^ regions_expected}"
    assert not tb.duplicated(subset=["country", "year"]).any(), "Duplicate region-year rows in the averages."
    # Every region has an average for every year with data
    for col in COLUMNS_AVERAGES:
        num_regions = tb.dropna(subset=[col]).groupby("year").size()
        assert (num_regions == len(regions_expected)).all(), f"Some regions lack an average of {col} in some years."
    # Ranges of the scores (as in Freedom House's methodology, the political rights score can go below 0).
    ranges = {"total_score": (-4, 100), "polrights_score": (-4, 40), "civlibs_score": (0, 60)}
    for col, (low, high) in ranges.items():
        assert tb[col].dropna().between(low, high).all(), f"Averages of {col} outside [{low}, {high}]."


def expand_observations_without_duplicates(tb: Table) -> Table:
    """Expand observations."""
    tb_exp = expand_observations(tb)
    tb_exp = tb_exp.loc[
        ~(
            # YUGOSLAVIA
            (
                # Keep but replace 1991-2002 with "Serbia and Montenegro"
                (tb_exp["country"] == "Yugoslavia") & (tb_exp["year"] > 2002)
            )
            | ((tb_exp["country"] == "Slovenia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Croatia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "North Macedonia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Bosnia and Herzegovina") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Kosovo") & (tb_exp["year"] <= 1992))
            # Serbia and Montenegro
            | ((tb_exp["country"] == "Serbia and Montenegro") & ((tb_exp["year"] > 2005) | (tb_exp["year"] < 2003)))
            | ((tb_exp["country"] == "Serbia") & (tb_exp["year"] <= 2005))
            | ((tb_exp["country"] == "Montenegro") & (tb_exp["year"] <= 2005))
            # YEMEN
            | ((tb_exp["country"] == "Yemen Arab Republic") & ((tb_exp["year"] > 1989) | (tb_exp["year"] < 1940)))
            | ((tb_exp["country"] == "Yemen People's Republic") & ((tb_exp["year"] > 1989) | (tb_exp["year"] < 1940)))
            | ((tb_exp["country"] == "Yemen") & ((tb_exp["year"] >= 1940) & (tb_exp["year"] <= 1989)))
            # GERMANY
            | ((tb_exp["country"] == "West Germany") & ((tb_exp["year"] > 1989) | (tb_exp["year"] < 1945)))
            | ((tb_exp["country"] == "East Germany") & ((tb_exp["year"] > 1989) | (tb_exp["year"] < 1945)))
            | ((tb_exp["country"] == "Germany") & (tb_exp["year"] >= 1945) & (tb_exp["year"] <= 1989))
            # USSR
            | ((tb_exp["country"] == "USSR") & (tb_exp["year"] > 1990))
            | ((tb_exp["country"] == "Uzbekistan") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Kazakhstan") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Turkmenistan") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Kyrgyzstan") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Tajikistan") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Russia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Ukraine") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Belarus") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Moldova") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Latvia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Lithuania") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Estonia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Armenia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Georgia") & (tb_exp["year"] <= 1990))
            | ((tb_exp["country"] == "Azerbaijan") & (tb_exp["year"] <= 1990))
            # CZECHOSLOVAKIA
            | ((tb_exp["country"] == "Czechoslovakia") & (tb_exp["year"] > 1992))
            | ((tb_exp["country"] == "Czechia") & (tb_exp["year"] <= 1992))
            | ((tb_exp["country"] == "Slovakia") & (tb_exp["year"] <= 1992))
        ),
    ]

    # Fix Serbia
    tb_exp.loc[
        (tb_exp["country"] == "Yugoslavia") & (tb_exp["year"] < 2003) & (tb_exp["year"] > 1990),
        "country",
    ] = "Serbia and Montenegro"

    return tb_exp


def replace_ussr(tb: Table, ds_regions: Dataset) -> Table:
    tb_regions = ds_regions["regions"]
    codes = tb_regions.loc["OWID_USS", "successors"]
    successors = set(tb_regions.loc[ast.literal_eval(codes), "name"])

    # Create new rows
    tb_succ = []
    for successor in successors:
        # Copy USSR data
        tb_ = tb.loc[(tb["country"] == "USSR")].copy()
        # Replace country name
        tb_["country"] = successor
        # Append
        tb_succ.append(tb_)
    tb_succ = concat(tb_succ, ignore_index=True)

    # Concatenate tables
    tb = concat([tb, tb_succ], ignore_index=True).sort_values(["country", "year"])

    # Remove USSR
    tb = tb.loc[~(tb["country"] == "USSR")]
    return tb
