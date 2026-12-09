"""Load a meadow dataset and create a garden dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Regions for which we compute population-weighted averages.
REGIONS = [
    "Africa",
    "Asia",
    "Europe",
    "North America",
    "Oceania",
    "South America",
    "European Union (27)",
    "Low-income countries",
    "Lower-middle-income countries",
    "Upper-middle-income countries",
    "High-income countries",
]

COLUMNS_EXPECTED = {
    "abr",
    "co2_prod",
    "coef_ineq",
    "country",
    "diff_hdi_phdi",
    "eys",
    "eys_f",
    "eys_m",
    "gdi",
    "gdi_group",
    "gii",
    "gii_rank",
    "gni_pc_f",
    "gni_pc_m",
    "gnipc",
    "hdi",
    "hdi_f",
    "hdi_m",
    "hdi_rank",
    "ihdi",
    "ineq_edu",
    "ineq_inc",
    "ineq_le",
    "le",
    "le_f",
    "le_m",
    "lfpr_f",
    "lfpr_m",
    "loss",
    "mf",
    "mmr",
    "mys",
    "mys_f",
    "mys_m",
    "phdi",
    "pop_total",
    "pr_f",
    "pr_m",
    "rankdiff_hdi_phdi",
    "se_f",
    "se_m",
    "year",
}

# Columns with dimension sex
COLUMNS_SEX = [
    "eys",
    "eys_f",
    "eys_m",
    "gni_pc",
    "gni_pc_f",
    "gni_pc_m",
    "hdi",
    "hdi_f",
    "hdi_m",
    "le",
    "le_f",
    "le_m",
    "lfpr_f",
    "lfpr_m",
    "mys",
    "mys_f",
    "mys_m",
    "pr_f",
    "pr_m",
    "se_f",
    "se_m",
]

# Composite indices, which UNDP aggregates by applying the index formula to averaged components.
COLUMNS_COMPOSITE_INDICES = ["hdi", "hdi_f", "hdi_m", "ihdi", "gdi", "gii", "phdi"]

DESCRIPTION_PROCESSING_AVERAGE = "We calculated averages over continents and income groups by taking the population-weighted average of the countries in each group. If less than 80% of countries in an area report data for a given year, we do not calculate the average for that area."
DESCRIPTION_PROCESSING_INDEX = "UNDP calculates its own World and regional values differently: it applies the index formula to population-weighted averages of the index components. So our averages for continents and income groups are not directly comparable with UNDP's World and regional values."
DESCRIPTION_PROCESSING_POPULATION = (
    "We calculated the population of continents and income groups by adding up the populations of their countries."
)


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("undp_hdr")

    # Read table from meadow dataset.
    tb = ds_meadow.read("undp_hdr")

    #
    # Process data.
    #
    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb)

    # Drop irrelevant columns
    tb = tb.drop(columns=["iso3", "hdicode", "region"])

    # Re-shape table to get (country, year) as index and variables as columns.
    tb = tb.melt(id_vars=["country"])
    tb[["variable", "year"]] = tb["variable"].str.extract(r"(.*)_(\d{4})")
    tb = tb.pivot(index=["country", "year"], columns="variable", values="value").reset_index()

    # Check columns are as expected
    assert set(tb.columns) == COLUMNS_EXPECTED, f"Columns in table are not as expected: {tb.columns}"
    sanity_check_inputs(tb)

    # Make Atkinson indices not percentages
    atkinson_cols = ["ineq_edu", "ineq_inc", "ineq_le", "coef_ineq"]
    for col in atkinson_cols:
        tb[col] /= 100

    # Set dtypes
    tb = tb.astype({"year": int})

    # Convert population data from millions
    tb["pop_total"] *= 1e6

    # Add regional aggregates (continents and income groups)
    cols_avg = ["country", "year", "gii_rank", "hdi_rank", "loss", "rankdiff_hdi_phdi", "gdi_group"]
    tb = region_avg(tb=tb, columns=cols_avg)

    # Minor columns rename
    tb = tb.rename(
        columns={
            "gnipc": "gni_pc",
        }
    )

    sanity_check_outputs(tb)

    # Table with dimension sex
    tb_sex = make_table_with_dimension_sex(tb, COLUMNS_SEX)
    tb_sex = tb_sex.format(["country", "year", "sex"], short_name="undp_hdr_sex")

    # Main table
    tb = tb.drop(columns=COLUMNS_SEX)
    tb = tb.format(["country", "year"])

    # Build tables list
    tables = [
        tb,
        tb_sex,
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


def region_avg(tb, columns):
    """Add population-weighted averages over continents and income groups, and population totals.

    For each indicator, the population-weighted sum is divided by the population of the countries that report that
    indicator, so countries without data don't pull the average down. Population itself is summed.
    """
    tb_cols = tb.columns
    # Columns to average: everything except keys, ranks and groups (passed in `columns`), and population.
    rel_cols = [col for col in tb.columns if col not in columns + ["pop_total"]]

    # Helper columns: indicator × population, and the population of the countries that report the indicator.
    aggregations = {"pop_total": "sum"}
    for col in rel_cols:
        tb[f"{col}_pop"] = tb[col] * tb["pop_total"]
        tb[f"{col}_pop_informed"] = tb["pop_total"].where(tb[col].notna())
        aggregations.update({col: "sum", f"{col}_pop": "sum", f"{col}_pop_informed": "sum"})

    tb = paths.regions.add_aggregates(
        tb,
        regions=REGIONS,
        aggregations=aggregations,
        frac_allowed_nans_per_year=0.2,
    )

    # Replace the summed indicators of the new aggregates with population-weighted averages.
    is_region = tb["country"].isin(REGIONS)
    for col in rel_cols:
        tb.loc[is_region, col] = tb.loc[is_region, f"{col}_pop"] / tb.loc[is_region, f"{col}_pop_informed"]
        tb[col].m.description_processing = DESCRIPTION_PROCESSING_AVERAGE
        # UNDP aggregates its composite indices differently, so say our regional values aren't comparable with theirs.
        if col in COLUMNS_COMPOSITE_INDICES:
            tb[col].m.description_processing += " " + DESCRIPTION_PROCESSING_INDEX
    tb["pop_total"].m.description_processing = DESCRIPTION_PROCESSING_POPULATION

    return tb[tb_cols]


def make_table_with_dimension_sex(tb, columns):
    # Copy columns
    tb_sex = tb[["country", "year"] + columns].copy()

    # Reshape
    tb_sex = tb_sex.melt(id_vars=["country", "year"])
    tb_sex["sex"] = tb_sex["variable"].apply(lambda x: "female" if "_f" in x else "male" if "_m" in x else "total")
    tb_sex["variable"] = tb_sex["variable"].str.replace(r"_f|_m", "", regex=True)
    tb_sex = tb_sex.pivot(index=["country", "year", "sex"], columns="variable", values="value").reset_index()

    # The reshape drops the processing notes set in `region_avg`: copy them back from the source columns.
    for col in tb_sex.columns:
        sources = [c for c in [col, f"{col}_f", f"{col}_m"] if c in columns]
        if sources:
            tb_sex[col].m.description_processing = tb[sources[0]].m.description_processing

    return tb_sex


def sanity_check_inputs(tb):
    """Check value ranges of the source data, before any processing."""
    # Indices on a 0-1 scale.
    for col in ["hdi", "hdi_f", "hdi_m", "ihdi", "phdi", "gii"]:
        assert tb[col].dropna().between(0, 1).all(), f"{col} has values outside [0, 1]."
    # Shares in percent (the Atkinson inequality measures are still in percent here).
    for col in [
        "pr_f",
        "pr_m",
        "se_f",
        "se_m",
        "lfpr_f",
        "lfpr_m",
        "ineq_edu",
        "ineq_inc",
        "ineq_le",
        "coef_ineq",
        "loss",
    ]:
        assert tb[col].dropna().between(0, 100).all(), f"{col} has values outside [0, 100]."
    # The GDI is a female-to-male ratio, which stays close to 1.
    assert tb["gdi"].dropna().between(0.3, 1.2).all(), "gdi has implausible values."
    # Non-negative levels.
    for col in [
        "le",
        "le_f",
        "le_m",
        "eys",
        "eys_f",
        "eys_m",
        "mys",
        "mys_f",
        "mys_m",
        "gnipc",
        "gni_pc_f",
        "gni_pc_m",
    ]:
        assert (tb[col].dropna() > 0).all(), f"{col} has non-positive values."
    for col in ["abr", "mmr", "co2_prod", "mf", "pop_total"]:
        assert (tb[col].dropna() >= 0).all(), f"{col} has negative values."
    # Population is given in millions: World should be around 8 billion people in the latest year.
    pop_world = tb.loc[(tb["country"] == "World") & (tb["year"] == tb["year"].max()), "pop_total"]
    assert len(pop_world) == 1 and 7_000 < pop_world.item() < 10_000, "World population is not in millions."


def sanity_check_outputs(tb):
    """Check the aggregates we computed."""
    # Population-weighted averages can't leave the range of the source values.
    for col in ["pr_f", "pr_m", "se_f", "se_m", "lfpr_f", "lfpr_m", "loss"]:
        assert tb[col].dropna().between(0, 100).all(), f"{col} has values outside [0, 100] after adding aggregates."
    for col in ["hdi", "hdi_f", "hdi_m", "ihdi", "phdi", "gii", "ineq_edu", "ineq_inc", "ineq_le", "coef_ineq"]:
        assert tb[col].dropna().between(0, 1).all(), f"{col} has values outside [0, 1] after adding aggregates."
    # The population of each aggregate should equal the sum of its members' populations.
    members = paths.regions.get_regions(REGIONS, only_subregions=True)
    tb_latest = tb[tb["year"] == tb["year"].max()].set_index("country")["pop_total"]
    for region in REGIONS:
        pop_members = tb_latest.reindex(members[region]).sum()
        assert abs(tb_latest[region] / pop_members - 1) < 0.01, f"Population of {region} doesn't match its members."
