"""Clean the Living Planet Database and add a long-term trend for each monitored population."""

import numpy as np
from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Taxonomic classes grouped as in the Living Planet Report. Every other class is a fish
# (ray-finned fishes, sharks and rays, hagfishes, lampreys, lungfishes, coelacanths, chimaeras).
GROUPS = {
    "Mammalia": "Mammals",
    "Aves": "Birds",
    "Reptilia": "Reptiles",
    "Amphibia": "Amphibians",
}
FISH_CLASSES = {
    "Actinopteri",
    "Elasmobranchii",
    "Myxini",
    "Holocephali",
    "Petromyzonti",
    "Dipneusti",
    "Coelacanthi",
}

# Biome columns, one per system. Each population has a biome in (at most) the one matching its system.
BIOME_COLUMNS = ["t_biome", "fw_biome", "m_biome"]


def sanity_check_inputs(tb_populations: Table, tb_values: Table) -> None:
    assert tb_populations.index.is_unique, "Duplicate population IDs."
    assert set(tb_values.index.get_level_values("id")) <= set(tb_populations.index), "Values for unknown populations."
    assert (tb_values["value"] >= 0).all(), "Negative abundance values."
    assert set(tb_populations["class"]) == set(GROUPS) | FISH_CLASSES, "Unexpected taxonomic classes."
    for flag in ["replicate", "included_in_lpr2026", "native", "specific_location"]:
        assert set(tb_populations[flag]) <= {0, 1}, f"Flag {flag} has values other than 0 and 1."
    lpr = tb_populations[tb_populations["included_in_lpr2026"] == 1]
    assert (lpr["replicate"] == 0).all(), "A replicate is flagged as included in LPR2026."
    assert set(tb_populations["system"]) == {"Terrestrial", "Freshwater", "Marine"}, "Unexpected systems."
    assert (tb_populations[BIOME_COLUMNS].notna().sum(axis=1) <= 1).all(), "A population has more than one biome."


def add_trends(tb_populations: Table, tb_values: Table) -> Table:
    """Add each population's log-linear trend, as average annual % change and total % change over its time span.

    The trend is the slope of an ordinary least-squares fit of ln(value) on year. Zeros can't be logged, so a
    series containing zeros has 1% of its mean non-zero value added to every value first. A series with a single
    value, or with no non-zero values, has no trend.

    NOTE: This follows the dashboard's original prep script, not the LPI method. The LPI adds 1% of the mean of all
    values, zeros included (LPR 2026 Technical Supplement, section 4.5.3).
    """
    # TODO: Decide whether to switch the zero handling to the LPI's convention (1% of the mean of all values,
    #  zeros included). It affects 11,300 of 37,024 populations. If we switch, update `nonzero_mean` below and the
    #  `description_processing` of `annual_change` in the .meta.yml, which may then say the shift follows the LPI.
    tb = tb_values.reset_index()

    # Shift series that contain zeros.
    nonzero_mean = tb["value"].where(tb["value"] > 0).groupby(tb["id"]).transform("mean")
    has_zero = (tb["value"] == 0).groupby(tb["id"]).transform("any")
    tb["value_adjusted"] = tb["value"]
    tb.loc[has_zero, "value_adjusted"] = tb.loc[has_zero, "value"] + 0.01 * nonzero_mean[has_zero]

    # Least-squares slope per population: cov(year, ln value) / var(year).
    tb["log_value"] = np.log(tb["value_adjusted"])
    tb["year_centered"] = tb["year"] - tb.groupby("id")["year"].transform("mean")
    tb["log_centered"] = tb["log_value"] - tb.groupby("id")["log_value"].transform("mean")
    tb["xy"] = tb["year_centered"] * tb["log_centered"]
    tb["xx"] = tb["year_centered"] ** 2
    tb_fit = tb.groupby("id").agg(
        xy=("xy", "sum"),
        xx=("xx", "sum"),
        n_years=("year", "size"),
        first_year=("year", "min"),
        last_year=("year", "max"),
    )
    slope = tb_fit["xy"] / tb_fit["xx"]

    tb_fit["annual_change"] = (np.exp(slope) - 1) * 100
    tb_fit["total_change"] = (np.exp(slope * (tb_fit["last_year"] - tb_fit["first_year"])) - 1) * 100

    # No trend for series with a single value or with only zeros.
    all_zero = nonzero_mean.groupby(tb["id"]).first().isna()
    tb_fit.loc[all_zero | (tb_fit["n_years"] < 2), ["annual_change", "total_change"]] = np.nan

    tb_fit = tb_fit.drop(columns=["xy", "xx"])
    for column in tb_fit.columns:
        tb_fit[column] = tb_fit[column].copy_metadata(tb_values["value"])

    return tb_populations.join(tb_fit, how="inner")


def sanity_check_outputs(tb_populations: Table, tb_values: Table, n_input: int) -> None:
    n_with_values = tb_values.index.get_level_values("id").nunique()
    assert len(tb_populations) == n_with_values, "Populations and value series don't match one to one."
    assert n_input - len(tb_populations) < 50, "Unexpectedly many populations have no values."
    assert tb_populations["country"].notna().all(), "A population has no country."
    # The producer requires two or more years per series, but a few public series have one.
    single = tb_populations["n_years"] == 1
    assert single.sum() < 20, f"Unexpectedly many populations with a single value: {single.sum()}."
    trends = tb_populations["annual_change"].dropna()
    assert (trends > -100).all(), "A trend is a decline of 100% or more per year, which a log-linear fit can't produce."
    assert np.isfinite(trends).all(), "A trend is infinite."
    no_trend = tb_populations["annual_change"].isna() & ~single
    assert no_trend.sum() < 10, f"Unexpectedly many multi-year populations have no trend: {no_trend.sum()}."
    assert set(tb_populations["group"]) == set(GROUPS.values()) | {"Fishes"}, "Unexpected groups."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("living_planet_database")
    tb_populations = ds_meadow.read("populations").set_index("id")
    tb_values = ds_meadow.read("population_values").set_index(["id", "year"])
    sanity_check_inputs(tb_populations, tb_values)
    n_input = len(tb_populations)

    #
    # Process data.
    #
    # Harmonize country names.
    tb_populations = paths.regions.harmonize_names(
        tb_populations, country_col="country", countries_file=paths.country_mapping_path
    )

    # Group taxonomic classes as in the Living Planet Report.
    tb_populations["group"] = tb_populations["class"].astype(str).map(GROUPS).fillna("Fishes")
    tb_populations["group"] = tb_populations["group"].copy_metadata(tb_populations["class"])

    # Combine the three system-specific biome columns into one.
    tb_populations["biome"] = tb_populations["t_biome"].astype(object)
    for column in ["fw_biome", "m_biome"]:
        mask = tb_populations["biome"].isna()
        tb_populations.loc[mask, "biome"] = tb_populations.loc[mask, column].astype(object)
    tb_populations = tb_populations.drop(columns=BIOME_COLUMNS)

    # Scientific names use underscores between genus and species in the source.
    tb_populations["binomial"] = (
        tb_populations["binomial"].str.replace("_", " ").copy_metadata(tb_populations["binomial"])
    )
    tb_populations["citation"] = tb_populations["citation"].str.strip().copy_metadata(tb_populations["citation"])

    # Add each population's long-term trend; this also drops the populations with no values.
    tb_populations = add_trends(tb_populations, tb_values)

    sanity_check_outputs(tb_populations, tb_values, n_input)

    # Improve tables format.
    tb_populations = tb_populations.reset_index().format(["id"], short_name="populations")
    tb_values = tb_values.reset_index().format(["id", "year"], short_name="population_values")

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb_populations, tb_values], default_metadata=ds_meadow.metadata)
    ds_garden.save()
