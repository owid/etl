"""Keep the Living Planet Database populations in the 2026 Living Planet Report, with cleaned common names, units and
locations, cleaned and shortened citations, and each population's trend calculated with the Living Planet Index's
method, all from the cleaned file. The species photos, descriptions and Red List categories are passed through."""

import re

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

# Columns taken from the cleaned file, and their names here. They replace the database's units, location, common name
# and citation, which the file cleans: one common name per species, no placeholders for unknown names or units, and
# citations with restored characters, plus a shortened version of each.
CLEANED_COLUMNS = {
    "units": "units",
    "measure": "measure",
    "unote": "units_note",
    "loc": "location",
    "place": "place",
    "detail": "place_detail",
    "name": "common_name",
    "cite": "citation",
    "cite_short": "citation_short",
    "annual": "annual_change",
    "total": "total_change",
    "gam": "smoothed_trend",
}

# Fewest values for which the Living Planet Index fits a smoothed trend (a GAM); shorter series get a constant rate of
# change between their first and last values.
MIN_VALUES_FOR_SMOOTHED_TREND = 6

# Populations whose trap-day units the cleaned file turns into trap-nights.
# NOTE: When the cleaned file is updated, check whether it still does this, and update or drop the relabeling.
N_TRAP_DAYS_RELABELED = 32

# Values of the species photo table.
IMAGE_SOURCES = {"inaturalist", "commons"}
# Values of the species status table: IUCN Red List 3.1 categories, and where each one was found.
RED_LIST_CATEGORIES = {"EX", "EW", "CR", "EN", "VU", "NT", "LC", "DD"}
STATUS_SOURCES = {"wikipedia", "wikidata"}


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


def add_series_span(tb_populations: Table, tb_values: Table) -> Table:
    """Add each population's number of years with data, and its first and last year."""
    tb = tb_values.reset_index()
    tb_span = tb.groupby("id").agg(n_years=("year", "size"), first_year=("year", "min"), last_year=("year", "max"))
    for column in tb_span.columns:
        tb_span[column] = tb_span[column].copy_metadata(tb_values["value"])
    return tb_populations.join(tb_span, how="inner")


def normalize_units(text: str) -> str:
    """Units without control characters, runs of spaces or spaces inside brackets, to compare differently tidied
    versions of them."""
    text = re.sub(r"[\x00-\x1f]", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return re.sub(r"\(\s+", "(", re.sub(r"\s+\)", ")", text))


def sanity_check_cleaned(tb_populations: Table, tb_cleaned: Table, tb_measures: Table) -> None:
    lpr = tb_populations.index[tb_populations["included_in_lpr2026"] == 1]
    assert set(tb_cleaned.index) == set(lpr), "The cleaned file doesn't cover exactly the populations in LPR2026."
    # The cleaned file must come from the same release: its raw units are the database's, apart from tidied spacing
    # and stray control characters, and restored characters the database lost to "?".
    raw_units = tb_populations.loc[tb_cleaned.index, "units"].astype(object).fillna("").astype(str)
    same_units = tb_cleaned["units_raw"].astype(str).map(normalize_units) == raw_units.map(normalize_units)
    assert (same_units | raw_units.str.contains("?", regex=False)).all(), "Cleaned file is from another release."
    assert set(tb_cleaned["measure"]) <= set(tb_measures.index), "A measure in the cleaned file isn't described."
    # Units can be missing: the cleaned file leaves them empty where the source doesn't know them.
    assert tb_cleaned[["measure", "loc", "place", "cite", "cite_short"]].notna().all().all(), (
        "Cleaned file has missing fields."
    )


def keep_cleaned(tb_populations: Table, tb_values: Table, tb_cleaned: Table) -> tuple[Table, Table]:
    """Keep the populations in the cleaned file (those in LPR2026), with its units and locations."""
    # The cleaned file turns some of the source's trap-day units into trap-nights, but not others. Keep what the source
    # says: put back "trap-days" wherever the source's unit has days and no nights.
    raw_units = tb_cleaned["units_raw"].astype(str).str.lower()
    says_days = raw_units.str.contains("day") & ~raw_units.str.contains("night")
    to_days = says_days & tb_cleaned["units"].astype(str).str.contains("trap-nights")
    assert to_days.sum() == N_TRAP_DAYS_RELABELED, (
        f"Expected {N_TRAP_DAYS_RELABELED} trap-day units turned into trap-nights, found {to_days.sum()}."
    )
    tb_cleaned["units"] = tb_cleaned["units"].astype(str)
    tb_cleaned.loc[to_days, "units"] = tb_cleaned.loc[to_days, "units"].str.replace("trap-nights", "trap-days")
    tb_cleaned = tb_cleaned[list(CLEANED_COLUMNS)].rename(columns=CLEANED_COLUMNS)
    # Every population kept is in LPR2026 and none is a replicate, so these flags say nothing any more.
    tb_populations = tb_populations.drop(
        columns=["units", "location", "common_name", "citation", "replicate", "included_in_lpr2026"]
    )
    tb_populations = tb_populations.join(tb_cleaned, how="inner")
    tb_values = tb_values[tb_values.index.get_level_values("id").isin(tb_populations.index)]
    return tb_populations, tb_values


def sanity_check_species(tb_populations: Table, tb_images: Table, tb_descriptions: Table, tb_status: Table) -> None:
    binomials = set(tb_populations["binomial"])
    assert set(tb_images.index) <= binomials, "A species photo is for a species with no populations."
    assert set(tb_descriptions.index) <= binomials, "A species description is for a species with no populations."
    assert set(tb_images["source"]) <= IMAGE_SOURCES, "Unexpected photo sources."
    is_commons = tb_images["source"] == "commons"
    assert tb_images.loc[is_commons, "commons_file"].notna().all(), "A Wikimedia Commons photo has no file name."
    assert tb_images.loc[~is_commons, "commons_file"].isna().all(), "An iNaturalist photo has a Commons file name."
    assert tb_images.loc[~is_commons, "image_id"].str.isdigit().all(), "An iNaturalist photo ID isn't a number."
    assert not tb_images["license"].str.contains("nd").any(), "A photo has a no-derivatives license."
    assert tb_descriptions[["description", "wikipedia_title"]].notna().all().all(), "A description has missing fields."
    assert set(tb_status.index) <= binomials, "A Red List category is for a species with no populations."
    assert set(tb_status["category"]) <= RED_LIST_CATEGORIES, "Unexpected Red List categories."
    assert set(tb_status["source"]) <= STATUS_SOURCES, "Unexpected Red List category sources."
    years = tb_status["assessment_year"].dropna()
    assert years.between(1990, 2026).all(), "A Red List assessment year is out of range."


def sanity_check_outputs(tb_populations: Table, tb_values: Table, n_cleaned: int) -> None:
    n_with_values = tb_values.index.get_level_values("id").nunique()
    assert len(tb_populations) == n_with_values, "Populations and value series don't match one to one."
    assert len(tb_populations) == n_cleaned, "A population in the cleaned file has no values."
    assert tb_populations["country"].notna().all(), "A population has no country."
    # The producer requires two or more years per series, but a few public series have one.
    single = tb_populations["n_years"] == 1
    assert single.sum() < 20, f"Unexpectedly many populations with a single value: {single.sum()}."
    trends = tb_populations["annual_change"].dropna()
    assert (trends > -100).all(), "A trend is a decline of 100% or more per year, which the LPI method can't produce."
    assert np.isfinite(trends).all(), "A trend is infinite."
    has_trend = tb_populations["annual_change"].notna()
    all_zero = (tb_values["value"] == 0).groupby(level="id").all().reindex(tb_populations.index)
    assert (has_trend == ~(single | all_zero)).all(), (
        "Trends must be missing exactly for single-value or all-zero series."
    )
    assert (has_trend == tb_populations["total_change"].notna()).all(), (
        "Annual and total change cover different populations."
    )
    assert (has_trend == tb_populations["smoothed_trend"].notna()).all(), (
        "The smoothed-trend flag doesn't match the trends."
    )
    smoothed = tb_populations["smoothed_trend"] == 1
    too_short = smoothed & (tb_populations["n_years"] < MIN_VALUES_FOR_SMOOTHED_TREND)
    assert not too_short.any(), f"Smoothed trends for series with fewer than {MIN_VALUES_FOR_SMOOTHED_TREND} values."
    assert set(tb_populations["group"]) == set(GROUPS.values()) | {"Fishes"}, "Unexpected groups."
    names = tb_populations.groupby("binomial")["common_name"].nunique(dropna=False)
    assert (names == 1).all(), f"Species with several common names: {list(names[names > 1].index[:5])}."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("living_planet_database")
    tb_populations = ds_meadow.read("populations").set_index("id")
    tb_values = ds_meadow.read("population_values").set_index(["id", "year"])
    tb_cleaned = ds_meadow.read("cleaned_populations").set_index("id")
    tb_measures = ds_meadow.read("measures").set_index("measure")
    tb_images = ds_meadow.read("species_images").set_index("binomial")
    tb_descriptions = ds_meadow.read("species_descriptions").set_index("binomial")
    tb_status = ds_meadow.read("species_status").set_index("binomial")
    sanity_check_inputs(tb_populations, tb_values)
    sanity_check_cleaned(tb_populations, tb_cleaned, tb_measures)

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

    # Keep the populations in LPR2026, with their cleaned units and locations.
    tb_populations, tb_values = keep_cleaned(tb_populations, tb_values, tb_cleaned)

    # Add each population's number of years with data, and first and last year.
    tb_populations = add_series_span(tb_populations, tb_values)

    sanity_check_outputs(tb_populations, tb_values, len(tb_cleaned))
    sanity_check_species(tb_populations, tb_images, tb_descriptions, tb_status)

    # Improve tables format.
    tb_populations = tb_populations.reset_index().format(["id"], short_name="populations")
    tb_values = tb_values.reset_index().format(["id", "year"], short_name="population_values")
    tb_measures = tb_measures.reset_index().format(["measure"], short_name="measures")
    tb_images = tb_images.reset_index().format(["binomial"], short_name="species_images")
    tb_descriptions = tb_descriptions.reset_index().format(["binomial"], short_name="species_descriptions")
    tb_status = tb_status.reset_index().format(["binomial"], short_name="species_status")

    #
    # Save outputs.
    #
    # Don't repack: it stores values as 32-bit floats, which would round a value like 140693.9947 to 140694.
    ds_garden = paths.create_dataset(
        tables=[tb_populations, tb_values, tb_measures, tb_images, tb_descriptions, tb_status],
        default_metadata=ds_meadow.metadata,
        repack=False,
    )
    ds_garden.save()
