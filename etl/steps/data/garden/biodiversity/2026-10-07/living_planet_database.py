"""Keep the Living Planet Database populations in the 2026 Living Planet Report, with cleaned units and locations, and
add a long-term trend for each population. Common names and citations are cleaned, and the species photos,
descriptions and Red List categories are passed through."""

import numpy as np
import pandas as pd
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

# Columns taken from the cleaned file, and their names here. Units and location replace the database's.
CLEANED_COLUMNS = {
    "units": "units",
    "measure": "measure",
    "unote": "units_note",
    "loc": "location",
    "place": "place",
    "detail": "place_detail",
}

# The source's placeholder for a species without a common name, and for units it doesn't know.
NO_COMMON_NAME = "No common name"
UNKNOWN_UNITS = "Unknown"

# The source spells some species' common names several ways, differing only in capitals. Each species gets the spelling
# most of its populations use, except these, where that spelling is in Title Case; they get the source's
# sentence-case spelling instead, the style of almost all other names.
SENTENCE_CASE_NAMES = {
    "Neophema chrysogaster": "Orange-bellied parrot",
    "Tringa nebularia": "Common greenshank",
    "Limosa limosa": "Black-tailed godwit",
    "Thalassarche cauta": "Shy albatross",
    "Lasiorhinus krefftii": "Northern hairy-nosed wombat",
    "Numenius madagascariensis": "Far eastern curlew",
    "Sarcophilus harrisii": "Tasmanian devil",
    "Hypotaenidia sylvestris": "Lord Howe woodhen",
    "Arctocephalus tropicalis": "Subantarctic fur seal",
    "Dasyurus hallucatus": "Northern quoll",
    "Carollia perspicillata": "Seba's short-tailed bat",
    "Sturnira lilium": "Little yellow-shouldered bat",
}

# Citations: the source CSV is Windows-1252 and has "?" for every character Windows-1252 can't hold. Each pair restores
# one broken word, matched exactly. Words whose letter isn't certain are left as they are: "S. G?cel", the initials
# "K. ?." and "Jankowiak, ?.", and the citations in Cyrillic, which lost every letter.
# NOTE: If the source is fixed upstream, the pairs stop matching and `fix_citations` fails; then delete them.
HYPHENATED = [
    "Anker?Nilssen",
    "Birnie?Gauvin",
    "Black?backed",
    "Bolaños?Jiménez",
    "Bárcenas?García",
    "Coastal?Marine",
    "Fernández?Gil",
    "Korczak?Abshire",
    "Lobón?Cerviá",
    "Long?Term",
    "Monteiro?Filho",
    "Multi?faceted",
    "Santos?Cottin",
    "blue?sided",
    "citizen?science",
    "disease?driven",
    "high?elevation",
    "long?lived",
    "marine?protected",
    "mark?recapture",
    "motion?sensitive",
    "no?take",
    "north?central",
    "post?fire",
    "prescribed?fire",
    "run?of?river",
    "sex?related",
    "south?eastern",
    "white?nose",
    "white?tailed",
    "Climate?Induced",
    "Hurricane?associated",
    "Long?term",
    "Top?down",
]
CITATION_FIXES = [(word, word.replace("?", "-")) for word in HYPHENATED] + [
    ("climate change? and", "climate change- and"),  # "climate change‐ and infectious disease‐driven"
    ("1973?2003", "1973–2003"),
    ("after 20?years", "after 20 years"),
    ("?eld identi?cation", "field identification"),  # the "fi" ligature
    ("25 years?aec_2024 241.", "25 years?."),  # the title's own "?", then a stray file name
    ("recupera?ºes", "recuperações"),
    # Polish
    ("Bia?owie?a", "Białowieża"),
    ("Bialowie?a", "Bialowieża"),
    ("Bia?owieskiej", "Białowieskiej"),
    ("J?drzejewska", "Jędrzejewska"),
    ("J?odrzejewska", "Jędrzejewska"),  # Jędrzejewska et al. 1996, Mammal Review
    ("Gda?sk", "Gdańsk"),
    ("Brzezi?ski", "Brzeziński"),
    ("Goszczy?ski", "Goszczyński"),
    ("Krasi?ski", "Krasiński"),
    ("Krasi?ska", "Krasińska"),
    ("Lesi?ski", "Lesiński"),
    ("Skoczy?ska", "Skoczyńska"),
    ("Wuczy?ski", "Wuczyński"),
    ("Zieli?ski", "Zieliński"),
    ("Strza?kowska", "Strzałkowska"),
    ("W?grzyn", "Węgrzyn"),
    ("Wylega?a", "Wylegała"),
    ("Kr?kowski", "Krąkowski"),
    ("Mys?ajek", "Mysłajek"),
    ("?ciborski", "Ściborski"),
    ("?mihorski", "Żmihorski"),
    ("?ubrów", "Żubrów"),
    ("Mi?o?ników", "Miłośników"),
    ("Liczebno??", "Liczebność"),
    ("liczebno?ci", "liczebności"),
    ("g?si", "gęsi"),
    ("w?drówki", "wędrówki"),
    ("Materia?y", "Materiały"),
    ("Le?nej", "Leśnej"),
    ("Pó?nocnopodlaska", "Północnopodlaska"),
    # Turkish
    ("Y?lmaz", "Yılmaz"),
    ("Mu?la", "Muğla"),
    ("Ba?kale", "Başkale"),
    ("Kat?lm??", "Katılmış"),
    ("Onmu?", "Onmuş"),
    ("S?k?", "Sıkı"),
    ("Sar?gül", "Sarıgül"),
    ("?sfendiyaro?lu", "İsfendiyaroğlu"),
    ("Ça?layan", "Çağlayan"),
    ("A?ao?lu", "Ağaoğlu"),
    ("Gero?lu", "Geroğlu"),
    ("Karasüleymano?lu", "Karasüleymanoğlu"),
    ("Balk?z", "Balkız"),
    # Romanian, Slovenian, Slovak, Serbian, Czech, Lithuanian
    ("M?cin", "Măcin"),
    ("B?ncil?", "Băncilă"),
    ("Pa?ca", "Pașca"),
    ("Kon?no poro?ilo", "Končno poročilo"),
    ("Ridzo?", "Ridzoň"),
    ("s?ítania", "sčítania"),
    ("spolo?nos?", "spoločnosť"),
    ("Skori?", "Skorić"),
    ("gnež?enja", "gnežđenja"),
    ("Lu?an", "Lučan"),
    ("Bal?iauskas", "Balčiauskas"),
    ("Radovi?", "Radović"),
    ("Mandi?", "Mandić"),
    ("Trbojevi?", "Trbojević"),
    ("Simonovi?", "Simonović"),
    ("Miloševi?", "Milošević"),
    ("Baši?", "Bašić"),
    ("Marinkovi?", "Marinković"),
    ("Janá?", "Janáč"),
    ("?ervený", "Červený"),
    ("Grašyt?", "Grašytė"),
    ("?awicki", "Ławicki"),
    ("?zmir", "İzmir"),
    ("Uluda?", "Uludağ"),
    ("Mamirau?", "Mamirauá"),
    ("Survey of ?shes", "Survey of fishes"),  # the "fi" ligature
    ("A. ?C.", "A.-C."),  # Granjon, A.-C.
    # French spacing (a narrow no-break space) around guillemets and before a colon
    ("«?Outils", "« Outils"),
    ("mustélidés?»", "mustélidés »"),
    ("retour?:", "retour :"),
    ("eremita?:", "eremita:"),
]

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


def add_trends(tb_populations: Table, tb_values: Table) -> Table:
    """Add each population's log-linear trend, as average annual % change and total % change over its time span.

    The trend is the slope of an ordinary least-squares fit of ln(value) on year. Zeros can't be logged, so a
    series containing zeros has 1% of its mean non-zero value added to every value first, as in the Living Planet
    Index. A series with a single value, or with no non-zero values, has no trend.

    NOTE: The LPR 2026 Technical Supplement (section 4.5.3) only says "1% of the population mean". The LPI's own code
    (`CalcLPI.R` in the rlpi package, default `ZERO_REPLACE_FLAG = 1`) takes the mean of the non-zero values.
    """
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


def sanity_check_cleaned(tb_populations: Table, tb_cleaned: Table, tb_measures: Table) -> None:
    lpr = tb_populations.index[tb_populations["included_in_lpr2026"] == 1]
    assert set(tb_cleaned.index) == set(lpr), "The cleaned file doesn't cover exactly the populations in LPR2026."
    # The cleaned file must come from the same release: its raw units are the database's.
    raw_units = tb_populations.loc[tb_cleaned.index, "units"].astype(object).fillna("")
    assert (tb_cleaned["units_raw"].astype(str) == raw_units.astype(str)).all(), "Cleaned file is from another release."
    assert set(tb_cleaned["measure"]) <= set(tb_measures.index), "A measure in the cleaned file isn't described."
    assert tb_cleaned[["units", "measure", "loc", "place"]].notna().all().all(), "Cleaned file has missing fields."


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
    tb_populations = tb_populations.drop(columns=["units", "location", "replicate", "included_in_lpr2026"])
    tb_populations = tb_populations.join(tb_cleaned, how="inner")
    tb_values = tb_values[tb_values.index.get_level_values("id").isin(tb_populations.index)]
    return tb_populations, tb_values


def most_used_name(names: Table) -> str:
    """The common name most populations of a species use (the alphabetically first one, if tied)."""
    counts = names.value_counts()
    return min(counts[counts == counts.max()].index)


def clean_common_names(tb_populations: Table) -> Table:
    """Give each species one common name, and leave species without one with no name."""
    tb_populations["common_name"] = tb_populations["common_name"].replace(NO_COMMON_NAME, np.nan)
    names = tb_populations.dropna(subset=["common_name"]).groupby("binomial")["common_name"].agg(most_used_name)
    for binomial, name in SENTENCE_CASE_NAMES.items():
        assert names[binomial] != name and names[binomial].lower() == name.lower(), (
            f"{binomial}: the most used name is {names[binomial]!r}, not a Title Case spelling of {name!r}."
        )
    names.update(pd.Series(SENTENCE_CASE_NAMES))
    tb_populations["common_name"] = (
        tb_populations["binomial"].map(names).astype("string").copy_metadata(tb_populations["common_name"])
    )
    return tb_populations


def fix_citations(tb_populations: Table) -> Table:
    """Restore the characters the source's citations lost to "?"."""
    citations = tb_populations["citation"]
    for broken, fixed in CITATION_FIXES:
        has_broken = citations.str.contains(broken, regex=False)
        assert has_broken.any(), f"Citation fix no longer applies: {broken!r}."
        citations = citations.str.replace(broken, fixed, regex=False)
    tb_populations["citation"] = citations.copy_metadata(tb_populations["citation"])
    return tb_populations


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
    tb_populations["citation"] = tb_populations["citation"].str.strip().copy_metadata(tb_populations["citation"])
    tb_populations = fix_citations(tb_populations)

    # Keep the populations in LPR2026, with their cleaned units and locations.
    tb_populations, tb_values = keep_cleaned(tb_populations, tb_values, tb_cleaned)

    # Give each species one common name, and drop the source's placeholder for unknown units.
    tb_populations = clean_common_names(tb_populations)
    tb_populations["units"] = tb_populations["units"].replace(UNKNOWN_UNITS, np.nan)

    # Add each population's long-term trend.
    tb_populations = add_trends(tb_populations, tb_values)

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
