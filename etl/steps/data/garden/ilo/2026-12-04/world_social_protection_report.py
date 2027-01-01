"""Load the World Social Protection Report annexes and create a garden dataset on pensions and social protection spending."""

from owid.catalog import Table
from structlog import get_logger

from etl.helpers import PathFinder

# Initialize logger.
log = get_logger()

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Old-age protection indicators in Annex 5.3 (codes in the source file), and their new names.
# The share of older people receiving any old-age pension ("oa") is SDG indicator 1.3.1 for older people, which we
# already import from the UN SDG database, so it is left out.
PENSIONS_INDICATORS = {
    # Beneficiaries of a contributory old-age pension, as a share of people above the statutory retirement age.
    "oac": "share_receiving_contributory_pension",
    # Beneficiaries of a tax-financed (non-contributory) old-age pension, as a share of people above the statutory
    # retirement age.
    "oanc": "share_receiving_tax_financed_pension",
    # Active contributors to a pension scheme, as a share of the labor force aged 15 and older.
    "ac": "share_of_labor_force_contributing_to_pension",
    # Active contributors to a pension scheme, as a share of the working-age population aged 15 and older.
    "acwap": "share_of_working_age_population_contributing_to_pension",
}
PENSIONS_SEXES = {"Total": "Both sexes", "Men": "Men", "Women": "Women"}

# Social protection spending in Annex 6, as a share of GDP. The WHO's health spending, which Annex 6 adds to get the
# total including health, is left out as an indicator of its own.
EXPENDITURE_COLUMNS = {
    "social_protection_including_health": "spending_on_social_protection_including_health",
    "social_protection_excluding_health": "spending_on_social_protection_excluding_health",
    "children": "spending_on_social_protection_for_children",
    "working_age": "spending_on_social_protection_for_working_age_population",
    "old_age": "spending_on_social_protection_for_older_people",
}

# Year of the regional, income-group and world aggregates of Annex 6, which the file doesn't give. The report presents
# them as "2023 or latest available year" (Figure 3.11), and its text gives them for 2023.
# NOTE: Check the year of the aggregates in the new edition's report.
EXPENDITURE_AGGREGATES_YEAR = 2023

# ILO codes of aggregates ("X" and two digits; Kosovo's code, XKX, also starts with X).
AGGREGATE_CODE = r"X\d\d"

# Aggregates that the ILO publishes, named as in the ILOSTAT dataset.
ILO_AGGREGATES = {
    "World",
    "High-income countries",
    "Upper-middle-income countries",
    "Lower-middle-income countries",
    "Low-income countries",
    "Africa (ILO)",
    "Northern Africa (ILO)",
    "Sub-Saharan Africa (ILO)",
    "Americas (ILO)",
    "Latin America and the Caribbean (ILO)",
    "Northern America (ILO)",
    "Arab States (ILO)",
    "Asia and the Pacific (ILO)",
    "Eastern Asia (ILO)",
    "South-Eastern Asia and the Pacific (ILO)",
    "Southern Asia (ILO)",
    "Europe and Central Asia (ILO)",
    "Central and Western Asia (ILO)",
    "Eastern Europe (ILO)",
    "Northern, Southern and Western Europe (ILO)",
}

# Values the report gives in its text, to check that the parsing picks the right cells.
# NOTE: Update these anchors with the new edition's report.
ANCHORS = [
    # Share of the global labor force contributing to a pension scheme, 2023 (report, section 4.3.4, p. 173).
    ("pensions", "World", 2023, "Both sexes", "share_of_labor_force_contributing_to_pension", 58.5),
    # Global spending on social protection, excluding and including health, 2023 (report, section 3.4, p. 68).
    ("expenditure", "World", 2023, None, "spending_on_social_protection_excluding_health", 12.9),
    ("expenditure", "World", 2023, None, "spending_on_social_protection_including_health", 19.3),
]


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("world_social_protection_report")
    tb_pensions = ds_meadow.read("pensions")
    tb_expenditure = ds_meadow.read("expenditure")

    sanity_check_inputs(tb_pensions=tb_pensions, tb_expenditure=tb_expenditure)

    #
    # Process data.
    #
    # Keep the pension indicators that aren't SDG 1.3.1, and give them one column each.
    tb_pensions = tb_pensions[tb_pensions["indicator"].isin(PENSIONS_INDICATORS.keys())].reset_index(drop=True)
    tb_pensions["indicator"] = tb_pensions["indicator"].map(PENSIONS_INDICATORS)
    tb_pensions["sex"] = tb_pensions["sex"].map(PENSIONS_SEXES)
    tb_pensions = tb_pensions.pivot(index=["country", "year", "sex"], columns="indicator", values="value").reset_index()
    tb_pensions = tb_pensions[["country", "year", "sex"] + list(PENSIONS_INDICATORS.values())]

    # Give the spending aggregates their year.
    tb_expenditure = prepare_expenditure(tb_expenditure)

    # Harmonize country names.
    tb_pensions = paths.regions.harmonize_names(
        tb=tb_pensions, country_col="country", countries_file=paths.country_mapping_path
    )
    tb_expenditure = paths.regions.harmonize_names(
        tb=tb_expenditure, country_col="country", countries_file=paths.country_mapping_path
    )

    # Improve table format.
    tb_pensions = tb_pensions.format(["country", "year", "sex"], short_name="pensions")
    tb_expenditure = tb_expenditure.format(["country", "year"], short_name="expenditure")

    sanity_check_outputs(tb_pensions=tb_pensions, tb_expenditure=tb_expenditure)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb_pensions, tb_expenditure], default_metadata=ds_meadow.metadata)
    ds_garden.save()


def prepare_expenditure(tb: Table) -> Table:
    """Keep the spending indicators, give the aggregates their year, and drop totals that are only health spending."""
    tb = tb.copy()
    is_aggregate = tb["iso3"].str.fullmatch(AGGREGATE_CODE)
    assert tb.loc[is_aggregate, "year"].isna().all(), "Annex 6 now gives a year for the aggregates: use it."
    tb.loc[is_aggregate, "year"] = EXPENDITURE_AGGREGATES_YEAR

    # A few countries (Burundi, Malaysia and Syria) have no social protection spending, so their total "including
    # health" is just the WHO's health spending, and they have no year. Drop those rows.
    only_health = tb["social_protection_excluding_health"].isna()
    log.info(f"Dropping countries with health spending only: {sorted(tb.loc[only_health, 'country'])}")
    tb = tb[~only_health].reset_index(drop=True)
    assert tb["year"].notna().all(), "Some spending rows have no year."

    tb = tb[["country", "year"] + list(EXPENDITURE_COLUMNS.keys())].rename(columns=EXPENDITURE_COLUMNS)
    return tb


def sanity_check_inputs(tb_pensions: Table, tb_expenditure: Table) -> None:
    # The pensions table has the expected indicators and sexes.
    assert set(tb_pensions["indicator"]) == set(PENSIONS_INDICATORS) | {"oa"}, "Unexpected pension indicators."
    assert set(tb_pensions["sex"]) == set(PENSIONS_SEXES), "Unexpected sexes in the pensions table."

    # Coverage rates are shares of a population, so between 0 and 100.
    assert tb_pensions["value"].between(0, 100).all(), "Pension coverage outside 0-100%."

    # Aggregates are the 20 ILO aggregates, in both annexes.
    for name, tb in [("pensions", tb_pensions), ("expenditure", tb_expenditure)]:
        n_aggregates = tb.loc[tb["iso3"].str.fullmatch(AGGREGATE_CODE), "iso3"].nunique()
        assert n_aggregates == len(ILO_AGGREGATES), (
            f"Expected {len(ILO_AGGREGATES)} aggregates in {name}, found {n_aggregates}."
        )

    # One row per country and indicator in the pensions table, with a single year for each indicator.
    years = tb_pensions.groupby(["country", "indicator"], observed=True)["year"].nunique()
    assert (years == 1).all(), f"Several years for one country and indicator: {years[years > 1].index.tolist()}"

    # Spending including health is the spending excluding health plus the WHO's health spending.
    tb = tb_expenditure.dropna(
        subset=["social_protection_including_health", "social_protection_excluding_health", "health"]
    )
    diff = (tb["social_protection_including_health"] - tb["social_protection_excluding_health"] - tb["health"]).abs()
    # NOTE: Qatar's total including health (3.44) is 0.12 points of GDP above the sum of its parts (1.1 + 2.46).
    off = sorted(tb.loc[diff > 0.01, "country"])
    assert off == ["Qatar"], f"Spending including health doesn't add up for: {off}"

    # Spending is a share of GDP, and no country spends more than half its GDP on social protection.
    value_columns = list(EXPENDITURE_COLUMNS.keys()) + ["health"]
    assert (tb_expenditure[value_columns].min() >= 0).all(), "Negative spending."
    assert (tb_expenditure[value_columns].max() < 50).all(), "Spending above 50% of GDP."

    # The spending by age group doesn't always add up to the total, because of the sources and years (Annex 6, note 1).
    # Flag the largest gaps for review.
    tb = tb_expenditure.dropna(subset=["social_protection_excluding_health", "children", "working_age", "old_age"])
    gap = tb["children"] + tb["working_age"] + tb["old_age"] - tb["social_protection_excluding_health"]
    large = sorted(tb.loc[gap.abs() > 1, "country"])
    if large:
        log.warning(f"Spending by age group differs from the total by more than 1 point of GDP: {large}")


def sanity_check_outputs(tb_pensions: Table, tb_expenditure: Table) -> None:
    for name, tb in [("pensions", tb_pensions), ("expenditure", tb_expenditure)]:
        tb = tb.reset_index()
        # All the ILO aggregates made it through harmonization.
        missing = ILO_AGGREGATES - set(tb["country"])
        assert not missing, f"Aggregates missing in {name}: {missing}"
        # No column is empty.
        assert tb.columns[tb.isna().all()].empty, f"Empty columns in {name}."
        # Years are recent: the latest data is up to 2024, and spending goes back to 1994 for one country.
        assert tb["year"].between(1994, 2024).all(), f"Unexpected years in {name}."

    # Anchor values from the report's text.
    tables = {"pensions": tb_pensions.reset_index(), "expenditure": tb_expenditure.reset_index()}
    for table, country, year, sex, column, expected in ANCHORS:
        tb = tables[table]
        mask = (tb["country"] == country) & (tb["year"] == year)
        if sex is not None:
            mask &= tb["sex"] == sex
        values = tb.loc[mask, column]
        assert len(values) == 1, f"Expected one value for {country} {year} {column}."
        assert abs(values.iloc[0] - expected) < 0.05 + 1e-6, (
            f"{country} {year} {column}: {values.iloc[0]} vs {expected}."
        )
