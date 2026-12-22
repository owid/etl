"""Load a meadow dataset and create a garden dataset."""

import owid.catalog.processing as pr
from owid.catalog import Table, Variable

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Define conversions for columns.
TO_MILLION = 1e6

# A group total is kept in the latest year only if the members that have reported it gave at least this share of what all
# members gave the year before.
# NOTE: In the October 2026 release, the share is above 95% for the totals the OECD had published in full and at most 89%
# for the rest, so the result does not depend on the exact value. Check this again when a release is partial.
MIN_SHARE_OF_AID_REPORTED = 0.95

# Define region aggregates
REGIONS = [
    "Low-income countries",
    "Upper-middle-income countries",
    "Lower-middle-income countries",
    "High-income countries",
]

# Categories to keep, by the OECD's codes of measures (aid types) and flow types, with their labels in the OECD's former
# bulk files as comments.
# NOTE: The OECD renumbers the labels of its aid types from time to time (the October 2026 release moved OOF from II to
# III, and recoveries from I.A.9 to I.A.10, among others), but not their codes. The new names carry the numbers used
# before that release: keep them, since renaming them would change the indicators' short names.
CATEGORIES = {
    "dac1": {
        "aid_type": {
            # ODA, bilateral total
            "11015": {"new_name": "oda_bilateral"},
            # ODA, multilateral total
            "12000": {"new_name": "oda_multilateral"},
            # I.A. Bilateral Official Development Assistance by types of aid (1+2+3+4+5+6+7+8+9+10)
            "1015": {"new_name": "oda_bilateral_2"},
            # I.B. Multilateral Official Development Assistance (capital subscriptions are included with grants)
            "2000": {"new_name": "oda_multilateral_2"},
            # Official Development Assistance, grant equivalent measure
            "11010": {"new_name": "oda"},
            # TOTAL FLOWS % GNI
            "3": {"new_name": "flows_share_gni"},
            # TOTAL OFFICIAL AND PRIVATE FLOWS (I+II+III+IV+V)
            "5": {"new_name": "flows"},
            # I. Official Development Assistance (ODA) (I.A + I.B)
            "1010": {"new_name": "i_oda"},
            # III. Other Official Flows (OOF)
            "200": {"new_name": "ii_oof"},
            # IV. Officially Supported Export Credits
            "3000": {"new_name": "iii_officially_supported_export_credits"},
            # V. Private Flows at Market Terms
            "3300": {"new_name": "iv_private_flows_market_terms"},
            # VI. Net Private Grants (V.1 minus V.2)
            "415": {"new_name": "v_net_private_grants"},
            # I.A.1. Budget support
            "1100": {"new_name": "i_a_1_budget_support"},
            # I.A.2. Bilateral core contributions & pooled programmes & funds
            "1200": {"new_name": "i_a_2_bilateral_core_contributions_pooled_programmes_funds"},
            # I.A.3. Project-type interventions
            "1300": {"new_name": "i_a_3_project_type_interventions"},
            # I.A.4. Experts and other technical assistance
            "1400": {"new_name": "i_a_4_experts_other_technical_assistance"},
            # I.A.5. Scholarships and student costs in donor countries
            "1500": {"new_name": "i_a_5_scholarships_student_costs_donor_countries"},
            # I.A.6. Debt relief
            "1600": {"new_name": "i_a_6_debt_relief"},
            # I.A.7. Administrative costs not included elsewhere
            "1700": {"new_name": "i_a_7_administrative_costs_not_included_elsewhere"},
            # I.A.8. Other in-donor expenditures
            "1800": {"new_name": "i_a_8_other_in_donor_expenditures"},
            # I.A.8.1. Development awareness
            "1810": {"new_name": "i_a_8_1_development_awareness"},
            # I.A.8.2. Refugees in donor countries
            "1820": {"new_name": "i_a_8_2_refugees_in_donor_countries"},
            # I.A.8.2. Refugees in donor countries, of which: Support to refugees and asylum seekers in other provider countries
            "1826": {"new_name": "i_a_8_2_refugees_other_provider_countries"},
            # I.A.10. Recoveries on bilateral ODA grants / negative commitments
            "1900": {"new_name": "i_a_9_recoveries_bilateral_oda_grants_negative_commitments"},
            # I.A.11. Other loans repayments
            "1999": {"new_name": "i_a_10_other_loans_repayments"},
            # I.A.12. Private sector instruments
            "11030": {"new_name": "i_a_11_private_sector_instruments"},
            # I.A.13. Other ODA not assigned to the above categories (historical series)
            "99999": {"new_name": "i_a_12_other_oda_not_assigned_to_the_above_categories_historical_series"},
            # Population
            "4": {"new_name": "population"},
            # GNI
            "1": {"new_name": "gni"},
        },
        "fund_flows": {
            # Net Disbursements
            "1140": {"new_name": "net_disbursements"},
            # Grant equivalents
            "1160": {"new_name": "grant_equivalents"},
        },
    },
    "dac2a": {
        "aid_type": {
            # ODA: Total Net
            "206": {"new_name": "oda"},
            # ODA as % GNI (Recipient)
            "286": {"new_name": "oda_share_gni"},
            # Grants, Total
            "201": {"new_name": "grants"},
            # ODA Loans: Total Net
            "218": {"new_name": "loans"},
            # Capital Subscriptions - Deposits
            "210": {"new_name": "capital_subscriptions_deposits"},
            # Recoveries
            "219": {"new_name": "recoveries"},
            # Development Food Aid
            "213": {"new_name": "development_food_aid"},
            # Humanitarian Aid
            "216": {"new_name": "humanitarian_aid"},
            # Technical Cooperation
            "207": {"new_name": "technical_cooperation"},
        },
    },
    "dac5": {
        "aid_type": {
            # Total ODA
            "528": {"new_name": "oda_by_sector"},
        },
    },
}

# Define the in-donor ODA components that are summed into the `oda_indonor_*` aggregates (and, by
# subtraction from total ODA, into the `oda_overseas_*` ones).
INDONOR_SUBCOMPONENTS = [
    "i_a_5_scholarships_student_costs_donor_countries",
    "i_a_7_administrative_costs_not_included_elsewhere",
    "i_a_8_1_development_awareness",
    "i_a_8_2_refugees_in_donor_countries",
]

# Aid through private sector instruments, and the last year in which the OECD reported all of it in this category. From
# 2023, most of it is in "II. Private sector instruments (PSI)", which is not part of net ODA.
PRIVATE_SECTOR_INSTRUMENTS = [
    "i_a_11_private_sector_instruments_net_disbursements",
    "i_a_11_private_sector_instruments_grant_equivalents",
]
LAST_YEAR_PRIVATE_SECTOR_INSTRUMENTS = 2022

# First year of the data by sector. Before 1971, it only covers about half of the bilateral commitments in DAC1.
FIRST_YEAR_SECTORS = 1971

# Define indices for pivot tables.
INDICES = {
    "dac1": ["country", "year"],
    "dac2a": ["country", "year", "donor"],
    "dac5": ["country", "year", "sector"],
}

# Define type of donors to include from the recipient dataset.
DONORS_TOTALS = {
    "DAC countries": "DAC countries",
    "Non-DAC countries": "Non-DAC countries",
    "Multilateral organizations": "Multilateral organizations",
    "Private donors": "Private donors",
}

# Define official donors aggregation
OFFICIAL_DONORS = {"Official donors": "Official donors"}

# Define sectors to include from the DAC5 dataset, by the OECD's codes (with their labels in the former bulk files).
# Donor-years where DAC5 has total aid by sector but no humanitarian aid, from donors that give humanitarian aid in the years
# around them. These are reporting gaps, not zeros, so non-humanitarian aid is left empty there.
# NOTE: At each update, check that these years still lack humanitarian aid (the step fails if one has it) and look for new gaps.
HUMANITARIAN_AID_GAPS = [("Denmark", year) for year in [1992, 1993, *range(1995, 2002)]] + [
    ("United States", 1974),
    ("United States", 1977),
    ("United Arab Emirates", 2013),
    ("Multilateral organizations", 1983),
    ("Multilateral organizations", 1990),
]

SECTORS_DAC5 = {
    # I. Social Infrastructure & Services
    "100": "Social infrastructure and services",
    # II. Economic Infrastructure & Services
    "200": "Economic infrastructure and services",
    # III. Production Sectors
    "300": "Production sectors",
    # IV. Multi-Sector / Cross-Cutting
    "400": "Multi-sector / Cross-cutting",
    # V. Total Sector Allocable (I+II+III+IV)
    "450": "Total sector allocable",
    # VI. Commodity Aid / General Programme Assistance
    "500": "Commodity aid / General programme assistance",
    # VII. Action Relating to Debt
    "600": "Action relating to debt",
    # VIII. Humanitarian Aid
    "700": "Humanitarian aid",
    # IX. Unallocated / Unspecified
    "998": "Unallocated / Unspecified",
    # Total (V+VI+VII+VIII+IX)
    "1000": "Total",
    # I.1. Education
    "110": "Education",
    # I.2. Health
    "120": "Health",
    # I.3. Population Policies/Programmes & Reproductive Health
    "130": "Population policies/programmes and reproductive health",
    # I.4. Water Supply & Sanitation
    "140": "Water supply and sanitation",
    # I.5. Government & Civil Society
    "150": "Government and civil society",
    # I.5.a. Government & Civil Society-general
    "151": "Government and civil society (subcategory)",
    # I.5.b. Conflict, Peace & Security
    "152": "Conflict, peace and security",
    # I.6. Other Social Infrastructure & Services
    "160": "Other social infrastructure and services",
    # II.1. Transport & Storage
    "210": "Transport and storage",
    # II.2. Communications
    "220": "Communications",
    # II.3. Energy
    "230": "Energy",
    # II.4. Banking & Financial Services
    "240": "Banking and financial services",
    # II.5. Business & Other Services
    "250": "Business and other services",
    # III.1. Agriculture, Forestry, Fishing
    "310": "Agriculture, forestry, fishing",
    # III.2. Industry, Mining, Construction
    "320": "Industry, mining, construction",
    # III.3.a. Trade Policies & Regulations
    "331": "Trade policies and regulations",
    # III.3.b. Tourism
    "332": "Tourism",
    # IV.1. General Environment Protection
    "410": "General environment protection",
    # IV.2. Other Multisector
    "430": "Other multisector",
    # VI.1. General Budget Support
    "510": "General budget support",
    # VI.2. Development Food Assistance
    "520": "Development food assistance",
    # VI.3. Other Commodity Assistance
    "530": "Other commodity assistance",
    # VIII.1. Emergency Response
    "720": "Emergency response",
    # VIII.2. Reconstruction Relief & Rehabilitation
    "730": "Reconstruction relief and rehabilitation",
    # VIII.3. Disaster Prevention & Preparedness
    "740": "Disaster prevention and preparedness",
}


# Recipients whose aid is not assigned to a single country: aid to a region as a whole (e.g. "Africa, regional (OECD)"),
# or to a broader group (e.g. "Developing countries, unspecified (OECD)").
SUFFIXES_NOT_ASSIGNED = (", regional (OECD)", ", unspecified (OECD)")
# Regions whose total is the sum of their subregions and of the aid to the region as a whole (in the OECD's data).
REGIONS_WITH_PARTS = {
    "Africa (OECD)": ["North of Sahara (OECD)", "South of Sahara (OECD)", "Africa, regional (OECD)"],
}

# Entity names this step filters on, as they are after harmonization with the countries.json mapping.
# NOTE: At every update, check that these still match the mapping: a filter on a name that no longer exists matches
# nothing and the step runs without error. `sanity_check_entity_names` asserts that each of them is in the data.
ALL_RECIPIENTS = "All recipients"
MULTILATERAL_DONORS = "Multilateral organizations"
PRIVATE_DONORS = "Private donors"
EU_INSTITUTIONS = "EU institutions"
NON_DAC_COUNTRIES = "Non-DAC countries"
# As recipients, multilateral organizations get the same name as the donor group.
MULTILATERAL_RECIPIENTS = "Multilateral organizations"
# Groups of donors, whose totals are incomplete when some of their members have not reported.
DONOR_GROUPS = [
    "DAC countries",
    "DAC EU countries",
    "DAC EU countries and EU institutions",
    "G7 countries",
    NON_DAC_COUNTRIES,
    "Official donors",
    MULTILATERAL_DONORS,
    PRIVATE_DONORS,
]
G7_COUNTRIES = ["Canada", "France", "Germany", "Italy", "Japan", "United Kingdom", "United States"]


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("official_development_assistance")

    # Read tables from meadow dataset.
    # NOTE: safe_types=False keeps the label columns categorical. DAC2A alone has ~5M rows, so
    # converting them to strings is expensive, and the code below relies on the `.cat` accessor.
    tb_dac1 = ds_meadow.read("dac1", safe_types=False)
    tb_dac2a = ds_meadow.read("dac2a", safe_types=False)
    tb_dac5 = ds_meadow.read("dac5", safe_types=False)
    tb_donor_groups = ds_meadow.read("donor_groups")

    #
    # Process data.
    #
    sanity_check_inputs(tb_dac1=tb_dac1, tb_dac2a=tb_dac2a, tb_dac5=tb_dac5)

    tb_dac1 = paths.regions.harmonize_names(
        tb=tb_dac1,
        country_col="donor",
        warn_on_unused_countries=False,
        warn_on_unknown_excluded_countries=False,
    )
    # NOTE: The OECD's API files the Netherlands Antilles (1960-1999) under the code of Sint Maarten (SXM), with the same
    # values as the former bulk file. The countries.json maps it back to the Netherlands Antilles.
    tb_dac2a = paths.regions.harmonize_names(
        tb=tb_dac2a,
        country_col="recipient",
        warn_on_unused_countries=False,
        warn_on_unknown_excluded_countries=False,
    )
    tb_dac5 = paths.regions.harmonize_names(
        tb=tb_dac5,
        country_col="donor",
        warn_on_unused_countries=False,
        warn_on_unknown_excluded_countries=False,
    )

    # Harmonize names of donors in tb_dac2a
    tb_dac2a = paths.regions.harmonize_names(
        tb=tb_dac2a,
        country_col="donor",
        warn_on_unused_countries=False,
        warn_on_unknown_excluded_countries=False,
    )

    tb_dac1 = reformat_table_and_make_it_wide(
        tb=tb_dac1,
        short_name="dac1",
        columns_in_current_prices=["oda_share_gni", "flows_share_gni", "population"],
        recipient_or_donor="donor",
    )
    tb_dac2a = reformat_table_and_make_it_wide(
        tb=tb_dac2a,
        short_name="dac2a",
        columns_in_current_prices=["oda_share_gni"],
        recipient_or_donor="recipient",
    )
    tb_dac5 = reformat_table_and_make_it_wide(
        tb=tb_dac5,
        short_name="dac5",
        columns_in_current_prices=[],
        recipient_or_donor="donor",
    )

    sanity_check_entity_names(tb_dac1=tb_dac1, tb_dac2a=tb_dac2a)

    # Correct known errors in the source data.
    tb_dac1 = paths.apply_corrections(tb_dac1)

    # End the series on private sector instruments before the OECD moved most of them to another category.
    tb_dac1.loc[tb_dac1["year"] > LAST_YEAR_PRIVATE_SECTOR_INSTRUMENTS, PRIVATE_SECTOR_INSTRUMENTS] = None

    # Start the data by sector when it covers all bilateral aid.
    tb_dac5 = tb_dac5[tb_dac5["year"] >= FIRST_YEAR_SECTORS].reset_index(drop=True)

    # Remove the totals of donor groups in the latest year when important members have not reported yet.
    # In DAC1, multilateral organizations are only EU institutions, so their total is never incomplete.
    members_from_source = get_members_from_source(tb_donor_groups=tb_donor_groups)
    # Population and GNI are only used as denominators, and remove_ratios_with_incomplete_denominator already checks that
    # they cover the members that gave the aid (a member with neither aid nor population in the latest year leaves the
    # ratio consistent), so they are left out of this check.
    tb_dac1 = remove_incomplete_group_totals(
        tb=tb_dac1,
        donor_col="country",
        groups=[group for group in DONOR_GROUPS if group != MULTILATERAL_DONORS],
        indicators=[
            column
            for column in tb_dac1.columns
            if column not in ["country", "year", "population_net_disbursements", "gni_net_disbursements"]
        ],
        members_from_source=members_from_source,
    )
    tb_dac2a = remove_incomplete_group_totals(
        tb=tb_dac2a, donor_col="donor", groups=DONOR_GROUPS, members_from_source=members_from_source
    )
    tb_dac5 = remove_incomplete_group_totals(
        tb=tb_dac5, donor_col="country", groups=DONOR_GROUPS, members_from_source=members_from_source
    )

    tb_dac1 = create_indicators_per_capita(
        tb=tb_dac1, indicator_list=["i_oda_net_disbursements", "oda_grant_equivalents"]
    )

    tb_dac1 = create_indicators_as_share_of_gni(
        tb=tb_dac1, indicator_list=["i_oda_net_disbursements", "oda_grant_equivalents"]
    )

    # Remove redundant columns.
    tb_dac1 = tb_dac1.drop(
        columns=["oda_bilateral_2_grant_equivalents", "oda_multilateral_2_grant_equivalents", "i_oda_grant_equivalents"]
    )

    tb_dac1 = limit_grant_equivalents_from_2018_only(tb=tb_dac1)

    tb_dac1 = combine_net_and_grant_equivalents(tb=tb_dac1)

    tb_dac1 = add_oda_components_as_share_of_oda(tb=tb_dac1, subcomponent_list=INDONOR_SUBCOMPONENTS)

    tb = add_donor_data_from_recipient_dataset(tb_donor=tb_dac1, tb_recipient=tb_dac2a)

    tb = add_recipient_dataset(tb=tb, tb_recipient=tb_dac2a)

    tb = add_aid_by_sector_donor_dataset(tb=tb, tb_sector=tb_dac5)

    tb = create_indicators_per_capita_owid_population(
        tb=tb,
        indicator_list=[
            "oda_recipient",
            "grants_recipient",
            "loans_recipient",
            "technical_cooperation_recipient",
            "development_food_aid_recipient",
            "humanitarian_aid_recipient",
            "oda_by_sector",
        ],
    )

    # Replace inf values with None (can occur when dividing by zero or very small populations)
    tb = tb.replace([float("inf"), float("-inf")], None)

    sanity_check_outputs(tb=tb, subcomponent_list=INDONOR_SUBCOMPONENTS)
    sanity_check_multilateral_not_only_eu(tb=tb)
    names_not_assigned = sanity_check_not_assigned(tb=tb)

    tb = tb.format(["country", "year", "donor", "sector"], short_name=paths.short_name)
    tb_dac2a = tb_dac2a.format(["country", "year", "donor"])

    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the meadow dataset.
    ds_garden = paths.create_dataset(
        tables=[tb, tb_dac2a],
        check_variables_metadata=True,
        default_metadata=ds_meadow.metadata,
    )
    sanity_check_annotations(
        tb=ds_garden.read(paths.short_name, reset_index=False), names_not_assigned=names_not_assigned
    )

    # Save changes in the new garden dataset.
    ds_garden.save()


def reformat_table_and_make_it_wide(
    tb: Table, short_name: str, columns_in_current_prices: list[str], recipient_or_donor: str
) -> Table:
    """
    Filter the categories we want, reformat the category names, change units and make table wide.
    """
    tb = tb.copy()

    for column in CATEGORIES[short_name].keys():
        # Filter categories
        tb = tb[tb[column].isin(CATEGORIES[short_name][column].keys())].reset_index(drop=True)

        # Make columns string
        tb[column] = tb[column].astype("str")

        for category, config in CATEGORIES[short_name][column].items():
            # Rename categories
            tb.loc[tb[column] == category, column] = config["new_name"]

    # Drop missing values.
    tb = tb.dropna(subset=["value"]).reset_index(drop=True)

    # Keep constant prices (price base "Q"). Keep current prices ("V") only for columns_in_current_prices, and not
    # in national currency (unit "XDC").
    constant_prices = tb["price_base"] == "Q"
    current_prices = (tb["price_base"] == "V") & (tb["unit_measure"] != "XDC")
    tb = tb[constant_prices | (current_prices & tb["aid_type"].isin(columns_in_current_prices))].reset_index(drop=True)

    # Change units of constant prices, from millions.
    tb.loc[tb["price_base"] == "Q", "value"] = tb["value"] * TO_MILLION

    # Also change units if aid_type is population
    tb.loc[tb["aid_type"] == "population", "value"] = tb["value"] * TO_MILLION

    # Rename donor or recipient to country
    tb = tb.rename(columns={recipient_or_donor: "country"})

    # Make table wide
    tb = tb.pivot(
        index=INDICES[short_name],
        columns=CATEGORIES[short_name].keys(),
        values="value",
        join_column_levels_with="_",
    ).reset_index(drop=True)

    return tb


def remove_incomplete_group_totals(
    tb: Table,
    donor_col: str,
    groups: list[str],
    indicators: list[str] | None = None,
    members_from_source: dict[str, list[str]] | None = None,
) -> Table:
    """
    Remove the totals of `groups` in the latest year, for the indicators that important members have not reported yet.

    The OECD can publish a year when only some donors have reported, with group totals that add up just those donors: in
    October 2026, the 2025 total of "Non-DAC countries" lacked Saudi Arabia, which gave 31% of it in 2024. The income
    groups we add up have the same problem. Values of individual donors stay.
    """
    tb = tb.copy()

    all_indicators = [col for col in tb.columns if col not in ["country", "year", "donor", "sector"]]
    indicators = indicators or all_indicators

    latest_year = tb["year"].max()
    removed = {}
    for group in groups:
        is_total = (tb[donor_col] == group) & (tb["year"] == latest_year)
        published = [col for col in indicators if tb.loc[is_total, col].notna().any()]
        incomplete = _find_incomplete_indicators(
            tb=tb, donor_col=donor_col, indicators=published, group=group, members_from_source=members_from_source
        )
        if incomplete:
            removed[group] = incomplete
            tb.loc[is_total, incomplete] = None
            # Drop the rows that are now empty.
            tb = tb[~is_total | tb[all_indicators].notna().any(axis=1)].reset_index(drop=True)
    if removed:
        paths.log.info(f"Group totals removed in {latest_year}, as important members have not reported yet: {removed}")

    return tb


def _find_incomplete_indicators(
    tb: Table,
    donor_col: str,
    indicators: list[str],
    group: str | None = None,
    members_from_source: dict[str, list[str]] | None = None,
) -> list[str]:
    """
    Find the indicators that important members of a group have not reported in the latest year.

    A member is important when it gave a large part of the group's total the year before. The members of multilateral
    organizations and private donors come from the OECD's code list (`members_from_source`). Where we don't know the
    members of a group, or no group is given, we look at all individual donors.
    """
    latest_year = tb["year"].max()
    members = (members_from_source or {}).get(group or "") or _get_group_members(group)
    is_member = tb[donor_col].isin(members) if members else ~tb[donor_col].isin(DONOR_GROUPS + REGIONS)
    tb_before = tb[is_member & (tb["year"] == latest_year - 1)]
    tb_latest = tb[is_member & (tb["year"] == latest_year)]

    incomplete = []
    for indicator in indicators:
        # Use absolute values, since net aid can be negative.
        amounts = tb_before[indicator].abs()
        reported_again = tb_before[donor_col].isin(set(tb_latest.loc[tb_latest[indicator].notna(), donor_col]))
        if amounts[reported_again].sum() < MIN_SHARE_OF_AID_REPORTED * amounts.sum():
            incomplete.append(indicator)

    return incomplete


def get_members_from_source(tb_donor_groups: Table) -> dict[str, list[str]]:
    """Get the individual donors of multilateral organizations and of private donors, from the OECD's code list."""
    tb = tb_donor_groups.copy()
    for column in ["donor", "group"]:
        tb = paths.regions.harmonize_names(
            tb=tb, country_col=column, warn_on_unused_countries=False, warn_on_unknown_excluded_countries=False
        )
    members = {
        group: sorted(tb.loc[tb["group"] == group, "donor"].unique()) for group in [MULTILATERAL_DONORS, PRIVATE_DONORS]
    }
    for group, names in members.items():
        assert len(names) >= 10, f"Only {len(names)} members of {group} in the OECD's code list."
    assert not set(members[MULTILATERAL_DONORS]) & set(members[PRIVATE_DONORS]), (
        "A donor is both multilateral and private."
    )

    return members


def _get_group_members(group: str | None) -> list[str]:
    """Get the members of a group of donors, or an empty list if we don't know them."""
    if group == "G7 countries":
        return G7_COUNTRIES
    if group == "DAC EU countries":
        members_eu = paths.regions.get_region("European Union (27)")["members"]
        return [country for country in paths.regions.get_region("DAC countries")["members"] if country in members_eu]
    if group in ["DAC countries", NON_DAC_COUNTRIES] + REGIONS:
        return paths.regions.get_region(group)["members"]
    return []


def create_indicators_per_capita(tb: Table, indicator_list: list[str]) -> Table:
    """
    Create indicators per capita for ODA (flows and grant equivalent).
    This function uses the population data from the OECD Data Explorer.
    """

    for indicator in indicator_list:
        tb[f"{indicator}_per_capita"] = tb[indicator] / tb["population_net_disbursements"]
        tb = remove_ratios_with_incomplete_denominator(
            tb=tb, ratio=f"{indicator}_per_capita", numerator=indicator, denominator="population_net_disbursements"
        )

    # Drop population column
    tb = tb.drop(columns="population_net_disbursements")

    return tb


def remove_ratios_with_incomplete_denominator(tb: Table, ratio: str, numerator: str, denominator: str) -> Table:
    """
    Remove the ratio of a group of donors in the years when its population or GNI leaves out important members.

    The OECD adds up the aid of all members of a group, but only the population and GNI it has.
    NOTE: This affects non-DAC countries only: before 2021 for population, and before 2018 for GNI. At every update, check
    whether the OECD has filled these gaps.
    """
    for group in [group for group in DONOR_GROUPS if _get_group_members(group)]:
        tb_members = tb[tb["country"].isin(_get_group_members(group))]
        # Use absolute values, since net aid can be negative.
        amounts = tb_members[numerator].abs()
        total = amounts.groupby(tb_members["year"]).sum()
        covered = amounts.where(tb_members[denominator].notna()).groupby(tb_members["year"]).sum()
        years_incomplete = total.index[covered < MIN_SHARE_OF_AID_REPORTED * total]
        tb.loc[(tb["country"] == group) & tb["year"].isin(years_incomplete), ratio] = None

    return tb


def create_indicators_as_share_of_gni(tb: Table, indicator_list: list[str]) -> Table:
    """
    Create indicators as share of GNI for ODA (flows and grant equivalent).
    I do this because the official figures for net disbursements end in 2017 and the grant equivalents continue from 2018.
    We want both series as complete as possible.
    """

    for indicator in indicator_list:
        tb[f"{indicator}_share_gni"] = tb[indicator] / tb["gni_net_disbursements"] * 100
        tb = remove_ratios_with_incomplete_denominator(
            tb=tb, ratio=f"{indicator}_share_gni", numerator=indicator, denominator="gni_net_disbursements"
        )

    # Drop GNI column
    tb = tb.drop(columns="gni_net_disbursements")

    return tb


def add_donor_data_from_recipient_dataset(tb_donor: Table, tb_recipient: Table) -> Table:
    """
    There are additional donor entities in the recipient dataset that are not in the donor dataset.
    This function adds the missing donor data to the donor dataset.
    """

    tb_donor = tb_donor.copy()
    tb_recipient = tb_recipient.copy()

    # Select columns in tb_recipient
    tb_recipient = tb_recipient[
        ["country", "year", "donor", "oda", "grants", "loans", "capital_subscriptions_deposits", "recoveries"]
    ]

    # Select 'All Recipients, Total' in country column
    tb_recipient = tb_recipient[tb_recipient["country"] == ALL_RECIPIENTS].reset_index(drop=True)

    # Drop country
    tb_recipient = tb_recipient.drop(columns="country")

    # Rename donor to country
    tb_recipient = tb_recipient.rename(columns={"donor": "country"})

    # Create two tables, one with ODA and another with grants and loans
    tb_recipient_oda = tb_recipient[["country", "year", "oda"]].reset_index(drop=True).copy()
    tb_recipient_grants_loans = (
        tb_recipient[["country", "year", "grants", "loans", "capital_subscriptions_deposits", "recoveries"]]
        .reset_index(drop=True)
        .copy()
    )

    # Merge tables. I don't want to use entities not in the donors dataset for the grants and loans, so I use left join.
    tb = pr.merge(tb_donor, tb_recipient_grants_loans, on=["country", "year"], how="left")
    tb = pr.merge(tb, tb_recipient_oda, on=["country", "year"], how="outer")

    # Take the ODA of all multilateral organizations from DAC2a. In DAC1, "Multilaterals, Total" only includes EU
    # institutions, the only multilateral donor that reports to DAC1; the others report to the CRS, which feeds DAC2a.
    # Years without DAC2a data (e.g. the preliminary latest year) are left empty rather than showing only EU institutions.
    is_multilateral = tb["country"] == MULTILATERAL_DONORS
    tb.loc[is_multilateral, "i_oda_net_disbursements"] = tb.loc[is_multilateral, "oda"]

    # Leave the other DAC1 indicators empty for the group, so that it doesn't repeat EU institutions under a wider name.
    columns_only_dac1 = [col for col in tb_donor.columns if col not in ["country", "year", "i_oda_net_disbursements"]]
    multilateral_dac1, eu_institutions_dac1 = [
        tb_donor[tb_donor["country"] == name].set_index("year")[columns_only_dac1].dropna(how="all").sort_index()
        for name in (MULTILATERAL_DONORS, EU_INSTITUTIONS)
    ]
    assert multilateral_dac1.equals(eu_institutions_dac1), (
        "DAC1 has more multilateral organizations than EU institutions: check whether to show the group's DAC1 data."
    )
    tb.loc[is_multilateral, columns_only_dac1] = None
    sanity_check_multilateral_donors(tb=tb)

    # When i_oda_net_disbursements is missing, fill with oda
    tb["i_oda_net_disbursements_multilaterals_private_grants"] = tb["i_oda_net_disbursements"].fillna(tb["oda"])

    # Drop oda
    tb = tb.drop(columns="oda")

    return tb


def add_recipient_dataset(tb: Table, tb_recipient: Table) -> Table:
    """
    Add recipient data, combining these donor categories: 'DAC Countries, Total', 'Non-DAC Countries, Total', 'Multilaterals, Total', 'Private Donors, Total'
    """

    tb_recipient = tb_recipient.copy()

    # Assert if the donor categories are in the recipient dataset
    assert set(DONORS_TOTALS.keys()).issubset(set(tb_recipient["donor"].unique())), (
        f"There are missing donor categories in the recipient dataset: {set(DONORS_TOTALS) - set(tb_recipient['donor'].unique())}"
    )

    # Assert if the official donors aggregation is in the recipient dataset
    assert set(OFFICIAL_DONORS.keys()).issubset(set(tb_recipient["donor"].unique())), (
        f"The official donors aggregate set is not in the recipient dataset: {OFFICIAL_DONORS.keys()}"
    )

    # Rename donor categories set in DONORS_TOTALS and OFFICIAL_DONORS
    tb_recipient["donor"] = tb_recipient["donor"].cat.rename_categories(DONORS_TOTALS)
    tb_recipient["donor"] = tb_recipient["donor"].cat.rename_categories(OFFICIAL_DONORS)

    # Keep the donor categories and the official donors aggregation.
    # NOTE: Don't add up official and private donors. ODA is official aid by definition, and many recipients have no data on
    # private donors.
    tb_recipient = tb_recipient[
        tb_recipient["donor"].isin(list(DONORS_TOTALS.values()) + list(OFFICIAL_DONORS.values()))
    ].reset_index(drop=True)

    # Add the suffix _recipient to the indicators.
    tb_recipient = tb_recipient.rename(
        columns={col: f"{col}_recipient" for col in tb_recipient.columns if col not in ["country", "year", "donor"]}
    )

    # Create donor column for tb
    tb["donor"] = None

    # Merge tables
    tb = pr.merge(tb, tb_recipient, on=["country", "year", "donor"], how="outer")

    return tb


def create_indicators_per_capita_owid_population(tb: Table, indicator_list: list[str]) -> Table:
    """
    Create indicators per capita for the recipient indicators.
    The per capita values available in the OECD Data Explorer are in current prices, so we want to use the constant values.
    The dataset does not include population data for recipient countries, so I am using the OWID population dataset.
    """

    tb = tb.copy()

    # Define index columns
    index_columns = ["country", "year", "donor", "sector"]

    # Create a dictionary of the indicator_list indicators with sum aggregation
    indicator_aggregations = {f"{indicator}": "sum" for indicator in indicator_list}

    # Calculate aggregates for income groups
    tb = paths.regions.add_aggregates(
        tb=tb,
        index_columns=index_columns,
        regions=REGIONS,
        aggregations=indicator_aggregations,
        frac_allowed_nans_per_year=0.2,
        check_for_region_overlaps=False,
    )

    # Aid by sector comes from donors, so the totals of income groups can be incomplete too.
    tb = remove_incomplete_group_totals(
        tb=tb, donor_col="country", groups=DONOR_GROUPS + REGIONS, indicators=["oda_by_sector"]
    )

    tb = paths.regions.add_per_capita(
        tb=tb,
        index_columns=index_columns,
        columns=indicator_list,
        warn_on_missing_countries=False,
        only_informed_countries_in_regions=False,
        drop_population=True,
    )

    return tb


def add_aid_by_sector_donor_dataset(tb: Table, tb_sector: Table) -> Table:
    """
    Add sector data to the main dataset.
    This data comes from donor data in the DAC5 dataset.
    """

    tb_sector = tb_sector.copy()

    # Assert if the sectors are in the sector dataset
    assert set(SECTORS_DAC5.keys()).issubset(set(tb_sector["sector"].unique())), (
        f"There are missing sectors in the sector dataset: {set(SECTORS_DAC5) - set(tb_sector['sector'].unique())}"
    )

    # Filter categories
    tb_sector = tb_sector[tb_sector["sector"].isin(SECTORS_DAC5.keys())].reset_index(drop=True)

    # Rename sectors set in SECTORS_DAC5
    tb_sector["sector"] = tb_sector["sector"].cat.rename_categories(SECTORS_DAC5)

    # Create a new table with "Total", "Emergency response", "Reconstruction relief and rehabilitation"
    tb_sector_humanitarian_aid = (
        tb_sector[tb_sector["sector"].isin(["Total", "Humanitarian aid"])].reset_index(drop=True).copy()
    )

    # Make the table wide
    tb_sector_humanitarian_aid = tb_sector_humanitarian_aid.pivot(
        index=["country", "year"], columns="sector", values="oda_by_sector", join_column_levels_with="_"
    ).reset_index(drop=True)

    # Create the column "Non-humanitarian aid" as the difference between "Total" and "Humanitarian aid".
    # A donor that reports no humanitarian aid gave none (e.g. the IMF), so its non-humanitarian aid is its total, except in
    # the years of HUMANITARIAN_AID_GAPS, where the missing value is a reporting gap and the year stays empty.
    humanitarian_aid = tb_sector_humanitarian_aid["Humanitarian aid"].fillna(0)
    gap = [
        (country, year) in HUMANITARIAN_AID_GAPS
        for country, year in zip(tb_sector_humanitarian_aid["country"], tb_sector_humanitarian_aid["year"])
    ]
    assert tb_sector_humanitarian_aid.loc[gap, "Humanitarian aid"].isna().all(), (
        "A year in HUMANITARIAN_AID_GAPS now has humanitarian aid: remove it from the list."
    )
    humanitarian_aid[gap] = None
    tb_sector_humanitarian_aid["Non-humanitarian aid"] = tb_sector_humanitarian_aid["Total"] - humanitarian_aid

    # Make the table long again only using the columns "country", "year", "Emergency humanitarian aid" and "Non-emergency aid"
    tb_sector_humanitarian_aid = tb_sector_humanitarian_aid.melt(
        id_vars=["country", "year"],
        value_vars=["Non-humanitarian aid"],
        var_name="sector",
        value_name="oda_by_sector",
    )

    # Concatenate the sector tables
    tb_sector = pr.concat([tb_sector, tb_sector_humanitarian_aid], ignore_index=True)

    # Create an empty sector column in tb
    tb["sector"] = None

    # Merge tables
    tb = pr.merge(tb, tb_sector, on=["country", "year", "sector"], how="outer")

    return tb


def limit_grant_equivalents_from_2018_only(tb: Table) -> Table:
    """
    Limit grant equivalent indicators from year 2018 onwards.
    """

    tb = tb.copy()

    # Define grant equivalent indicators by looking at all the columns containing the word "grant_equivalents"
    grant_equivalent_indicators = [col for col in tb.columns if "grant_equivalents" in col]

    tb.loc[tb["year"] < 2018, grant_equivalent_indicators] = None

    return tb


def combine_net_and_grant_equivalents(tb: Table) -> Table:
    """
    Combine net disbursements and grant equivalent estimates into a single column.
    This is because the official figures consider net disbursements until 2017 and grant equivalents from 2018.
    """

    tb = tb.copy()

    # Start with grant equivalents
    tb["oda_official_estimate_share_gni"] = tb["oda_grant_equivalents_share_gni"]

    # Fill with net disbursements before 2018
    tb.loc[tb["year"] < 2018, "oda_official_estimate_share_gni"] = tb["i_oda_net_disbursements_share_gni"]

    return tb


def add_oda_components_as_share_of_oda(tb: Table, subcomponent_list: list[str]) -> Table:
    """
    Divide some of the ODA components by the total ODA to get the share of each component.
    Add also the total of these components, together with the difference (aid overseas).
    """

    for subcomponent in subcomponent_list:
        tb[f"{subcomponent}_net_disbursements_share_oda"] = (
            tb[f"{subcomponent}_net_disbursements"] / tb["i_oda_net_disbursements"] * 100
        )

        tb[f"{subcomponent}_grant_equivalents_share_oda"] = (
            tb[f"{subcomponent}_grant_equivalents"] / tb["oda_grant_equivalents"] * 100
        )

    # Also calculate the sum of these components.
    # NOTE: min_count=1 keeps the total undefined where the source reports none of the components,
    # instead of returning a spurious zero (which would also make the "overseas" remainder below
    # absorb the entire ODA total). Donors have only ever reported a subset of these categories -
    # scholarships appear from 2010 and refugees in donor countries from 1992 - so requiring all of
    # them would discard most of the series.
    for suffix in ["net_disbursements", "grant_equivalents"]:
        components = [f"{subcomponent}_{suffix}" for subcomponent in subcomponent_list]
        total = tb[components].sum(axis=1, min_count=1)

        # Leave the total undefined where the source has not published all the components yet, because summing the rest
        # would understate in-donor aid.
        is_incomplete = _find_incomplete_totals(tb=tb, components=components)
        if is_incomplete.any():
            paths.log.info(
                f"In-donor {suffix} aggregates are left undefined in {tb['year'].max()} for "
                f"{sorted(tb.loc[is_incomplete, 'country'].astype(str))}: they lack a component reported the year before."
            )
            total = total.where(~is_incomplete)

        tb[f"oda_indonor_{suffix}"] = total

    tb["oda_indonor_net_disbursements_share_oda"] = (
        tb["oda_indonor_net_disbursements"] / tb["i_oda_net_disbursements"] * 100
    )

    tb["oda_indonor_grant_equivalents_share_oda"] = (
        tb["oda_indonor_grant_equivalents"] / tb["oda_grant_equivalents"] * 100
    )

    # ... the difference between the total ODA and the sum of these components
    tb["oda_overseas_net_disbursements"] = tb["i_oda_net_disbursements"] - tb["oda_indonor_net_disbursements"]
    tb["oda_overseas_grant_equivalents"] = tb["oda_grant_equivalents"] - tb["oda_indonor_grant_equivalents"]

    # ... and the share of these components
    tb["oda_overseas_net_disbursements_share_oda"] = (
        tb["oda_overseas_net_disbursements"] / tb["i_oda_net_disbursements"] * 100
    )
    tb["oda_overseas_grant_equivalents_share_oda"] = (
        tb["oda_overseas_grant_equivalents"] / tb["oda_grant_equivalents"] * 100
    )

    return tb


def _find_incomplete_totals(tb: Table, components: list[str]) -> Variable:
    """
    Flag the donors whose in-donor components are incomplete in the latest year.

    When important donors have not reported a component yet, a donor that reported it the year before and not in the latest
    year is waiting for publication, rather than having nothing to report.
    """
    latest_year = tb["year"].max()
    pending = _find_incomplete_indicators(tb=tb, donor_col="country", indicators=components)

    is_incomplete = tb["year"] == -1
    for component in pending:
        reported_before = tb.loc[(tb["year"] == latest_year - 1) & tb[component].notna(), "country"]
        is_incomplete |= (tb["year"] == latest_year) & tb[component].isna() & tb["country"].isin(set(reported_before))

    return is_incomplete


def sanity_check_inputs(tb_dac1: Table, tb_dac2a: Table, tb_dac5: Table) -> None:
    """
    Check that every source code this step filters on is still present in the meadow tables.

    When a code is missing, the filter in `reformat_table_and_make_it_wide` silently drops those rows and the
    corresponding indicator disappears from the output without any error, so assert the codes up front instead.
    """
    tables = {"dac1": tb_dac1, "dac2a": tb_dac2a, "dac5": tb_dac5}

    for short_name, categories in CATEGORIES.items():
        tb = tables[short_name]
        for column, mapping in categories.items():
            observed = set(tb[column].dropna().unique())
            missing = set(mapping) - observed
            assert not missing, (
                f"Codes expected by CATEGORIES['{short_name}']['{column}'] are missing from the "
                f"source data: {sorted(missing)}. The OECD has most likely changed them; update the "
                f"mapping (and the matching indicator names in the .meta.yml) to the new codes."
            )


def sanity_check_entity_names(tb_dac1: Table, tb_dac2a: Table) -> None:
    """Check that every entity name this step filters on is in the data, after harmonization."""
    expected = [
        (tb_dac1, "country", [MULTILATERAL_DONORS, EU_INSTITUTIONS, NON_DAC_COUNTRIES]),
        (
            tb_dac2a,
            "country",
            [ALL_RECIPIENTS, MULTILATERAL_RECIPIENTS] + list(REGIONS_WITH_PARTS) + sum(REGIONS_WITH_PARTS.values(), []),
        ),
        (tb_dac2a, "donor", [EU_INSTITUTIONS] + DONOR_GROUPS),
    ]
    for tb, column, names in expected:
        missing = sorted(set(names) - set(tb[column].astype(str).unique()))
        assert not missing, (
            f"Entity names this step filters on are missing from the {column} column: {missing}. They were probably "
            "renamed in the countries.json mapping; update the constants at the top of this step."
        )


def sanity_check_multilateral_donors(tb: Table) -> None:
    """All multilateral organizations must give more ODA than EU institutions alone (which are one of them)."""
    tb_oda = tb[tb["country"].isin([MULTILATERAL_DONORS, EU_INSTITUTIONS])].pivot_table(
        index="year", columns="country", values="i_oda_net_disbursements", observed=True
    )
    both = tb_oda.dropna()
    assert len(both) > 0 and (both[MULTILATERAL_DONORS] > both[EU_INSTITUTIONS]).all(), (
        "ODA of all multilateral organizations is not above that of EU institutions in every year: the multilateral "
        "total is probably DAC1's again, which only includes EU institutions."
    )


def sanity_check_outputs(tb: Table, subcomponent_list: list[str]) -> None:
    """
    Check the combined output table before it is saved.
    """
    # No indicator should be entirely empty.
    empty_columns = sorted(tb.columns[tb.isna().all()])
    assert not empty_columns, f"These output columns are entirely empty: {empty_columns}"

    # In-donor and overseas ODA partition total ODA, so their shares must sit within 0-100%.
    for suffix in ["net_disbursements", "grant_equivalents"]:
        for prefix in ["oda_indonor", "oda_overseas"]:
            column = f"{prefix}_{suffix}_share_oda"
            values = tb[column].dropna()
            assert values.between(0, 100).all(), (
                f"{column} falls outside 0-100%: min={values.min()}, max={values.max()}."
            )

    # The in-donor totals are sums over `subcomponent_list`, so a row where the source reports none
    # of the components must stay undefined. Summing to zero there would also hand the whole ODA
    # total to the "overseas" remainder, which is derived by subtraction.
    for suffix in ["net_disbursements", "grant_equivalents"]:
        components = [f"{subcomponent}_{suffix}" for subcomponent in subcomponent_list]
        nothing_reported = tb[components].isna().all(axis=1)

        for prefix, total_column in [
            ("oda_indonor", f"oda_indonor_{suffix}"),
            ("oda_overseas", f"oda_overseas_{suffix}"),
        ]:
            offending = tb.loc[nothing_reported & tb[total_column].notna()]
            assert offending.empty, (
                f"{total_column} has a value on {len(offending)} row(s) where none of its components "
                f"is reported (e.g. {sorted(set(offending['year']))[:5]}). It must be null there, "
                f"otherwise unreported components are silently counted as zero."
            )

        # Donors with a component still to be published must not carry an aggregate either.
        offending = tb.loc[_find_incomplete_totals(tb=tb, components=components) & tb[f"oda_indonor_{suffix}"].notna()]
        assert offending.empty, (
            f"oda_indonor_{suffix} has a value in the latest year for {sorted(offending['country'].astype(str))}, which "
            f"lack a component they reported the year before."
        )

    # Every release publishes at least the total ODA of DAC countries for its latest year.
    latest = tb[(tb["country"] == "DAC countries") & (tb["year"] == tb["year"].max())]
    assert latest["i_oda_net_disbursements"].notna().any() and latest["oda_grant_equivalents"].notna().any(), (
        f"Total ODA of DAC countries is missing in {tb['year'].max()}."
    )

    # The latest year must not show the total of a group when important members have not reported it.
    tb_latest = tb[tb["year"] == tb["year"].max()]
    for indicators, groups in [
        (["oda_by_sector"], DONOR_GROUPS + REGIONS),
        (
            ["i_oda_net_disbursements", "oda_grant_equivalents", "i_a_3_project_type_interventions_net_disbursements"],
            ["DAC countries", "DAC EU countries", "G7 countries", NON_DAC_COUNTRIES],
        ),
    ]:
        for group in groups:
            for indicator in _find_incomplete_indicators(
                tb=tb, donor_col="country", indicators=indicators, group=group
            ):
                assert tb_latest.loc[tb_latest["country"] == group, indicator].isna().all(), (
                    f"The total of {group} is incomplete in the latest year for {indicator}."
                )


def sanity_check_not_assigned(tb: Table) -> list[str]:
    """Check the recipients whose aid is not assigned to a single country, and return their names.

    Their aid is already included in the totals of their regions, which the metadata tells readers.
    """
    recipients = set(tb.loc[tb["oda_recipient"].notna(), "country"])
    names_not_assigned = sorted(name for name in recipients if name.endswith(SUFFIXES_NOT_ASSIGNED))
    assert "Africa, regional (OECD)" in names_not_assigned, "Africa, regional is missing from the recipients."
    # Regional entities must not be named as whole regions.
    assert not {"Central Asia (OECD)", "South Asia (OECD)"} & recipients, (
        "A regional entity is named as a whole region."
    )

    # The total of a region includes the aid to the region as a whole.
    tb_oda = tb[tb["oda_recipient"].notna()].pivot_table(
        index=["donor", "year"], columns="country", values="oda_recipient", observed=True
    )
    for region, parts in REGIONS_WITH_PARTS.items():
        both = tb_oda[[region] + parts].dropna()
        difference = (both[parts].sum(axis=1) - both[region]).abs()
        assert len(both) > 0 and (difference <= 1e-3 * both[region].abs() + 1e5).all(), (
            f"{region} is not the sum of {parts}."
        )

    return names_not_assigned


def sanity_check_multilateral_not_only_eu(tb: Table) -> None:
    """No indicator by donor can show EU institutions under the name of all multilateral organizations."""
    tb_donors = tb[tb["donor"].isna() & tb["sector"].isna()]
    # Capital subscriptions come from DAC2a, which covers all multilateral organizations, but only EU institutions report them.
    not_checked = ["country", "year", "donor", "sector", "capital_subscriptions_deposits"]
    for column in tb.columns.difference(not_checked):
        multilateral, eu_institutions = [
            tb_donors[(tb_donors["country"] == name) & tb_donors[column].notna()].set_index("year")[column]
            for name in (MULTILATERAL_DONORS, EU_INSTITUTIONS)
        ]
        assert multilateral.empty or not multilateral.equals(eu_institutions), (
            f"{column} only includes EU institutions in {MULTILATERAL_DONORS}."
        )


def sanity_check_annotations(tb: Table, names_not_assigned: list[str]) -> None:
    """Check that the annotations in the metadata match the data."""
    # Every recipient whose aid is not assigned to a single country must have its annotation.
    annotated = tb["oda_recipient"].metadata.annotations[0].entities
    assert set(annotated) == set(names_not_assigned), (
        f"`annotations_recipients` in the .meta.yml does not match the recipients in the data: "
        f"{sorted(set(annotated) ^ set(names_not_assigned))}."
    )
