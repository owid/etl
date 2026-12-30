"""Load a meadow dataset and create a garden dataset."""

import owid.catalog.processing as pr
from owid.catalog import Table
from owid.datautils.dataframes import map_series

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Sector mapping.
# Define the name of the domestic aviation subsector (which will need to be handled separately).
SUBSECTOR_INTERNATIONAL_AVIATION = "1A3ai_International-aviation"
SUBSECTOR_INTERNATIONAL_SHIPPING = "1A3di_International-shipping"
SUBSECTOR_DOMESTIC_AVIATION = "1A3aii_Domestic-aviation"
SUBSECTOR_OIL_TANKER_LOADING = "1A3di_Oil_Tanker_Loading"

# This mapping can be found in Table S1 (page 12) of their version comparison document:
# https://github.com/JGCRI/CEDS/blob/master/documentation/Version_comparison_figures_v_2025_03_18_vs_v_2024_07_08.pdf
SECTOR_MAPPING = {
    # Sector originally called "Agriculture (AGR)".
    "Agriculture": [
        "3B_Manure-management",
        "3D_Rice-Cultivation",
        "3D_Soil-emissions",
        "3E_Enteric-fermentation",
        "3I_Agriculture-other",
        # NOTE: The following subsectors 7BC and 1A4c were found in the data, but not in the mapping. I found this other document:
        # https://essd.copernicus.org/preprints/essd-2023-306/essd-2023-306-supplement.pdf
        # which places these subsectors under "Agriculture soils".
        # Regarding 7BC, I understand that, despite originating from non-agricultural Nitrogen sources, these emissions are closely linked to the broader nitrogen cycle, which is heavily influenced by agricultural activities.
        "7BC_Indirect-N2O-non-agricultural-N",
        # Regarding 1A4C, I understand that "Agriculture" is mostly about emissions from biological processes, whereas 1A4C is about energy processes in farming, forestry and fishing. However, 1A4C is still more closely related to agriculture than energy or any other sector.
        # Another option would be to create a separate sector for "Farming, forestry and fishing", but I think that would not be very useful.
        "1A4c_Agriculture-forestry-fishing",
    ],
    # In the document, they had a sector "Aviation", containing international aviation and domestic aviation. But I think it's better to separate them.
    # "Aviation": [
    #     SUBSECTOR_INTERNATIONAL_AVIATION,
    #     SUBSECTOR_DOMESTIC_AVIATION,
    # ],
    "International aviation": [SUBSECTOR_INTERNATIONAL_AVIATION],
    "Domestic aviation": [SUBSECTOR_DOMESTIC_AVIATION],
    # In the document, they had a sector "Residential, Commercial, Other (DOM)", containing:
    # "1A4a_Commercial-institutional",
    # "1A4b_Residential",
    # "1A4c_Agriculture-forestry-fishing",
    # "1A5_Other-unspecified",
    # However, this is not a particularly useful categorization.
    # Instead, I'll create a "Buildings" category, move "1A4c_Agriculture-forestry-fishing" into "Agriculture" and create a new "Other fuel use" sector.
    "Buildings": [
        "1A4a_Commercial-institutional",
        "1A4b_Residential",
    ],
    # "Int. Shipping".
    "International shipping": [
        SUBSECTOR_INTERNATIONAL_SHIPPING,
        SUBSECTOR_OIL_TANKER_LOADING,
    ],
    # In the document, they had a sector called "Energy Transformation and Production (ENE)". We will simply call it "Energy".
    "Energy": [
        "1A1a_Electricity-autoproducer",
        "1A1a_Electricity-public",
        "1A1a_Heat-production",
        "1A1bc_Other-transformation",
        "1B1_Fugitive-solid-fuels",
        # In the document, there was "1B2_Fugitive-petr-and-gas", but in the data I only see:
        "1B2_Fugitive-petr",
        "1B2d_Fugitive-other-energy",
        "7A_Fossil-fuel-fires",
        # NOTE: The following were found in the data, but not in the mapping. I'm assuming they belong here (because of their similarity with other subsectors and because of the context).
        "1B2b_Fugitive-NG-distr",
        "1B2b_Fugitive-NG-prod",
        # NOTE: The following was found in the data, but not in the mapping. However, I found it in:
        # https://essd.copernicus.org/preprints/essd-2023-306/essd-2023-306-supplement.pdf
        # It was categorized under Power generation. So I suppose it makes sense to include it under "Energy".
        "1A5_Other-unspecified",
    ],
    # "Industry (IND)".
    "Industry": [
        "1A2a_Ind-Comb-Iron-steel",
        "1A2b_Ind-Comb-Non-ferrous-metals",
        "1A2c_Ind-Comb-Chemicals",
        "1A2d_Ind-Comb-Pulp-paper",
        "1A2e_Ind-Comb-Food-tobacco",
        "1A2f_Ind-Comb-Non-metalic-minerals",
        "1A2g_Ind-Comb-Construction",
        "1A2g_Ind-Comb-machinery",
        "1A2g_Ind-Comb-mining-quarying",
        "1A2g_Ind-Comb-other",
        "1A2g_Ind-Comb-textile-leather",
        "1A2g_Ind-Comb-transpequip",
        "1A2g_Ind-Comb-wood-products",
        "2A1_Cement-production",
        "2A2_Lime-production",
        # In the document, there was "2A3_Other-minerals", but in the data I see:
        "2Ax_Other-minerals",
        "2B_Chemical-industry",
        # In the document, there was "2C_Metal-production", but in the data I see the following three:
        "2C1_Iron-steel-alloy-prod",
        "2C3_Aluminum-production",
        "2C4_Non-Ferrous-other-metals",
        "2H_Pulp-and-paper-food-beverage-wood",
        # This subsector is in the document; it appears in the data since v_2025_03_18.
        "2L_Other-process-emissions",
        # NOTE: The following were found in the data, but not in the mapping. I'm assuming they belong here (because of their similarity with other subsectors and because of the context).
        "2B2_Chemicals-Nitric-acid",
        "2B3_Chemicals-Adipic-acid",
    ],
    # "Solvents (SLV)".
    "Solvents": [
        "2D_Degreasing-Cleaning",
        "2D_Paint-application",
        # In the document, there was "2D3_Chemical-products-manufacture-processing", but in the data I see:
        "2D_Chemical-products-manufacture-processing",
        # In the document, there was "2D3_Other-product-use", but in the data I see:
        "2D_Other-product-use",
    ],
    # "Transportation (TRA)".
    "Transport": [
        "1A3b_Road",
        "1A3c_Rail",
        "1A3dii_Domestic-navigation",
        "1A3eii_Other-transp",
    ],
    # "Waste (WST)".
    "Waste": [
        "5A_Solid-waste-disposal",
        # In the document, there was "5C_Waste-incineration", but in the data I see:
        "5C_Waste-combustion",
        "5D_Wastewater-handling",
        "5E_Other-waste-handling",
        "6A_Other-in-total",
        # NOTE: The following were found in the data, but not in the mapping. I'm assuming they belong here (because of their similarity with other subsectors and because of the context).
        "6B_Other-not-in-total",
    ],
}

# Subsector titles to use in the processing description.
SUBSECTOR_TITLES = {
    "1A1a_Electricity-autoproducer": "electricity production (autoproducer) (1A1a)",
    "1A1a_Electricity-public": "electricity production (public) (1A1a)",
    "1A1a_Heat-production": "heat production (1A1a)",
    "1A1bc_Other-transformation": "other energy transformation (1A1bc)",
    "1B1_Fugitive-solid-fuels": "fugitive emissions from solid fuels (1B1)",
    "1B2_Fugitive-petr": "fugitive emissions from petroleum (1B2)",
    "1B2d_Fugitive-other-energy": "fugitive emissions from other energy sources (1B2d)",
    "7A_Fossil-fuel-fires": "fossil fuel fires (7A)",
    "1B2b_Fugitive-NG-distr": "fugitive emissions from natural gas distribution (1B2b)",
    "1B2b_Fugitive-NG-prod": "fugitive emissions from natural gas production (1B2b)",
    "1A5_Other-unspecified": "other fuel use (unspecified) (1A5)",
    "1A2a_Ind-Comb-Iron-steel": "industrial combustion (iron and steel) (1A2a)",
    "1A2b_Ind-Comb-Non-ferrous-metals": "industrial combustion (non-ferrous metals) (1A2b)",
    "1A2c_Ind-Comb-Chemicals": "industrial combustion (chemicals) (1A2c)",
    "1A2d_Ind-Comb-Pulp-paper": "industrial combustion (pulp and paper) (1A2d)",
    "1A2e_Ind-Comb-Food-tobacco": "industrial combustion (food and tobacco) (1A2e)",
    "1A2f_Ind-Comb-Non-metalic-minerals": "industrial combustion (non-metallic minerals) (1A2f)",
    "1A2g_Ind-Comb-Construction": "industrial combustion (construction) (1A2g)",
    "1A2g_Ind-Comb-machinery": "industrial combustion (machinery) (1A2g)",
    "1A2g_Ind-Comb-mining-quarying": "industrial combustion (mining and quarrying) (1A2g)",
    "1A2g_Ind-Comb-other": "industrial combustion (other) (1A2g)",
    "1A2g_Ind-Comb-textile-leather": "industrial combustion (textile and leather) (1A2g)",
    "1A2g_Ind-Comb-transpequip": "industrial combustion (transport equipment) (1A2g)",
    "1A2g_Ind-Comb-wood-products": "industrial combustion (wood products) (1A2g)",
    "2A1_Cement-production": "cement production (2A1)",
    "2A2_Lime-production": "lime production (2A2)",
    "2Ax_Other-minerals": "other mineral production (2Ax)",
    "2B_Chemical-industry": "chemical industry (2B)",
    "2C1_Iron-steel-alloy-prod": "iron and steel alloy production (2C1)",
    "2C3_Aluminum-production": "aluminum production (2C3)",
    "2C4_Non-Ferrous-other-metals": "other non-ferrous metal production (2C4)",
    "2H_Pulp-and-paper-food-beverage-wood": "pulp and paper, food, beverage, and wood processing (2H)",
    "2B2_Chemicals-Nitric-acid": "nitric acid production (2B2)",
    "2B3_Chemicals-Adipic-acid": "adipic acid production (2B3)",
    "2L_Other-process-emissions": "other industrial process emissions (2L)",
    "2D_Degreasing-Cleaning": "degreasing and cleaning (2D)",
    "2D_Paint-application": "paint application (2D)",
    "2D_Chemical-products-manufacture-processing": "chemical products manufacture and processing (2D)",
    "2D_Other-product-use": "other product use (2D)",
    "1A3b_Road": "road transportation (1A3b)",
    "1A3c_Rail": "rail transportation (1A3c)",
    "1A3dii_Domestic-navigation": "domestic navigation (1A3dii)",
    "1A3eii_Other-transp": "other transport (1A3eii)",
    "5A_Solid-waste-disposal": "solid waste disposal (5A)",
    "5C_Waste-combustion": "waste combustion (5C)",
    "5D_Wastewater-handling": "wastewater handling (5D)",
    "5E_Other-waste-handling": "other waste handling (5E)",
    "6A_Other-in-total": "other waste sources (6A)",
    "6B_Other-not-in-total": "unspecified waste sources (6B)",
    "3B_Manure-management": "manure management (3B)",
    "3D_Rice-Cultivation": "rice cultivation (3D)",
    "3D_Soil-emissions": "soil emissions (3D)",
    "3E_Enteric-fermentation": "enteric fermentation (3E)",
    "3I_Agriculture-other": "other agricultural emissions (3I)",
    "7BC_Indirect-N2O-non-agricultural-N": "indirect N₂O emissions (non-agricultural sources) (7BC)",
    "1A4c_Agriculture-forestry-fishing": "fuel use in agriculture, forestry, and fishing (1A4c)",
    "1A4a_Commercial-institutional": "commercial and institutional buildings (1A4a)",
    "1A4b_Residential": "residential buildings (1A4b)",
    "1A3ai_International-aviation": "international aviation (1A3ai)",
    "1A3aii_Domestic-aviation": "domestic aviation (1A3aii)",
    "1A3di_International-shipping": "international shipping (1A3di)",
    "1A3di_Oil_Tanker_Loading": "oil tanker loading (1A3di)",
}

# Subsectors expected in the bunkers table.
BUNKERS_SECTORS = [
    SUBSECTOR_INTERNATIONAL_AVIATION,
    SUBSECTOR_DOMESTIC_AVIATION,
    SUBSECTOR_INTERNATIONAL_SHIPPING,
]

# Mapping of pollutants.
# NOTE: Map to None to ignore any of the pollutants.
POLLUTANTS_MAPPING = {
    "CH4": "CH₄",
    "NMVOC": "NMVOC",
    "N2O": "N₂O",
    "SO2": "SO₂",
    "CO": "CO",
    "BC": "BC",
    "NH3": "NH₃",
    "OC": "OC",
    "NOx": "NOₓ",
    # We will not include CO2. Even though it can contribute to local air pollution in a very secondary way, its impact is very low.
    # CO2's main concern is climate change, for which we already have a different explorer.
    # NOTE: the same logic does not apply to methane, which is a greenhouse gas but also a more significant contributor to local air pollution. There's a direct pathway for methane to produce O3, which doesn't happen to CO2.
    "CO2": None,
}

# Expected units for each pollutant.
# NOTE: Units will be assigned using the metadata yaml file.
EXPECTED_UNITS = {
    "BC": "ktC",
    "CH4": "ktCH4",
    "CO": "ktCO",
    "CO2": "ktCO2",
    "N2O": "ktN2O",
    "NH3": "ktNH3",
    "NMVOC": "ktNMVOC",
    "NOx": "ktNO2",
    "OC": "ktC",
    "SO2": "ktSO2",
}

# Name for the additional "country" representing unallocated emissions (e.g. those included as "global" in the bunkers file).
ENTITY_FOR_UNALLOCATED_EMISSIONS = "Other"

# Regions to create when aggregating data.
REGIONS = {
    # Default continents.
    "Africa": {},
    "Asia": {},
    "Europe": {},
    "North America": {},
    "Oceania": {},
    "South America": {},
    # Income groups.
    "Low-income countries": {},
    "Upper-middle-income countries": {},
    "Lower-middle-income countries": {},
    "High-income countries": {},
    # Other special regions.
    "European Union (27)": {},
    # Global aggregate.
    # Include unallocated emissions in the global total.
    "World": {"additional_members": [ENTITY_FOR_UNALLOCATED_EMISSIONS]},
}


def sanity_check_inputs(tb_detailed: Table, tb_bunkers: Table) -> None:
    # Define list of data columns
    data_columns = [column for column in tb_detailed.columns if column.startswith("x")]

    # Check that columns are as expected.
    error = "Columns in detailed table have changed."
    assert [column for column in tb_detailed.columns if column not in data_columns] == [
        "em",
        "country",
        "sector",
        "fuel",
        "units",
    ], error
    assert set([int(column.replace("x", "")) for column in data_columns]) <= set(range(1750, 2024)), error
    error = "Columns in bunkers table have changed."
    assert [column for column in tb_bunkers.columns if column not in data_columns] == [
        "em",
        "country",
        "sector",
        "units",
    ], error
    assert set([int(column.replace("x", "")) for column in data_columns]) <= set(range(1750, 2024)), error

    # Check that sectors are as expected.
    error = "List of subsectors in the detailed table has changed."
    all_subsectors = sum(list(SECTOR_MAPPING.values()), [])
    assert set(tb_detailed["sector"]) == set(all_subsectors), error
    error = "List of subsectors in the bunkers table has changed."
    assert set(tb_bunkers["sector"]) == set(BUNKERS_SECTORS), error
    assert set(BUNKERS_SECTORS) < set(all_subsectors), error
    error = "The list of subsectors in the mapping does not coincide with the list of human-readable subsector titles."
    assert set(sum(list(SECTOR_MAPPING.values()), [])) == set(SUBSECTOR_TITLES.keys()), error

    # Subsector 6B ("Other-not-in-total") is, by its name, not part of the producer's total, but we map it into "Waste".
    # It is zero in v_2025_03_18; if it becomes nonzero, decide whether to keep including it.
    error = "Subsector 6B_Other-not-in-total is no longer zero. Check whether it should be included in the totals."
    assert tb_detailed[tb_detailed["sector"] == "6B_Other-not-in-total"][data_columns].sum().sum() == 0, error

    # Check that units are as expected.
    error = "Each pollutant was expected to have just one unit."
    assert (tb_detailed.groupby("em", as_index=False, observed=True).agg({"units": "nunique"})["units"] == 1).all(), (
        error
    )
    assert (tb_bunkers.groupby("em", as_index=False, observed=True).agg({"units": "nunique"})["units"] == 1).all(), (
        error
    )
    error = "Pollutant units have changed."
    assert tb_detailed[["em", "units"]].drop_duplicates().set_index(["em"])["units"].to_dict() == EXPECTED_UNITS, error
    # Specifically, check that all units are in kilotonnes.
    error = "Expected units to be in kilotonnes."
    assert all([unit.startswith("kt") for unit in EXPECTED_UNITS.values()]), error

    # Check that countries are as expected.
    error = "Detailed table was expected to have all countries in the bunkers table. This has changed (not important, simply check it and redefine this assertion)."
    assert set(tb_detailed["country"]) - set(tb_bunkers["country"]) == set(), error
    error = "Bunkers table was expected to have all countries in the detailed table, except Palestine. This has changed (not important, simply check it redefine this assertion)."
    assert set(tb_bunkers["country"]) - set(tb_detailed["country"]) == set(["pse"]), error

    # Check that in the detailed table, domestic aviation emissions for "global" are exactly zero.
    error = (
        "Expected 'global' emissions for domestic aviation to be zero in the detailed table and in the bunkers table."
    )
    assert (
        tb_detailed[(tb_detailed["sector"] == SUBSECTOR_DOMESTIC_AVIATION) & (tb_detailed["country"] == "global")][
            data_columns
        ]
        .sum()
        .sum()
        == 0
    ), error
    assert (
        tb_bunkers[(tb_bunkers["sector"] == SUBSECTOR_DOMESTIC_AVIATION) & (tb_bunkers["country"] == "global")][
            data_columns
        ]
        .sum()
        .sum()
        == 0
    ), error
    # -> We can safely remove "global" domestic aviation from both tables.

    # Check that national domestic aviation emissions given in the bunkers table are the same as the ones given in the detailed table.
    # NOTE: Here, ignore "pse" (Palestine) in bunkers, which is not informed in the detailed table.
    detailed_domestic_aviation = (
        tb_detailed[(tb_detailed["sector"] == SUBSECTOR_DOMESTIC_AVIATION)]
        .drop(columns=["fuel"])
        .groupby(["em", "country", "sector", "units"], as_index=False, observed=True)
        .sum()
        .sort_values(["em", "country", "sector", "units"])
        .reset_index(drop=True)
    )
    bunkers_domestic_aviation = (
        tb_bunkers[(tb_bunkers["sector"] == SUBSECTOR_DOMESTIC_AVIATION) & (~tb_bunkers["country"].isin(["pse"]))]
        .sort_values(["em", "country", "sector", "units"])
        .reset_index(drop=True)
    )
    # A simple "df1.equals(df2)" doesn't work. For simplicity, first assert indexes are identical, and then assert that values agree within a small tolerance.
    detailed_domestic_aviation[["em", "country", "sector", "units"]].astype(str).equals(
        bunkers_domestic_aviation[["em", "country", "sector", "units"]].astype(str)
    )
    for column in detailed_domestic_aviation.columns:
        if column.startswith("x"):
            error = f"Domestic aviation data from detailed table differs from bunkers table more than expected (column {column})."
            assert (
                100
                * abs(detailed_domestic_aviation[column] - bunkers_domestic_aviation[column].fillna(0.0))
                / (detailed_domestic_aviation[column] + 1e-7)
            ).max() < 1e-4, error
    # -> We can safely remove all domestic aviations from the detailed table, since the bunkers table contains all national data (plus Palestine).

    # Check that the detailed table contains international aviation and shipping only for "global".
    error = "International aviation and shipping was expected to be informed only for 'global' in the detailed table."
    for sector in [SUBSECTOR_INTERNATIONAL_AVIATION, SUBSECTOR_INTERNATIONAL_SHIPPING]:
        assert set(tb_detailed[tb_detailed["sector"] == sector]["country"]) == set(["global"]), error

    # Check that the only nonzero "global" information in the bunkers table is for international shipping (representing "Other" emissions that cannot be allocated to any country).
    error = "Expected 'global' in the bunkers table to be nonzero only for international shipping."
    assert set(
        tb_bunkers[(tb_bunkers["country"] == "global") & (tb_bunkers[[c for c in data_columns]].sum(axis=1) > 0)][
            "sector"
        ]
    ) == set([SUBSECTOR_INTERNATIONAL_SHIPPING]), error
    # -> We can rename "global" emissions in the bunkers table as "Other" for international shipping, and remove all other "global" emissions (which are zero, namely for domestic and international aviation).

    # Check that the "global" emissions in the detailed table for international shipping and international aviation are the sum of all national emissions given in the bunkers table.
    # NOTE: Here, the sum in bunkers international shipping will include the "global" component (which will be renamed "Other", as it corresponds to unallocated emissions).
    bunkers_international_transport = (
        tb_bunkers[tb_bunkers["sector"].isin([SUBSECTOR_INTERNATIONAL_AVIATION, SUBSECTOR_INTERNATIONAL_SHIPPING])]
        .drop(columns=["country"])
        .groupby(["em", "sector", "units"])
        .sum()
    )
    detailed_international_transport = (
        tb_detailed[(tb_detailed["sector"].isin([SUBSECTOR_INTERNATIONAL_AVIATION, SUBSECTOR_INTERNATIONAL_SHIPPING]))]
        .drop(columns=["country", "fuel"])
        .groupby(["em", "sector", "units"])
        .sum()
    )
    bunkers_international_transport.equals(detailed_international_transport)
    assert bunkers_international_transport.shape == detailed_international_transport.shape
    for column in detailed_international_transport.columns:
        if column.startswith("x"):
            error = f"International transport data from detailed table differs from bunkers table more than expected (column {column})."
            assert (
                100
                * abs(detailed_international_transport[column] - bunkers_international_transport[column].fillna(0.0))
                / (detailed_international_transport[column] + 1e-7)
            ).max() < 1e-4, error
    # -> We can safely remove international aviation and shipping from the detailed table, since the bunkers table contains all national data. We will create a region aggregate afterwards to account for global emissions.

    # So, combining all the conclusions above:
    # -> We can safely remove all data for domestic aviation, international aviation, and international shipping from the detailed table.

    # Once domestic aviation, international aviation, and international shipping are removed, we would expect that there is no "global" data in the detailed table. However, that's not the case. There seems to be other sectors with nonzero "global" contribution in the detailed table.
    # One of those sectors is oil tanker loading, which contains a significant amount of emissions (and will be mapped within international shipping later). I will sanity check this one later.
    # For now, ignore oil tanker loading, and compare the rest of those potentially spurious "global" emissions with the aggregate of all other countries.
    global_exceptions = tb_detailed[
        ~(
            tb_detailed["sector"].isin(
                [
                    SUBSECTOR_INTERNATIONAL_AVIATION,
                    SUBSECTOR_INTERNATIONAL_SHIPPING,
                    SUBSECTOR_DOMESTIC_AVIATION,
                    SUBSECTOR_OIL_TANKER_LOADING,
                ]
            )
        )
        & (tb_detailed["country"] == "global")
        & (tb_detailed[data_columns] > 0).any(axis=1)
    ].drop(columns=["country", "fuel"])
    aggregate_exceptions = (
        tb_detailed[(tb_detailed["country"] != "global")]
        .drop(columns=["country", "fuel"])
        .groupby(["em", "sector", "units"], as_index=False, observed=True)
        .sum()
    )
    compared = global_exceptions.merge(
        aggregate_exceptions, how="inner", on=["em", "sector", "units"], suffixes=("_global", "_aggregate")
    )
    global_exceptions_values = compared[[column for column in compared.columns if column.endswith("_global")]].values
    aggregate_exceptions_values = compared[
        [column for column in compared.columns if column.endswith("_aggregate")]
    ].values
    error = "Expected that, when aggregating all emissions and getting a total of zero, 'global' (potentially spurious) emissions should also be zero. That's no longer the case."
    assert len(global_exceptions_values[(global_exceptions_values != 0) & (aggregate_exceptions_values == 0)]) == 0, (
        error
    )
    error = "Expected that the given (potentially spurious) global emissions should be a small percentage of the aggregate of emissions (except for oil tanker loading, and international shipping and aviation). That's no longer the case."
    assert (
        max(
            100
            * global_exceptions_values[aggregate_exceptions_values > 0]
            / aggregate_exceptions_values[aggregate_exceptions_values > 0]
        )
        < 0.03
    ), error
    # -> All "global" emissions in the detailed table (except for oil tanker loading, domestic aviation, international aviation, and international shipping) are < 0.03% of the aggregate of all emissions. So we can rename them as "Other".

    # Find nonzero contributions to oil tanker loading in the detailed table.
    oil_tanker = tb_detailed[
        (tb_detailed["sector"] == SUBSECTOR_OIL_TANKER_LOADING) & (tb_detailed[data_columns] > 0).any(axis=1)
    ][["em", "country", "fuel"]].drop_duplicates()
    error = "Nonzero data for oil tanker loading has changed. Adapt this sanity check."
    # NOTE: Until v_2024_07_08, oil tanker loading was also nonzero for the US (BC and OC). Since v_2025_03_18, those exact values are given under "2L_Other-process-emissions" instead (so they move from "International shipping" to "Industry").
    assert oil_tanker.values.tolist() == [
        ["NMVOC", "global", "process"],
    ], error
    # Oil tanker loading is zero for all countries-pollutants except "global" (NMVOC). It doesn't make sense to have zero NMVOC from all countries, and yet have a "global" nonzero contribution. So it seems safe to consider this "global" contribution also as "Other".
    # -> Rename all remaining "global" data in the detailed table as "Other".


def sanity_check_outputs(tb: Table) -> None:
    # Emissions are always informed and never negative.
    error = "Emissions should be non-negative and never empty."
    assert tb["emissions"].notnull().all() and (tb["emissions"] >= 0).all(), error

    # Coverage should not shrink with a new release.
    # NOTE: v_2025_03_18 has 234, including Palestine and Guam, which we remove (see the .corrections.yml file).
    error = "Fewer countries and regions than in v_2025_03_18 (232). Check for a parsing or harmonization regression."
    assert tb["country"].nunique() >= 232, error
    error = "Global data for all sectors should reach the latest year for every pollutant."
    tb_world = tb[(tb["country"] == "World") & (tb["sector"] == "All sectors")]
    assert (tb_world.groupby("pollutant", observed=True)["year"].max() == tb["year"].max()).all(), error

    # Magnitude check, to catch a lost unit conversion (kilotonnes to tonnes).
    # In v_2025_03_18, global SO₂ emissions in 2023 are about 69 million tonnes.
    error = "Global SO₂ emissions in the latest year are outside the plausible range (30-150 million tonnes)."
    so2_world = tb_world[(tb_world["pollutant"] == "SO₂") & (tb_world["year"] == tb["year"].max())]["emissions"].item()
    assert 30e6 < so2_world < 150e6, error

    # The global total should equal the sum of all countries plus unallocated emissions ("Other").
    regions = [region for region in REGIONS if region != "World"]
    tb_countries = tb[~tb["country"].isin(regions + ["World"])]
    world_from_countries = tb_countries.groupby(["year", "pollutant", "sector"], observed=True)["emissions"].sum()
    world = tb[tb["country"] == "World"].set_index(["year", "pollutant", "sector"])["emissions"]
    compared = world_from_countries.to_frame("countries").join(world.to_frame("world"), how="outer")
    error = "Global emissions differ from the sum of countries and 'Other'."
    _both = compared.dropna()
    assert (abs(_both["world"] - _both["countries"]) <= 1e-6 * _both["world"].abs() + 1e-3).all(), error
    # The only global data without country data should be the global extension of CH₄ and N₂O (before 1970).
    error = "Unexpected global data without country data (only CH₄ and N₂O before 1970 were expected)."
    _world_only = compared[compared["countries"].isnull()].reset_index()
    assert set(_world_only["pollutant"]) <= {"CH₄", "N₂O"} and (_world_only["year"] < 1970).all(), error
    error = "Unexpected country data without global data."
    assert compared["world"].notnull().all(), error


def add_global_extension(tb: Table, tb_extension: Table) -> Table:
    """Extend global CH₄ and N₂O emissions back to 1750, using the producer's global extension.

    The main CEDS files give CH₄ and N₂O by country from 1970 only. The producer also publishes global estimates
    (without country data) from 1750, which coincide with the global total of the main files from 1970 onwards.
    So we add those global estimates, by sector, for the years before the main data starts.
    """
    # Sanity checks.
    error = "Expected the global extension to be given in kilotonnes."
    assert set(tb_extension["units"]) == {"kt"}, error
    error = "Subsectors in the global extension are not in the sector mapping."
    all_subsectors = sum(list(SECTOR_MAPPING.values()), [])
    assert set(tb_extension["sector"]) <= set(all_subsectors), error

    # Map pollutants and subsectors into broader sectors (as done for the main data).
    tb_extension = tb_extension.drop(columns=["units"], errors="raise").rename(columns={"em": "pollutant"})
    tb_extension["pollutant"] = map_series(
        tb_extension["pollutant"],
        mapping={"CH4_Extension": "CH₄", "N2O_Extension": "N₂O"},
        warn_on_missing_mappings=True,
    )
    subsector_to_sector = {
        subsector: sector for sector, subsectors in SECTOR_MAPPING.items() for subsector in subsectors
    }
    tb_extension["sector"] = map_series(tb_extension["sector"], mapping=subsector_to_sector)
    tb_extension = tb_extension.groupby(["pollutant", "sector"], as_index=False, observed=True).sum(min_count=1)

    # Restructure the table to have year as a column, and add an "All sectors" aggregate.
    tb_extension = tb_extension.rename(
        columns={column: int(column[1:]) for column in tb_extension.columns if column.startswith("x")}
    )
    tb_extension = tb_extension.melt(id_vars=["pollutant", "sector"], var_name="year", value_name="emissions")
    tb_extension = pr.concat(
        [
            tb_extension,
            tb_extension.groupby(["pollutant", "year"], as_index=False, observed=True)
            .agg({"emissions": "sum"})
            .assign(**{"sector": "All sectors"}),
        ]
    )
    tb_extension["country"] = "World"

    # Check that the global extension coincides with the global data of the main files, where both exist.
    tb_world = tb[(tb["country"] == "World") & (tb["pollutant"].isin(["CH₄", "N₂O"]))]
    compared = tb_world.merge(
        tb_extension, on=["country", "year", "pollutant", "sector"], how="inner", suffixes=("", "_extension")
    )
    error = "Global extension of CH₄ and N₂O does not cover all sectors and years of the main data."
    assert len(compared) == len(tb_world), error
    error = "Global extension of CH₄ and N₂O differs from the global data of the main files (from 1970 onwards)."
    assert (
        abs(compared["emissions_extension"] - compared["emissions"]) <= 1e-5 * compared["emissions"].abs() + 1e-3
    ).all(), error

    # Keep only the years before the main data starts, and add them to the main table.
    first_year = tb_world.groupby("pollutant", observed=True)["year"].min().to_dict()
    error = "Expected CH₄ and N₂O data in the main files to start in 1970."
    assert first_year == {"CH₄": 1970, "N₂O": 1970}, error
    tb_extension = tb_extension[tb_extension["year"] < tb_extension["pollutant"].map(first_year)]
    tb = pr.concat([tb, tb_extension], ignore_index=True)

    return tb


def combine_detailed_and_bunkers_tables(tb_detailed: Table, tb_bunkers: Table) -> Table:
    # This function combines the detailed and bunkers tables.
    # The decisions are based on the results of "sanity_check_inputs" and the content of the README file in the bunkers zip folder.

    # Firstly, we don't need to keep the fuel information from the detailed table.
    # Drop the fuel column and sum over all other dimensions.
    # NOTE: This needs to be done before combining with bunkers, given that the latter does not contain fuel information.
    tb_detailed = (
        tb_detailed.drop(columns=["fuel"])
        .groupby(["em", "country", "sector", "units"], as_index=False, observed=True)
        .sum(min_count=1)
    )

    # The main source of confusion between both tables is related to (domestic and international) aviation and international shipping.
    # We concluded that this data can safely be removed from the detailed table, since
    # * For international aviation and shipping, the detailed table contains only "global" data, which is the sum of all national data in the bunkers table.
    # * For domestic aviation, the detailed table contains the same data as the bunkers table (except that the latter contains data for Palestine).
    tb_detailed = tb_detailed[
        ~tb_detailed["sector"].isin(
            [SUBSECTOR_DOMESTIC_AVIATION, SUBSECTOR_INTERNATIONAL_AVIATION, SUBSECTOR_INTERNATIONAL_SHIPPING]
        )
    ].reset_index(drop=True)

    # The "global" domestic aviation emissions are exactly zero on both tables, so we can safely remove them from the bunkers table.
    tb_bunkers = tb_bunkers[
        ~((tb_bunkers["sector"] == SUBSECTOR_DOMESTIC_AVIATION) & (tb_bunkers["country"] == "global"))
    ].reset_index(drop=True)

    # The "global" emissions in the bunkers table are the difference between total shipping fuel consumption (as estimated by the International Maritime Organization and other sources) and fuel consumption as reported by IEA. This additional fuel cannot be allocated to specific iso's. This correction to total fuel consumption is modest in recent years, but becomes much larger in earlier years.
    # In fact, the only nonzero "global" emissions in the bunkers table is for international shipping.
    # So, rename "global" in the bunkers table to "Other" (since it corresponds to a difference between estimates, that cannot be allocated to any country).
    tb_bunkers["country"] = tb_bunkers["country"].cat.rename_categories(
        lambda x: ENTITY_FOR_UNALLOCATED_EMISSIONS if x == "global" else x
    )
    # We already removed "global" domestic aviation emissions from the bunkers table (which were zero), so now remove also international aviation emissions (which are also zero).
    tb_bunkers = tb_bunkers[
        ~(
            (tb_bunkers["country"] == ENTITY_FOR_UNALLOCATED_EMISSIONS)
            & (tb_bunkers["sector"].isin([SUBSECTOR_INTERNATIONAL_AVIATION]))
        )
    ].reset_index(drop=True)
    # Sanity check.
    assert tb_bunkers[tb_bunkers["country"] == "global"].empty
    assert set(tb_bunkers[tb_bunkers["country"] == ENTITY_FOR_UNALLOCATED_EMISSIONS]["sector"]) == set(
        [SUBSECTOR_INTERNATIONAL_SHIPPING]
    )

    # Similarly, in the detailed table, after removing aviation and shipping, there is still some (almost negligible) "global" contribution in certain pollutants and sectors.
    # They may be spurious (and add up to less than 0.03% of the aggregate of all countries for each year-sector-pollutant).
    # There is only one exception: "global" oil tanker loading NMVOC is not negligible (and in fact, "global" is the only nonzero country).
    # So, instead of removing all those "global", we can simply rename them as "Other" (meaning: "Not allocated to any individual country").
    tb_detailed["country"] = tb_detailed["country"].cat.rename_categories(
        lambda x: ENTITY_FOR_UNALLOCATED_EMISSIONS if x == "global" else x
    )
    assert tb_detailed[tb_detailed["country"] == "global"].empty

    # Combine detailed table (where domestic aviation, international aviation, and international shipping were removed) and bunkers tables (which now contains all national and global data on domesetic aviation, international aviation, and international shipping).
    tb = pr.concat([tb_detailed, tb_bunkers], short_name=paths.short_name)

    # Remove units column.
    # NOTE: In the sanity checks, we asserted that they were as expected.
    tb = tb.drop(columns=["units"], errors="raise")

    # Sanity checks.
    error = "There are duplicated rows in the combined table."
    assert tb[tb.duplicated(subset=["em", "country", "sector"], keep=False)].empty, error
    error = "Expected no 'global' data in the combined table. Something is wrong in the processing."
    assert tb[tb["country"] == "global"].empty, error

    return tb


def remap_table_categories(tb: Table) -> Table:
    # We don't need the detailed sectorial information.
    # So, map detailed subsectors into broader sectors, e.g. "Transport", "Agriculture".
    subsector_to_sector = {
        subsector: sector for sector, subsectors in SECTOR_MAPPING.items() for subsector in subsectors
    }
    tb["sector"] = map_series(
        tb["sector"], mapping=subsector_to_sector, warn_on_missing_mappings=True, warn_on_unused_mappings=True
    )
    tb = tb.groupby(["em", "country", "sector"], as_index=False, observed=True).sum(min_count=1)

    # Rename columns conveniently.
    tb = tb.rename(columns={"em": "pollutant"}, errors="raise")

    # Map pollutants.
    tb["pollutant"] = map_series(
        tb["pollutant"], mapping=POLLUTANTS_MAPPING, warn_on_missing_mappings=True, warn_on_unused_mappings=True
    )
    # Remove any rows with pollutant None.
    tb = tb[tb["pollutant"].notnull()].reset_index(drop=True)

    return tb


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("ceds_air_pollutants")

    # Read tables from meadow dataset.
    # The "detailed" table contains emissions for each pollutant, country, sector, fuel, and year (a column for each year). There is an additional column for units, but they are always the same for each pollutant.
    # The "bunkers" table contains only data on international aviation and shipping, and domestic aviation, at the country level.
    # NOTE: We keep the optimal types (which includes categoricals) for better performance, given the tables sizes.
    tb_detailed = ds_meadow.read("ceds_air_pollutants__detailed", safe_types=False)
    tb_bunkers = ds_meadow.read("ceds_air_pollutants__bunkers", safe_types=False)
    # The "extension" table contains global CH₄ and N₂O emissions by sector from 1750 (with no country data).
    tb_extension = ds_meadow.read("ceds_air_pollutants__extension")

    #
    # Process data.
    #
    # Sanity check inputs.
    sanity_check_inputs(tb_detailed=tb_detailed, tb_bunkers=tb_bunkers)

    # Combine detailed and bunkers tables (and remove the "fuel" dimension, which for now we don't need).
    tb = combine_detailed_and_bunkers_tables(tb_detailed=tb_detailed, tb_bunkers=tb_bunkers)

    # Simplify subsectors into broader categories.
    tb = remap_table_categories(tb=tb)

    # Restructure table to have year as a column.
    tb = tb.rename(columns={column: int(column[1:]) for column in tb.columns if column.startswith("x")})
    tb = tb.melt(id_vars=["pollutant", "country", "sector"], var_name="year", value_name="emissions")

    # Drop rows with no data.
    tb = tb.dropna(subset=["emissions"]).reset_index(drop=True)

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb)

    # Remove spurious zeros for Palestine, Guam, Greenland and Australia (see the .corrections.yml file), before creating aggregates.
    tb = paths.apply_corrections(tb)

    ####################################################################################################################
    # Fix data issues.
    # * BC emissions from waste become constant from 2014 onwards.
    #   I will contact the authors about this.
    error = "Expected BC emissions from waste to be constant from 2014 onwards (which may be a data issue). This issue may have been fixed, so, remove this code."
    assert (
        tb.loc[(tb["pollutant"] == "BC") & (tb["sector"] == "Waste") & (tb["year"] >= 2014)]
        .groupby(["country"], as_index=False, observed=True)
        .agg({"emissions": "nunique"})["emissions"]
        == 1
    ).all(), error
    # * International shipping data for several pollutants has an abrupt jump from zero for individual countries in 1960.
    #   Remove those spurious zeros for International shipping, such that the sum of all emissions prior to 1960 (for a given country-pollutant) are exactly zero.
    #   NOTE: For NMVOC, the issue is a little different, and will be tackled separately.
    error = "Expected abrupt jump in emissions from international shipping for individual countries (e.g. UK) in 1960."
    for pollutant in ["CO", "NH₃", "OC", "SO₂", "NOₓ"]:
        assert (
            tb[
                (tb["country"] == "United Kingdom")
                & (tb["pollutant"] == pollutant)
                & (tb["sector"] == "International shipping")
                & (tb["year"] < 1960)
            ]["emissions"].sum()
            == 0
        ), error
        assert (
            tb[
                (tb["country"] == "United Kingdom")
                & (tb["pollutant"] == pollutant)
                & (tb["sector"] == "International shipping")
                & (tb["year"] == 1960)
            ]["emissions"].sum()
            > 0
        ), error
    _zero_pre_1960 = (
        tb[(tb["sector"] == "International shipping") & (tb["year"] < 1960)]
        .groupby(["country", "pollutant"], as_index=False, observed=True)["emissions"]
        .transform("sum")
        == 0
    )
    tb = tb.drop(_zero_pre_1960[_zero_pre_1960].index).reset_index(drop=True)
    # * All tanker oil loading data is exactly zero for CH4, CO, CO2, N2O, NH3, NOx, and SO2.
    #   For BC and OC, it is nonzero before and after 1960.
    #   For NMVOC, tanker oil loading data is exactly zero before 1960 and nonzero (with an abrupt jump) from 1960 onwards.
    #   When combining this with international shipping, we see a big jump in 1960 for global data (not just data for individual countries).
    #   Remove all NMVOC emissions from international shipping prior to 1960.
    error = "Expected NMVOC emissions from international shipping prior to 1960 to come only from 'Other'."
    assert set(
        tb[(tb["pollutant"] == "NMVOC") & (tb["sector"] == "International shipping") & (tb["year"] < 1960)]["country"]
    ) == set(["Other"]), error
    error = "Expected abrupt jump (of more than a factor of 3) in NMVOC emissions from international shipping by 'Other' in 1960."
    assert (
        tb[
            (tb["pollutant"] == "NMVOC")
            & (tb["sector"] == "International shipping")
            & (tb["year"] == 1960)
            & (tb["country"] == "Other")
        ]["emissions"].item()
        / tb[
            (tb["pollutant"] == "NMVOC")
            & (tb["sector"] == "International shipping")
            & (tb["year"] == 1959)
            & (tb["country"] == "Other")
        ]["emissions"].item()
    ) > 3, error
    error = "Expected NMVOC emissions from international shipping prior to 1960 to be smaller than 1% of all NMVOC emissions."
    assert (
        100
        * tb[(tb["sector"] == "International shipping") & (tb["year"] < 1960) & (tb["pollutant"] == "NMVOC")][
            "emissions"
        ].sum()
        / tb[(tb["year"] < 1960) & (tb["pollutant"] == "NMVOC")]["emissions"].sum()
    ) < 1, error
    # Remove those data points prior to 1960, which don't include tanker oil loading data.
    # NOTE: Doing this prior to creating the "All sectors" aggregate means that we are underestimating the total NMVOC emissions for the "All sectors" aggregate.
    # But the contribution from international shipping prior to 1960 (which come only from "Other") are negligible.
    tb = tb[
        ~((tb["pollutant"] == "NMVOC") & (tb["sector"] == "International shipping") & (tb["year"] < 1960))
    ].reset_index(drop=True)
    ####################################################################################################################

    # Create an "All sectors" aggregate.
    tb = pr.concat(
        [
            tb,
            tb.groupby(["pollutant", "country", "year"], as_index=False, observed=True)
            .agg({"emissions": "sum"})
            .assign(**{"sector": "All sectors"}),
        ]
    )

    # Add region aggregates.
    tb = paths.regions.add_aggregates(
        tb=tb,
        regions=REGIONS,
        index_columns=["country", "year", "pollutant", "sector"],
        min_num_values_per_year=1,
    )

    # Extend global CH₄ and N₂O data back to 1750 (for countries and other regions, data starts in 1970).
    tb = add_global_extension(tb=tb, tb_extension=tb_extension)

    # Add per capita variables.
    tb = paths.regions.add_population(tb=tb, warn_on_missing_countries=False)
    tb["emissions_per_capita"] = tb["emissions"] / tb["population"]
    tb = tb.drop(columns=["population"])

    # Convert emissions units from kilotonnes to tonnes.
    tb["emissions"] *= 1e3

    # Convert per capita emissions units from kilotonnes to kilograms.
    tb["emissions_per_capita"] *= 1e6

    # Sanity check outputs.
    sanity_check_outputs(tb=tb)

    # Improve table format.
    tb = tb.format(["country", "year", "pollutant", "sector"])

    # Add a processing description where the sectorial mapping is specified.
    mapping_codes = "\n".join(
        f"* {sector}: " + "; ".join(sorted(SUBSECTOR_TITLES[subsector] for subsector in subsectors)) + "."
        for sector, subsectors in sorted(SECTOR_MAPPING.items())
    )
    description_processing = (
        f"Subsectors have been mapped into broader sectors as follows (using CEDS codes):\n{mapping_codes}\n\n"
        "We remove NMVOC emissions from international shipping before 1960, because the source has no emissions from oil tanker loading before that year. "
        "We remove data for Palestine and Guam, for black carbon and organic carbon in Greenland since 1960, and for Australia before 1790. The source gives emissions of exactly zero for these (in Guam, since 1960; in Australia, until 1780, followed by values interpolated from zero), which most likely means that data is missing. "
        "World totals include emissions that cannot be assigned to any country."
    )
    for column in ["emissions", "emissions_per_capita"]:
        tb[column].metadata.description_processing = description_processing

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save garden dataset.
    ds_garden.save()
