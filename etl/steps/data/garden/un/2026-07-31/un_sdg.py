"""Load a meadow dataset and create a garden dataset."""

import json
from typing import Any

import numpy as np
import pandas as pd
from owid.catalog import Dataset, Table
from owid.catalog.utils import underscore
from structlog import get_logger

from etl.helpers import PathFinder

log = get_logger()

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Indicators reported as codes, stored as text so the Swimlane chart can show them. Keys are garden table names; the
# grapher step sets their order (ORDINAL_INDICATORS there must list the same labels).
# NOTE: On each update, check in the UN SDG metadata that every code still means the category labeled here. The
#   recoding fails on a code with no label, but not on a code whose meaning changed.
CODED_INDICATORS = {
    # 16.a.1: compliance of the national human rights institution with the Paris Principles.
    "_16_a_1_sg_nhr_cmplnc": {0: "No status", 1: "Partially compliant", 2: "Fully compliant"},
}


def run(dest_dir: str) -> None:
    log.info("un_sdg.start")
    #
    # Load inputs.
    #
    # Load meadow dataset and relevant metadata conversions for units and dimensions
    ds_meadow = paths.load_dataset("un_sdg")

    # Read table from meadow dataset.
    tb_meadow = ds_meadow.read("un_sdg", safe_types=False)

    # Create long and short units columns
    tb = create_units(tb_meadow)
    tb = manual_clean_data(tb)
    tb = remove_cities(tb)

    tb = labor_share_to_hours(tb)
    #
    # Process data.
    #
    log.info("un_sdg.harmonize_countries")
    tb = paths.regions.harmonize_names(tb)

    # NOTE: Chile's informality series (8.3.1) used to be nulled before 2018 because the
    # source reported an implausible spike at 2017 (~67% against ~43% in 2016 and ~33% in
    # 2018). The UN corrected it in the 2026 Q2 release -- 2017 is now ~34.6% -- so the
    # workaround was removed and Chile's 2010-2017 data is published again.

    # Known upstream errors, declared in un_sdg.corrections.yml. Applied after harmonization so
    # the entity locators match canonical country names.
    tb = paths.apply_corrections(tb)

    tb = duplicate_latin_america_rows(tb)

    # Create a new table with the processed data.
    all_tables = create_tables(tb)

    # Creating OMMs
    all_tables = create_omms(all_tables)

    log.info("Saving data tables...")

    ds_garden = Dataset.create_empty(dest_dir)
    ds_garden.metadata = ds_meadow.metadata
    for table in all_tables:
        log.debug(
            "un_sdg.create_garden_table",
            indicator=table.index[0][4],
            series_code=table.index[0][5],
        )

        tb_garden = Table(table, short_name=paths.short_name)
        tb_garden.metadata = tb_meadow.metadata
        short_name = tb_garden.index[0][4] + "_" + tb_garden.index[0][5]
        tb_garden.metadata.short_name = underscore(short_name)
        if tb_garden.metadata.short_name in CODED_INDICATORS:
            tb_garden = codes_to_labels(tb_garden, CODED_INDICATORS[tb_garden.metadata.short_name])
        ds_garden.add(tb_garden)

    ds_garden.update_metadata(paths.metadata_path)
    ds_garden.save()

    log.info("un_sdg.end")


def labor_share_to_hours(tb: pd.DataFrame):
    """
    Convert units for "Share of day women spend on unpaid domestic and care work" (indicator 5.4.1) to hours per day, as this is more intuitive to understand than a share of the day.
    This affects indicators 5.4.1 with series codes: SL_DOM_TSPD (total unpaid domestic labor), SL_DOM_TSPDCW (care work) and SL_DOM_TSPDW (domestic chores).
    """
    tb_dl = tb[(tb["indicator"] == "5.4.1")]

    # assert all entries have series code in the set of the three series codes mentioned above
    assert tb_dl["seriescode"].isin(["SL_DOM_TSPD", "SL_DOM_TSPDCW", "SL_DOM_TSPDDC"]).all(), (
        "Unexpected series codes found for indicator 5.4.1: {}".format(tb_dl["seriescode"].unique())
    )

    # assert all entries have units and short_unit %
    assert (tb_dl["long_unit"] == "%").all(), "Unexpected long units found for indicator 5.4.1: {}".format(
        tb_dl["long_unit"].unique()
    )
    assert (tb_dl["short_unit"] == "%").all(), "Unexpected short units found for indicator 5.4.1: {}".format(
        tb_dl["short_unit"].unique()
    )

    # Convert value to hours per day (value is currently a share of the day, so multiply by 24)
    tb.loc[tb["indicator"] == "5.4.1", "value"] = tb.loc[tb["indicator"] == "5.4.1", "value"].astype(float) * 24 * 0.01
    # Update units to hours per day
    tb.loc[tb["indicator"] == "5.4.1", "long_unit"] = "hours per day"
    tb.loc[tb["indicator"] == "5.4.1", "short_unit"] = "h/day"

    # add categories to series description (since it's a categorical variable for storage saving reasons)
    tb["seriesdescription"] = tb["seriesdescription"].cat.add_categories(
        [
            "Hours per day spent on unpaid domestic labor, by sex, age and location (hrs per day)",
            "Hours per day spent on unpaid care work, by sex, age and location (hrs per day)",
            "Hours per day spent on unpaid domestic chores, by sex, age and location (hrs per day)",
        ]
    )

    # update the metadata for the indicator to reflect the change in units
    tb.loc[tb["seriescode"] == "SL_DOM_TSPD", "seriesdescription"] = (
        "Hours per day spent on unpaid domestic labor, by sex, age and location (hrs per day)"
    )
    tb.loc[tb["seriescode"] == "SL_DOM_TSPDCW", "seriesdescription"] = (
        "Hours per day spent on unpaid care work, by sex, age and location (hrs per day)"
    )
    tb.loc[tb["seriescode"] == "SL_DOM_TSPDDC", "seriesdescription"] = (
        "Hours per day spent on unpaid domestic chores, by sex, age and location (hrs per day)"
    )

    return tb


def create_units(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy(deep=False)
    unit_description = get_attributes_description()
    df["long_unit"] = df["units"].map(unit_description)
    assert df["long_unit"].isna().sum() == 0
    df["short_unit"] = create_short_unit(df["long_unit"])
    return df


def get_attributes_description() -> dict:
    units_snapshot = paths.load_snapshot(short_name="un_sdg_unit.csv", namespace="un")
    df_units = pd.read_csv(units_snapshot.path)
    dict_units = df_units.set_index("AttCode").to_dict()["AttValue"]
    return dict_units


def get_dimension_description() -> dict[str, str]:
    dimensions_snapshot = paths.load_snapshot(short_name="un_sdg_dimension.json", namespace="un")
    with open(dimensions_snapshot.path) as json_file:
        dims: dict[str, str] = json.load(json_file)
    # underscore to match the df column names
    for key in dims.copy():
        dims[underscore(key)] = dims.pop(key)
    return dims


def create_short_unit(long_unit: pd.Series) -> np.ndarray[Any, np.dtype[Any]]:
    conditions = [
        (long_unit.str.contains("PERCENT")) | (long_unit.str.contains("Percentage") | (long_unit.str.contains("%"))),
        (long_unit.str.contains("KG")) | (long_unit.str.contains("Kilograms")),
        (long_unit.str.contains("USD")) | (long_unit.str.contains("usd")),
    ]

    choices = ["%", "kg", "$"]

    short_unit = np.select(conditions, choices, default="")
    return short_unit


def manual_clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply the source-error corrections we still need, and drop what we cannot visualise.
    """
    df = df.copy(deep=False)

    df["value"] = df["value"].astype(float)

    # NOTE: a cap on indicator 15.2.1 values above 100 used to live here, keyed on
    # `long_unit == "Percentage"`. No unit code carries that description any more (PERCENT
    # resolves to "%"), so the branch could never fire, and the 2026 Q2 data has no 15.2.1
    # value above 100 under any unit. Removed in the 2026-07-31 update. If >100 values
    # reappear, add the cap back keyed on the unit the data actually uses.

    # Clean the IHR Capacity column, duplicate labelling of some attributes which doesn't work well with the grapher
    df["ihr_capacity"] = df["ihr_capacity"].replace(
        [
            "IHR02",
            "IHR03",
            "IHR06",
            "IHR07",
            "IHR08",
            "IHR09",
            "IHR10",
            "IHR11",
            "IHR12",
        ],
        [
            "SPAR02",
            "SPAR06",
            "SPAR10",
            "SPAR07",
            "SPAR05",
            "SPAR11",
            "SPAR03",
            "SPAR04",
            "SPAR12",
        ],
    )
    # Dropping average marine acidity as we don't have a way to visualise it
    df = df[~df["seriescode"].isin(["ER_OAW_MNACD"])]
    df = df.drop(["level_0", "index"], axis=1, errors="ignore")

    # Fix data quality issues for indicator 12.2.2
    df = fix_indicator_12_2_2(df)

    # Fix unit for indicators 1.5.2 and 11.5.2
    df = fix_units_millions_to_dollars(df)

    # The UN gives the Gini index of indicator 10.4.2 the unit "%"; like our other Gini indicators, it has no unit.
    mask = df["seriescode"] == "SI_DST_FISP"
    assert mask.any() and set(df.loc[mask, "long_unit"]) == {"%"}, "Unexpected unit for SI_DST_FISP."
    df.loc[mask, "long_unit"] = ""
    df.loc[mask, "short_unit"] = ""

    return df


def fix_indicator_12_2_2(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fix data quality issues for indicator 12.2.2 (Domestic material consumption per unit of GDP).

    Negative values are replaced with zero, since negative consumption is not valid.

    NOTE: this used to also replace zero values *in 2023 only* with NaN, on the assumption
    that they were incomplete submissions. The 2026 Q2 data shows zeros for the "Total or no
    breakdown" category are a stable feature of the series -- 26 countries report them in
    every year from 2018 through 2024, not only 2023 -- so the year-specific rule nulled
    2023 while leaving every other year (including the newly added 2024) untouched. It was
    dropped in the 2026-07-31 update rather than extended to all years, so zeros are now
    published as the source reports them. Re-check if a future release changes this pattern.

    Args:
        df: DataFrame containing UN SDG data

    Returns:
        DataFrame with fixed values for indicator 12.2.2
    """
    df = df.copy(deep=False)
    mask_12_2_2 = df["indicator"] == "12.2.2"

    # Replace negative values with zero (negative consumption is invalid)
    df.loc[mask_12_2_2 & (df["value"] < 0), "value"] = 0

    return df


def fix_units_millions_to_dollars(df: pd.DataFrame) -> pd.DataFrame:
    """
    Convert values from millions of dollars to dollars for indicators 1.5.2 and 11.5.2.
    """
    df = df.copy(deep=False)

    # Target indicators 1.5.2 and 11.5.2 and units "Millions of current United States dollars"
    mask = (df["indicator"].isin(["1.5.2", "11.5.2"])) & (
        df["long_unit"] == "Millions of current United States dollars"
    )

    # Multiply value by 1,000,000
    df.loc[mask, "value"] *= 1_000_000

    # Update units
    # Convert to string to avoid categorical error if new unit is not in categories
    df["long_unit"] = df["long_unit"].astype("str")
    df["short_unit"] = df["short_unit"].astype("str")

    df.loc[mask, "long_unit"] = "current United States dollars"
    df.loc[mask, "short_unit"] = "$"

    return df


def remove_cities(df: pd.DataFrame) -> pd.DataFrame:
    """
    Drop out all city level estimates from the data as we can't visualise them
    """
    msk = df["seriescode"].isin(["ER_OAW_MNACD", "EN_REF_WASCOL", "SP_TRN_PUBL", "EN_URB_OPENSP", "EN_LND_CNSPOP"])
    city_df = df[msk]
    original_df = df[~msk]

    city_df = city_df[city_df["cities"].isin(["NOCITI", "_T"])]

    original_df = pd.concat([original_df, city_df])

    return original_df


def create_tables(original_df: pd.DataFrame) -> list[pd.DataFrame]:
    original_df = original_df.copy(deep=False)

    dim_description = get_dimension_description()
    init_dimensions = list(dim_description.keys())
    init_dimensions = list(set(init_dimensions).intersection(list(original_df.columns)))
    init_dimensions = sorted(init_dimensions)
    init_non_dimensions = list([c for c in original_df.columns if c not in set(init_dimensions)])
    init_non_dimensions = sorted(init_non_dimensions)
    all_series = original_df.groupby(["indicator", "seriescode"])

    output_tables = []
    len_dimensions = []
    for group_name, df_group in all_series:
        log.debug(
            "un_sdg.create_dataframe.group",
            indicator=group_name[0],
            series=group_name[1],
        )
        df_dim, dimensions = get_series_with_relevant_dimensions(df_group, init_dimensions, init_non_dimensions)
        len_dimensions.append(len(dimensions))
        if len(dimensions) == 0:
            # no additional dimensions
            table = generate_tables_for_indicator_and_series(
                dim_dict=dim_description, data_dimensions=df_dim, dimensions=dimensions
            )
            table_fil = table[
                [
                    "country",
                    "year",
                    "goal",
                    "target",
                    "indicator",
                    "seriescode",
                    "seriesdescription",
                    "value",
                    "long_unit",
                    "short_unit",
                    "source",
                ]
            ]
            table_fil = table_fil.dropna()
            table_fil.set_index(
                [
                    "country",
                    "year",
                    "goal",
                    "target",
                    "indicator",
                    "seriescode",
                ],
                inplace=True,
                verify_integrity=True,
            )

            output_tables.append(table_fil)

        else:
            # has additional dimensions
            tables = generate_tables_for_indicator_and_series(
                dim_dict=dim_description, data_dimensions=df_dim, dimensions=dimensions
            )
            tables_fil = tables[
                [
                    "country",
                    "year",
                    "goal",
                    "target",
                    "indicator",
                    "seriescode",
                    "seriesdescription",
                    "value",
                    "long_unit",
                    "short_unit",
                    "source",
                ]
                + dimensions
            ]
            tables_fil = tables_fil.dropna()
            tables_fil.set_index(
                [
                    "country",
                    "year",
                    "goal",
                    "target",
                    "indicator",
                    "seriescode",
                ]
                + dimensions,
                inplace=True,
                verify_integrity=True,
            )

            output_tables.append(tables_fil)
    return output_tables


def generate_tables_for_indicator_and_series(
    dim_dict: dict[Any, Any],
    data_dimensions: pd.DataFrame,
    dimensions: list[str],
) -> pd.DataFrame:
    if len(dimensions) == 0:
        return data_dimensions
    else:
        for dim in dimensions:
            data_dimensions[dim] = data_dimensions[dim].map(dim_dict[dim])

    return data_dimensions


def get_series_with_relevant_dimensions(
    data_series: pd.DataFrame,
    init_dimensions: list[str],
    init_non_dimensions: list[str],
) -> tuple[pd.DataFrame, list[str]]:
    """For a given indicator and series, return a tuple:
    - data filtered to that indicator and series
    - names of relevant dimensions
    - unique values for each relevant dimension
    """

    non_null_dimensions_columns = [col for col in init_dimensions if data_series.loc[:, col].notna().any()]
    dimension_names = []

    for c in non_null_dimensions_columns:
        uniques = data_series[c].unique()
        if (
            len(uniques) > 1
        ):  # Means that columns where the value doesn't change aren't included e.g. Nature is typically consistent across a dimension whereas Age and Sex are less likely to be.
            dimension_names.append(c)
    return (
        data_series.loc[
            :,
            data_series.columns.intersection(init_non_dimensions + list(dimension_names)),
        ],
        dimension_names,
    )


def create_omms(all_tabs: list[pd.DataFrame]) -> list[pd.DataFrame]:
    new_tabs = []
    for table in all_tabs:
        if table.index[0][5] in ("ER_BDY_ABT2NP", "SG_SCP_PROCN"):
            table = table.copy(deep=False)
            table = table.query('level_status != "No breakdown"')

            # exclude regions which contain more than one country and cannot be
            # converted to a level_status for a single country
            vc = table.groupby(["country", "year"]).value.sum().sort_values(ascending=False)
            regions = set(vc[vc > 1].index.get_level_values(0))
            table = table[~table.index.get_level_values("country").isin(regions)]

            table.reset_index(level=["level_status"], inplace=True)  # ty: ignore
            table["value"] = table["level_status"]
            table.drop(columns=["level_status"], inplace=True)
        new_tabs.append(table)

    return new_tabs


def duplicate_latin_america_rows(df: pd.DataFrame) -> pd.DataFrame:
    """
    Duplicate rows for 'Latin America and the Caribbean (UN SDG)' and rename to 'Latin America and the Caribbean (UN)'.
    Only duplicate for indicators that have both:
    - Other (UN) regions (e.g., Africa (UN), Asia (UN))
    - Other (UN SDG) regions (not just Latin America (UN SDG) alone)
    """
    # Count total Latin America (UN SDG) indicators
    lac_sdg_indicators = df[df["country"] == "Latin America and the Caribbean (UN SDG)"]["indicator"].nunique()

    # Identify rows with (UN) and (UN SDG) regions
    un_region_mask = df["country"].str.contains(r"\(UN\)$", na=False, regex=True)
    un_sdg_mask = df["country"].str.contains(r"\(UN SDG\)$", na=False, regex=True)

    # For each indicator, check if it has other (UN) regions
    indicators_with_un_regions = df[un_region_mask].groupby("indicator").size().index

    # For each indicator, check if it has other (UN SDG) regions (not just Latin America)
    other_un_sdg_mask = un_sdg_mask & (df["country"] != "Latin America and the Caribbean (UN SDG)")
    indicators_with_other_un_sdg = df[other_un_sdg_mask].groupby("indicator").size().index

    # Only duplicate if indicator has both other (UN) regions AND other (UN SDG) regions
    indicators_to_duplicate = indicators_with_un_regions.intersection(indicators_with_other_un_sdg)

    log.info(
        "duplicate_latin_america_rows.stats",
        total_lac_indicators=lac_sdg_indicators,
        indicators_with_un_regions=len(indicators_with_un_regions),
        indicators_with_other_un_sdg=len(indicators_with_other_un_sdg),
        indicators_to_duplicate=len(indicators_to_duplicate),
        indicators_excluded=lac_sdg_indicators - len(indicators_to_duplicate),
    )

    # Filter Latin America rows to only those indicators
    lac_mask = (df["country"] == "Latin America and the Caribbean (UN SDG)") & (
        df["indicator"].isin(indicators_to_duplicate)
    )
    df_lac = df[lac_mask].copy()
    df_lac["country"] = "Latin America and the Caribbean (UN)"

    if not df_lac.empty:
        df = pd.concat([df, df_lac], ignore_index=True)

    return df


def codes_to_labels(tb: Table, labels: dict[int, str]) -> Table:
    """Replace the codes in a coded indicator's `value` column with their labels."""
    unknown = set(tb["value"].dropna().unique()) - set(labels)
    assert not unknown, f"Table `{tb.metadata.short_name}` has codes without a label: {unknown}"
    metadata = tb["value"].metadata
    tb["value"] = tb["value"].map(labels)
    tb["value"].metadata = metadata
    return tb
