"""Load a meadow dataset and create a garden dataset."""

import numpy as np
from owid.catalog import Table
from shared import add_variable_description_from_producer

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Year of the constant US dollars. The WHO uses the year before its report is published, which is the latest year of this data.
# NOTE: On the next update, change it to the new latest year, and update the charts' footnotes that mention it.
BASE_YEAR = 2024


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("expenditure")
    snap = paths.load_snapshot("data_dictionary.csv")
    # Read table from meadow dataset.
    tb = ds_meadow["expenditure"].reset_index()
    dd = snap.read(safe_types=False)
    # Load the deflator dataset, and read its table.
    ds_deflator = paths.load_dataset("owid_deflator")
    tb_deflator = ds_deflator.read("owid_deflator")

    #
    # Process data.
    #
    sanity_check_inputs(tb=tb)
    columns_in_us_dollars = get_columns_in_us_dollars(tb=tb, dd=dd)
    tb = add_variable_description_from_producer(tb, dd)
    tb = paths.regions.harmonize_names(tb)
    tb = add_values_to_hospital_type(tb)
    tb = replace_zero_with_na(tb)
    tb = adjust_for_inflation(tb=tb, tb_deflator=tb_deflator, columns=columns_in_us_dollars)
    tb = tb.set_index(["country", "year"], verify_integrity=True)

    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the meadow dataset.
    ds_garden = paths.create_dataset(
        tables=[tb],
        check_variables_metadata=True,
        default_metadata=ds_meadow.metadata,
        yaml_params={"BASE_YEAR": BASE_YEAR},
    )

    # Save changes in the new garden dataset.
    ds_garden.save()


def sanity_check_inputs(tb: Table) -> None:
    assert tb["year"].max() == BASE_YEAR, f"Latest year of data is {tb['year'].max()}; update BASE_YEAR."


def get_columns_in_us_dollars(tb: Table, dd: Table) -> list[str]:
    """List the indicators in US dollars, as the WHO's data dictionary labels them.

    The dictionary ends the definition of every indicator in US dollars with "(US Dollars)", e.g. "Total actual
    expenditure (US Dollars)". The other indicators are numbers of visits, percentages, days, and types of facility.
    """
    columns = sorted(
        set(dd[dd["definition"].str.contains("(US Dollars)", regex=False)]["variable_name"]) & set(tb.columns)
    )
    assert columns, "The data dictionary labels no indicator in this table as being in US dollars."

    return columns


def adjust_for_inflation(tb: Table, tb_deflator: Table, columns: list[str]) -> Table:
    """Express indicators in US dollars in constant US dollars of BASE_YEAR.

    As the WHO's code for its Global Tuberculosis Report does (https://github.com/GTB-TME/gtbreport2025, see
    finance/3_prepare_imputed_data.R), we use the US GDP deflator for all countries. The WHO takes it from the IMF; we
    take it from the World Bank, which differs by less than 0.2% for 2017-2024.

    NOTE: The factors are plain floats, so that the deflator's metadata does not propagate into the indicators.
    """
    deflator = tb_deflator[tb_deflator["country"] == "United States"].set_index("year")["gdp_deflator_linked"]
    years = sorted(set(tb["year"]))
    assert set(years) <= set(deflator.dropna().index), "US GDP deflator is missing for some years."
    factors = {year: float(deflator.loc[BASE_YEAR] / deflator.loc[year]) for year in years}
    # Prices only rose in the years covered, so earlier years are scaled up.
    assert all(1 <= factor < 1.5 for factor in factors.values()), f"Unexpected inflation factors: {factors}."

    tb = tb.copy()
    factor_per_row = tb["year"].map(factors).to_numpy()
    for column in columns:
        tb[column] = tb[column] * factor_per_row

    return tb


def add_values_to_hospital_type(tb: Table) -> Table:
    """
    Add values from data dictionary to hospital_type variable.
    """
    hosp_dict = {
        2: np.nan,
        140: "Primary-level hospital",
        141: "Secondary-level hospital",
        142: "Tertiary-level hospital",
    }
    tb["hosp_type_mdr"] = tb["hosp_type_mdr"].astype(object)
    tb["hosp_type_mdr"] = tb["hosp_type_mdr"].replace(hosp_dict)

    return tb


def replace_zero_with_na(tb: Table) -> Table:
    """
    Replacing zeros with NAs for variables concerning average cost of drugs per patient
    """

    cols = ["exp_cpp_dstb", "exp_cpp_mdr", "exp_cpp_tpt", "exp_cpp_xdr"]

    tb[cols] = tb[cols].replace(0, np.nan)

    return tb
