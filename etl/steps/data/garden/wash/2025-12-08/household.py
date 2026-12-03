"""Load a meadow dataset and create a garden dataset."""

from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("household")
    snap_definition = paths.load_snapshot("definitions")

    # Read table from meadow dataset.
    tb = ds_meadow.read("household_countries")
    tb_reg = ds_meadow.read("household_regions")
    tb_def = snap_definition.read_excel(sheet_name="variables")

    # combine region and region type into a single column
    tb_reg["country"] = tb_reg["region"] + " (" + tb_reg["region_type"] + ")"
    tb_reg = tb_reg.drop(columns=["region", "region_type"])

    # rename hyg_ns to hyg_nfac in regions table to match countries table
    tb_reg = tb_reg.rename(columns={"hyg_ns": "hyg_nfac"})

    tb = pr.concat([tb, tb_reg], ignore_index=True)

    tb = tb.drop(columns=["iso3"])

    ## add metadata to columns
    ## this metadata comes from the definitions sheet provided by WHO/UNICEF - it provides a default that gets finetuned in the garden metadata .yml file
    tb = add_metadata_to_columns(tb, tb_def)

    # add populations for each indicator
    # population is given in thousands
    tb["pop"] = tb["pop"] * 1000

    # calculate indicators as population
    tb = calculate_population_all_indicators(tb)

    # calculate population without service for selected indicators
    service_cols = ["wat_basal", "wat_imp", "wat_sm", "san_imp", "san_sm", "hyg_bas"]
    tb = calculate_population_without_service(tb, service_cols)

    # Add "at least basic" where the JMP doesn't split it into safely managed and basic, so the stacked
    # comparison charts reach 100% for every country.
    tb = add_at_least_basic_no_split(tb)

    # drop population column
    tb = tb.drop(columns=["pop"])

    #
    # Process data.
    #
    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb=tb)

    # Improve table format.
    tb = tb.format(["country", "year", "residence"], short_name="household")

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save garden dataset.
    ds_garden.save()


def calculate_population_all_indicators(tb):
    """
    Calculate the population for all indicators.

    Multiply each indicator column by the 'pop' column and append '_pop' to the column name.

    """
    columns = tb.columns.drop(["country", "year", "pop", "residence"])

    for col in columns:
        tb[f"{col}_pop"] = (tb[col] / 100) * tb["pop"]
        # add metadata to new column
        title_col = tb[col].metadata.title if tb[col].metadata.title else col
        if "Proportion of " in title_col:
            new_title = title_col.split("Proportion of ", 1)[1].capitalize()
        else:
            new_title = title_col
        tb[f"{col}_pop"].metadata.title = new_title
        tb[f"{col}_pop"].metadata.description_from_producer = tb[col].metadata.description_from_producer
        tb[f"{col}_pop"].metadata.unit = "people"
        tb[f"{col}_pop"].metadata.short_unit = ""
        tb[f"{col}_pop"].metadata.update(display={"numDecimalPlaces": 0})

    return tb


def calculate_population_without_service(tb, service_cols):
    """
    Calculate the population _without_ given services for a selection of services, that we show in charts.

    """
    for col in service_cols:
        tb[f"{col}_without"] = 100 - tb[col]
        tb[f"{col}_pop_without"] = (tb[f"{col}_without"] / 100) * tb["pop"]
        # add metadata to new column
        if col == "wat_basal":
            tb[f"{col}_pop_without"].metadata.title = "Population without basic drinking water service"
        elif col == "wat_imp":
            tb[f"{col}_pop_without"].metadata.title = "Population without improved drinking water service"
        elif col == "wat_sm":
            tb[f"{col}_pop_without"].metadata.title = "Population without safely managed drinking water service"
        elif col == "san_imp":
            tb[f"{col}_pop_without"].metadata.title = "Population without improved sanitation service"
        elif col == "san_sm":
            tb[f"{col}_pop_without"].metadata.title = "Population without safely managed sanitation service"
        elif col == "hyg_bas":
            tb[f"{col}_pop_without"].metadata.title = "Population without basic hygiene service"
        tb[f"{col}_pop_without"].metadata.description_from_producer = tb[col].metadata.description_from_producer
        tb[f"{col}_pop_without"].metadata.unit = "people"
        tb[f"{col}_pop_without"].metadata.short_unit = ""
        tb[f"{col}_pop_without"].metadata.update(display={"numDecimalPlaces": 0})

    return tb


def add_at_least_basic_no_split(tb):
    """
    Add "at least basic" service use only where safely managed (and so basic) is missing.

    For some countries and years, the JMP estimates "at least basic" service use but not its split into safely
    managed and basic. Stacked with safely managed, basic, limited, unimproved, and the lowest level, this
    column fills that gap, so each stack adds up to the whole population. For example, if a country has
    at least basic = 60%, safely managed = NaN, and basic = NaN, the new column is 60%. If safely managed is
    reported, it is NaN.

    """
    for resource in ["wat", "san"]:
        missing_split = tb[f"{resource}_sm"].isna()
        # Basic is at least basic minus safely managed, so it should be missing exactly where safely managed is.
        assert (tb[f"{resource}_bas"].isna() == missing_split).all(), (
            f"{resource}_bas and {resource}_sm are not missing in the same rows."
        )
        for suffix in ["", "_pop"]:
            new_col = f"{resource}_basal_no_split{suffix}"
            tb[new_col] = tb[f"{resource}_basal{suffix}"].copy()
            tb.loc[~missing_split, new_col] = None
            assert (tb[new_col].notna() == (missing_split & tb[f"{resource}_basal{suffix}"].notna())).all(), (
                f"{new_col} is not filled exactly where the split is missing."
            )

    return tb


def add_metadata_to_columns(tb, tb_def):
    """
    Add metadata to columns from the definitions table.

    """
    for _, row in tb_def.iterrows():
        # Column name is varname without its trailing "_". Most varnames end in "_" (e.g. "san_sew_"), but a few
        # don't (e.g. "san_sew_sm"), and splitting those at the last "_" would map them onto another column.
        column_name = row["varname"].removesuffix("_")
        if column_name in tb.columns:
            tb[column_name].metadata.title = row["label_long"]
            tb[column_name].metadata.description_from_producer = row["definition"]
            tb[column_name].metadata.unit = "percent"
            tb[column_name].metadata.short_unit = "%"
            tb[column_name].metadata.update(display={"numDecimalPlaces": 1})

    return tb
