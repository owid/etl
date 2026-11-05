"""Load the Living Planet Database snapshot and split it into a populations table and a long table of yearly values."""

from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns in the snapshot holding one yearly value each.
YEARS = list(range(1950, 2023))

# Low-cardinality text columns, stored as categoricals to keep the tables small.
CATEGORICAL_COLUMNS = [
    "Class",
    "Order",
    "Family",
    "Country",
    "Region",
    "IPBES_region",
    "IPBES_subregion",
    "System",
    "T_realm",
    "T_biome",
    "FW_realm",
    "FW_biome",
    "M_realm",
    "M_ocean",
    "M_biome",
    "Units",
]


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot.
    snap = paths.load_snapshot("living_planet_database.csv")

    # Load data from snapshot (cp1252-encoded, with "NULL" for missing values).
    tb = snap.read_csv(encoding="cp1252", na_values="NULL", keep_default_na=False, low_memory=False)

    #
    # Process data.
    #
    year_columns = [str(year) for year in YEARS]
    assert [c for c in tb.columns if c.isdigit()] == year_columns, "Year columns differ from 1950-2022."

    # One row per population, with everything but the yearly values.
    tb_populations = tb.drop(columns=year_columns)
    for column in CATEGORICAL_COLUMNS:
        tb_populations[column] = tb_populations[column].astype("category")

    # One row per population and year with a value.
    tb_values = tb[["ID"] + year_columns].melt(id_vars=["ID"], var_name="year", value_name="value")
    tb_values = tb_values.dropna(subset=["value"])
    tb_values["year"] = pr.to_numeric(tb_values["year"]).astype(int)

    # Improve tables format.
    tables = [
        tb_populations.format(["ID"], short_name="populations"),
        tb_values.format(["ID", "year"], short_name="population_values"),
    ]

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)

    # Save meadow dataset.
    ds_meadow.save()
