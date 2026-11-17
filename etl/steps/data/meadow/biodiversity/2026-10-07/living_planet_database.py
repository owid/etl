"""Load the Living Planet Database snapshots.

The database itself is split into a populations table and a long table of yearly values. The cleaned file (the
populations in the 2026 Living Planet Report, with cleaned units and locations) gives a table of the cleaned fields
and a table describing each type of measure.
"""

import json

from owid.catalog import Table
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

# Fields of the cleaned file to keep (the rest repeat the database), and those stored as an index into its `dicts`.
CLEANED_FIELDS = ["id", "units_raw", "units", "measure", "unote", "loc", "place", "detail"]
CLEANED_DICT_FIELDS = ["units_raw", "units", "measure", "unote"]


def read_cleaned(snap) -> tuple[Table, Table]:
    """Decode the cleaned file's compact rows into a table, and its `measures` block into another."""
    with open(snap.path) as f:
        data = json.load(f)
    fields = data["fields"]
    records = []
    for row in data["rows"]:
        record = {field: row[fields.index(field)] for field in CLEANED_FIELDS}
        for field in CLEANED_DICT_FIELDS:
            record[field] = data["dicts"][field][record[field]]
        # The file uses empty strings for "no note" and "no detail".
        for field in ["unote", "detail"]:
            record[field] = record[field] or None
        records.append(record)
    tb_cleaned = snap.read_from_records(records)
    for column in CLEANED_DICT_FIELDS:
        tb_cleaned[column] = tb_cleaned[column].astype("category")

    tb_measures = snap.read_from_records(
        [{"measure": key, "label": m["label"], "about": m["about"]} for key, m in data["measures"].items()]
    )
    return tb_cleaned, tb_measures


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot.
    snap = paths.load_snapshot("living_planet_database.csv")
    snap_cleaned = paths.load_snapshot("living_planet_database_cleaned.json")

    # Load data from snapshot (cp1252-encoded, with "NULL" for missing values).
    tb = snap.read_csv(encoding="cp1252", na_values="NULL", keep_default_na=False, low_memory=False)
    tb_cleaned, tb_measures = read_cleaned(snap_cleaned)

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
        tb_cleaned.format(["id"], short_name="cleaned_populations"),
        tb_measures.format(["measure"], short_name="measures"),
    ]

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    # Don't repack: it stores values as 32-bit floats, which keep only about 7 significant digits.
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata, repack=False)

    # Save meadow dataset.
    ds_meadow.save()
