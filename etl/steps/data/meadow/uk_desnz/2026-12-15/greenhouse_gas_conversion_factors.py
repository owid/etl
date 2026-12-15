"""Load a snapshot and create a meadow dataset."""

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder
from etl.snapshot import SnapshotArchive

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns that, together with the year of the edition, identify a conversion factor.
KEY_COLUMNS = ["Scope", "Level 1", "Level 2", "Level 3", "Level 4", "Column Text", "UOM", "GHG/Unit"]


def read_flat_file(archive: SnapshotArchive, file_name: str) -> Table:
    """Read the table of conversion factors from the flat file of one edition."""
    # The default reader of .xls files (xlrd) fails on the 2022 file, so read all files with calamine.
    read_kwargs = {"sheet_name": "Factors by Category", "engine": "calamine"}

    # The table starts a few rows down the sheet, at the row that has the column names.
    cells = archive.read(file_name, header=None, **read_kwargs)
    header_rows = cells.index[(cells == "Level 1").any(axis=1)]
    assert len(header_rows) == 1, f"Expected one row of column names in {file_name}, found {len(header_rows)}."
    tb = archive.read(file_name, header=header_rows[0], **read_kwargs)

    # The column of factors is named after the edition, e.g. "GHG Conversion Factor 2026".
    factor_columns = [column for column in tb.columns if column.startswith("GHG Conversion Factor ")]
    assert len(factor_columns) == 1, f"Expected one column of factors in {file_name}, found {factor_columns}."
    tb = tb.rename(columns={factor_columns[0]: "ghg_conversion_factor"}, errors="raise")
    tb["year"] = int(factor_columns[0].split(" ")[-1])

    # Drop the empty row and the "END" row that close the table.
    tb = tb[tb["Scope"].notna() & (tb["Scope"] != "END")]

    # The 2022 edition gives "< 1" instead of a number for a few refrigerants. Those factors become missing values.
    factors = pr.to_numeric(tb["ghg_conversion_factor"], errors="coerce")
    not_a_number = set(tb["ghg_conversion_factor"][factors.isna() & tb["ghg_conversion_factor"].notna()])
    assert not_a_number <= {"< 1"}, f"Unexpected text among the factors in {file_name}: {not_a_number}"
    tb["ghg_conversion_factor"] = factors

    # The "ID" column only exists from the 2023 edition onward, and nothing uses it.
    return tb[["year"] + KEY_COLUMNS + ["ghg_conversion_factor"]]


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot.
    snap = paths.load_snapshot("greenhouse_gas_conversion_factors.zip")

    # Read the flat file of each edition.
    with snap.extracted() as archive:
        tables = [read_flat_file(archive=archive, file_name=file_name) for file_name in archive.files]

    #
    # Process data.
    #
    # Combine all editions.
    tb = pr.concat(tables, ignore_index=True)

    # Improve table format.
    tb = tb.format(["year"] + KEY_COLUMNS, short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=[tb], default_metadata=snap.metadata)

    # Save meadow dataset.
    ds_meadow.save()
