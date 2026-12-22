"""Load the snapshots and create a meadow dataset."""

import pandas as pd
from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder
from etl.snapshot import Snapshot

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns that, together with the year of the edition, identify a conversion factor.
KEY_COLUMNS = ["Scope", "Level 1", "Level 2", "Level 3", "Level 4", "Column Text", "UOM", "GHG/Unit"]


def read_flat_file(snap: Snapshot) -> Table:
    """Read the table of conversion factors of one edition, and add the year of the edition."""
    # The table starts a few rows down the sheet, at the row that has the column names.
    cells = snap.read_excel(sheet_name="Factors by Category", header=None)
    header_rows = cells.index[(cells == "Level 1").any(axis=1)]
    assert len(header_rows) == 1, f"Expected one row of column names, found {len(header_rows)}."
    tb = snap.read_excel(sheet_name="Factors by Category", header=header_rows[0])

    # The column of factors is named after the edition, e.g. "GHG Conversion Factor 2026".
    factor_columns = [column for column in tb.columns if column.startswith("GHG Conversion Factor ")]
    assert len(factor_columns) == 1, f"Expected one column of factors, found {factor_columns}."
    tb = tb.rename(columns={factor_columns[0]: "ghg_conversion_factor"}, errors="raise")
    tb["year"] = int(factor_columns[0].split(" ")[-1])

    # Drop the empty row and the "END" row that close the table.
    tb = tb[tb["Scope"].notna() & (tb["Scope"] != "END")]

    # The factors are numbers, with empty cells where the producer has no data.
    assert pd.api.types.is_numeric_dtype(tb["ghg_conversion_factor"]), "Text among the factors."

    # Nothing uses the "ID" column.
    return tb[["year"] + KEY_COLUMNS + ["ghg_conversion_factor"]]


def run() -> None:
    #
    # Load inputs.
    #
    # Load the latest edition, and the 2025 edition, which the garden step uses for international rail.
    snap = paths.load_snapshot("greenhouse_gas_conversion_factors.xlsx")
    snap_2025 = paths.load_snapshot("greenhouse_gas_conversion_factors_2025.xlsx")

    #
    # Process data.
    #
    # Combine the two editions.
    tb = pr.concat([read_flat_file(snap_2025), read_flat_file(snap)], ignore_index=True)
    assert tb["year"].nunique() == 2, "The two snapshots are the same edition."

    # Improve table format.
    tb = tb.format(["year"] + KEY_COLUMNS, short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=[tb], default_metadata=snap.metadata)

    # Save meadow dataset.
    ds_meadow.save()
