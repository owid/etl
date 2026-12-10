"""Load the USPTO table of patent activity since 1790 and the PatentsView table of granted patents, and create a meadow dataset."""

import pandas as pd

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# Columns to keep from the PatentsView table of granted patents (it also has titles, claims and source file names).
PATENTSVIEW_COLUMNS = ["patent_id", "patent_type", "patent_date", "withdrawn"]


def run() -> None:
    # Load the USPTO table: it is the third table of the HTML page.
    snap_uspto = paths.load_snapshot("us_patents.htm")
    tb = snap_uspto.read_custom(read_function=lambda path: pd.read_html(path)[2]).underscore()

    # Clean the year column (e.g. "1836 (c)" → 1836), and drop the column of footnote markers.
    tb = tb.rename(columns={"calendar__year": "year"}, errors="raise").drop(columns="notes")
    tb["year"] = tb["year"].astype(str).str.replace("(c)", "", regex=False).str.strip().astype(int)
    tb["country"] = "United States"
    tb = tb.format(["country", "year"], short_name="us_patents")

    # Load the PatentsView table of granted patents (one row per patent).
    snap_patentsview = paths.load_snapshot("patentsview_granted_patents.zip")
    tb_patentsview = snap_patentsview.read_csv(
        sep="\t",
        compression="zip",
        usecols=PATENTSVIEW_COLUMNS,
        dtype={"patent_id": "string", "patent_type": "category", "patent_date": "string"},
    )
    tb_patentsview = tb_patentsview.format(["patent_id"], short_name="patentsview_granted_patents")

    # Save the meadow dataset.
    ds_meadow = paths.create_dataset(tables=[tb, tb_patentsview], default_metadata=snap_uspto.metadata)
    ds_meadow.save()
