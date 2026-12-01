"""Script to create a snapshot of all TOP500 Supercomputer lists, from the first one (June 1993) to the latest one published before the snapshot version date.

TOP500 publishes two lists a year, in June (at ISC) and November (at SC). Each list is downloaded as an Excel file and all lists are concatenated into a single CSV.
"""

from datetime import date
from io import BytesIO
from pathlib import Path

import pandas as pd
import requests
from structlog import get_logger

from etl.snapshot import Snapshot

# Initialize logger
log = get_logger()

# Version for current snapshot dataset.
SNAPSHOT_VERSION = Path(__file__).parent.name

# First list published by TOP500.
START_YEAR = 1993
# Months in which TOP500 publishes its lists.
MONTHS = ["06", "11"]


def run(upload: bool = True) -> None:
    # Download every list published before the snapshot version date.
    # NOTE: A list counts as published from the first day of its month. The November list comes out mid-month (at SC), so don't create a snapshot version dated in early November.
    version_date = date.fromisoformat(SNAPSHOT_VERSION)
    lists = [
        (year, month)
        for year in range(START_YEAR, version_date.year + 1)
        for month in MONTHS
        if date(year, int(month), 1) <= version_date
    ]

    all_data = []
    for year, month in lists:
        log.info("downloading_top500", year=year, month=month)
        df = download_and_read_top500(year, month)
        all_data.append(df)
        log.info("download_success", year=year, month=month, systems=len(df))

    # Concatenate all lists.
    combined_df = pd.concat(all_data, ignore_index=True)
    log.info("concatenation_complete", total_systems=len(combined_df))

    # Check the parsing: every list ranks exactly 500 systems, each with a positive Rmax (in whichever Rmax column its list uses).
    list_sizes = combined_df.groupby(["list_year", "list_month"]).size()
    assert (list_sizes == 500).all(), f"Lists without exactly 500 systems: {list_sizes[list_sizes != 500].to_dict()}"
    rmax_columns = [col for col in combined_df.columns if str(col).strip().lower().startswith("rmax")]
    rmax = combined_df[rmax_columns].apply(pd.to_numeric, errors="coerce")
    assert (rmax.notna().sum(axis=1) == 1).all(), "Systems without exactly one Rmax value."
    assert (rmax.max(axis=1) > 0).all(), "Non-positive Rmax values."

    # Create a new snapshot and upload it.
    snap = Snapshot(f"technology/{SNAPSHOT_VERSION}/top500_supercomputers.csv")
    snap.create_snapshot(data=combined_df, upload=upload)


def download_and_read_top500(year: int, month: str) -> pd.DataFrame:
    """Download and read a TOP500 list for a given year and month."""
    # Older files are xls, newer ones xlsx.
    ext = "xls" if year < 2020 else "xlsx"
    url = f"https://www.top500.org/lists/top500/{year}/{month}/download/TOP500_{year}{month}.{ext}"

    response = requests.get(url, timeout=30)
    response.raise_for_status()

    # Older files (pre-2008) have many metadata rows above the header: find the row that contains 'Rank'.
    df_raw = pd.read_excel(BytesIO(response.content), header=None)
    header_row = 0
    for idx in range(min(30, len(df_raw))):
        row_values = df_raw.iloc[idx].astype(str).str.strip()
        if any("Rank" in str(val) for val in row_values.iloc[:5].values):
            header_row = idx
            break
    df = pd.read_excel(BytesIO(response.content), header=header_row)

    # Remove empty rows, and metadata rows after the header (where 'Rank' is not numeric).
    df = df.dropna(how="all")
    if "Rank" in df.columns:
        df = df[pd.to_numeric(df["Rank"], errors="coerce").notna()]

    # Rename duplicate columns.
    cols = pd.Series(df.columns)
    for dup in cols[cols.duplicated()].unique():
        dup_indices = [i for i, x in enumerate(cols) if x == dup]
        for i, idx in enumerate(dup_indices[1:], 1):
            cols.iloc[idx] = f"{dup}_{i}"
    df.columns = cols

    # Check there is an Rmax column. Older lists report it in GFlop/s ("RMax" or "Rmax"), newer ones in TFlop/s ("Rmax [TFlop/s]"). Units are harmonized in garden.
    rmax_columns = [col for col in df.columns if str(col).strip().lower().startswith("rmax")]
    assert len(rmax_columns) == 1, f"Expected one Rmax column in the {year}-{month} list, found: {rmax_columns}"

    # Add list year and month.
    df["list_year"] = year
    df["list_month"] = month

    return df
