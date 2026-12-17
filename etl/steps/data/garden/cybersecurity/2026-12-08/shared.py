"""Shared helper for the cybersecurity garden steps: count records per calendar month or quarter."""

from typing import Literal

import pandas as pd
from owid.catalog import Table
from owid.catalog import processing as pr


def count_per_period(
    tb: Table,
    id_column: str,
    column: str,
    country: str,
    start: str | None = None,
    period: Literal["month", "quarter"] = "month",
) -> Table:
    """Count records per calendar period, as a table with one row per (country, date).

    `tb` must have a datetime column "date" with the date of each record, carrying the metadata of the field it
    comes from. Each period is dated by its first day.
    The series runs from `start` (or the first period with records) to the last period that had fully ended when the
    snapshot was taken, and stops at the last period with any record, so that reports a source has not posted yet
    don't show up as zeros. Periods in between without records get 0.

    The counted column `id_column` must be the record identifier, since its metadata (and origins) carry over to
    the count column.
    """
    freq = {"month": "MS", "quarter": "QS"}[period]
    code = {"month": "M", "quarter": "Q"}[period]

    # Assign each record to the first day of its period.
    tb = tb.copy()
    # The .dt accessor returns a plain series, which drops the column's metadata, so it is restored afterwards.
    date_metadata = tb["date"].metadata
    tb["date"] = tb["date"].dt.to_period(code).dt.start_time
    tb["date"].metadata = date_metadata

    # Find the range of periods to keep: from the start, up to the last period that had ended when the data was
    # accessed and that has any record.
    date_accessed = pd.Timestamp(tb[id_column].metadata.origins[0].date_accessed)
    current_period = date_accessed.to_period(code).start_time
    first = pd.Timestamp(start) if start else tb["date"].min()
    last = min(
        current_period - pd.tseries.frequencies.to_offset(freq), tb.loc[tb["date"] < current_period, "date"].max()
    )
    tb = tb[(tb["date"] >= first) & (tb["date"] <= last)]

    # Count records per period.
    tb_counts = tb.groupby("date", as_index=False)[[id_column]].count().rename(columns={id_column: column})
    assert tb_counts[column].sum() == len(tb), "Some records were lost while counting."

    # Fill periods without records with 0.
    tb_periods = Table(pd.DataFrame({"date": pd.date_range(first, last, freq=freq)}))
    tb_counts = pr.merge(tb_periods, tb_counts, on="date", how="left")
    tb_counts[column] = tb_counts[column].fillna(0).astype(int)
    tb_counts["date"].metadata = date_metadata
    tb_counts["country"] = country

    return tb_counts[["country", "date", column]]
