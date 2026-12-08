"""Load a meadow dataset and create a garden dataset."""

import pandas as pd
from owid.catalog import Table

from etl.helpers import PathFinder

from .shared import count_per_period

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def sanity_check_inputs(tb: Table) -> None:
    assert set(tb["incident_category"]) == {"Cyber", "Non Cyber"}, (
        f"Unexpected incident categories: {set(tb['incident_category'])}."
    )
    assert set(tb["quarter"]) == {"Qtr 1", "Qtr 2", "Qtr 3", "Qtr 4"}, f"Unexpected quarters: {set(tb['quarter'])}."
    # Each report appears in several rows (one per data type and type of person), which must agree on the rest.
    per_report = tb.groupby("bi_reference", observed=True)[["year", "quarter", "incident_category"]].nunique()
    assert (per_report == 1).all().all(), "Rows of the same report disagree on its date or category."


def sanity_check_outputs(tb: Table) -> None:
    # Between 2019 and 2026, the ICO received between about 400 and 1,400 cyber incident reports per quarter.
    assert tb["cyber_incidents_reported"].between(100, 10_000).all(), "Implausible quarterly number of incidents."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("uk_data_security_incidents")
    tb = ds_meadow.read("uk_data_security_incidents")
    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Keep one row per breach report (the source repeats each report for every data type and type of person).
    tb = tb.drop_duplicates(subset=["bi_reference"])

    # Keep cyber incidents.
    tb = tb[tb["incident_category"] == "Cyber"]

    # Date each report by the first day of the quarter in which the ICO received it.
    quarter = tb["quarter"].astype(str).str.replace("Qtr ", "").astype(int)
    tb["date"] = pd.to_datetime(dict(year=tb["year"], month=3 * quarter - 2, day=1))
    tb["date"] = tb["date"].copy_metadata(tb["year"])

    # Count reports received each quarter.
    tb = count_per_period(
        tb, id_column="bi_reference", column="cyber_incidents_reported", country="United Kingdom", period="quarter"
    )
    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "date"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()
