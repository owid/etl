"""Load a meadow dataset and create a garden dataset."""

import pandas as pd
from owid.catalog import Table

from etl.helpers import PathFinder

from .shared import count_per_period

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Breach types the portal uses; a report can list several, separated by commas.
BREACH_TYPES = {
    "Hacking/IT Incident",
    "Unauthorized Access/Disclosure",
    "Theft",
    "Loss",
    "Improper Disposal",
    "Other",
    "Unknown",
}


def sanity_check_inputs(tb: Table) -> None:
    # NOTE: One report in the snapshot downloaded in December 2026 had no breach type; it is not counted as hacking.
    n_missing = tb["type_of_breach"].isna().sum()
    assert n_missing < 10, f"{n_missing} reports have no breach type."
    types = set(tb["type_of_breach"].dropna().astype(str).str.split(", ").explode())
    assert types == BREACH_TYPES, f"Unexpected breach types: {types - BREACH_TYPES}."
    dates = pd.to_datetime(tb["breach_submission_date"], format="%m/%d/%Y")
    assert dates.min() >= pd.Timestamp("2009-09-01"), "Reports dated before the breach rule took effect (2009)."


def sanity_check_outputs(tb: Table) -> None:
    assert (tb["hacking_breaches_reported"] >= 0).all(), "Negative monthly counts."
    assert tb["hacking_breaches_reported"].max() < 500, "Implausibly many hacking breaches in one month."
    assert tb.loc[tb["date"] >= "2020-01-01", "hacking_breaches_reported"].min() > 10, "Too few in a recent month."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("us_health_data_breaches")
    tb = ds_meadow.read("us_health_data_breaches")
    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Keep reports that list hacking or an IT incident among their breach types.
    tb = tb[
        tb["type_of_breach"]
        .astype(object)
        .fillna("")
        .str.split(", ")
        .apply(lambda types: "Hacking/IT Incident" in types)
    ]

    # Date each report by the day it was submitted to HHS.
    tb["date"] = pd.to_datetime(tb["breach_submission_date"], format="%m/%d/%Y")
    tb["date"] = tb["date"].copy_metadata(tb["breach_submission_date"])

    # Count reports submitted each month.
    tb = count_per_period(
        tb, id_column="name_of_covered_entity", column="hacking_breaches_reported", country="United States"
    )

    # Drop the last month with any report: HHS posts reports weeks after they are submitted, so that month is
    # usually only partly posted, and would show as a misleading dip.
    tb = tb[tb["date"] < tb["date"].max()].reset_index(drop=True)
    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "date"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()
