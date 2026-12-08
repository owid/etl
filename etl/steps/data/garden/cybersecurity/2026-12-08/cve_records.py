"""Load a meadow dataset and create a garden dataset."""

import pandas as pd
from owid.catalog import Table

from etl.helpers import PathFinder

from .shared import count_per_period

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def sanity_check_inputs(tb: Table) -> None:
    assert set(tb["state"]) == {"PUBLISHED", "REJECTED"}, f"Unexpected record states: {set(tb['state'])}."
    published = tb[tb["state"] == "PUBLISHED"]
    assert published["date_published"].notna().all(), "Some published records have no publication date."
    assert not tb["cve_id"].duplicated().any(), "Duplicate CVE IDs."


def sanity_check_outputs(tb: Table) -> None:
    assert (tb["published_cves"] >= 0).all(), "Negative monthly counts."
    # In 2026, monthly counts were between about 4,000 and 17,000; flag anything far outside that.
    assert tb["published_cves"].max() < 100_000, "Implausibly many CVEs published in one month."
    assert tb.loc[tb["date"] >= "2022-01-01", "published_cves"].min() > 1_000, "Implausibly few CVEs in a recent month."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("cve_records")
    tb = ds_meadow.read("cve_records")
    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Keep published records (rejected IDs are duplicates or not real vulnerabilities).
    tb = tb[tb["state"] == "PUBLISHED"]

    # Date each record by the day it was published (in UTC).
    tb["date"] = pd.to_datetime(tb["date_published"].str[:10])
    tb["date"] = tb["date"].copy_metadata(tb["date_published"])

    # Count records published each month.
    tb = count_per_period(tb, id_column="cve_id", column="published_cves", country="World")
    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "date"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()
