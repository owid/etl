"""Load a meadow dataset and create a garden dataset."""

import pandas as pd
from owid.catalog import Table

from etl.helpers import PathFinder

from .shared import count_per_period

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Name of the source for reports by GitHub's malware team.
SOURCE_GITHUB = "ghsa-malware"

# First month to keep. GitHub's past malware advisories were imported in bulk when the database started, in 2022.
START = "2023-01-01"


def sanity_check_inputs(tb: Table) -> None:
    sources = set(";".join(tb["sources"].dropna().astype(str)).split(";"))
    assert SOURCE_GITHUB in sources, f"No reports from {SOURCE_GITHUB}; sources are {sources}."
    assert tb["published"].notna().all(), "Some reports have no publication date."
    assert not tb["id"].duplicated().any(), "Duplicate report IDs."


def sanity_check_outputs(tb: Table) -> None:
    assert (tb["malicious_packages_reported"] > 0).all(), "A month without any report from GitHub."
    # GitHub's monthly reports ranged from about 50 to 2,500 between 2023 and 2026.
    assert tb["malicious_packages_reported"].max() < 20_000, "Implausibly many reports in one month."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("malicious_npm_packages")
    tb = ds_meadow.read("malicious_npm_packages")
    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Keep reports from GitHub's malware team, one steady source. Other sources sometimes report tens of thousands
    # of packages at once (for example, a spam campaign of over 140,000 packages in November 2025), which would
    # make the trend depend on when each vendor reports.
    tb = tb[tb["sources"].astype(object).fillna("").str.split(";").apply(lambda sources: SOURCE_GITHUB in sources)]

    # Drop reports that were later withdrawn as mistaken.
    tb = tb[tb["withdrawn"].isna()]

    # Date each report by the day it was published in the database (in UTC).
    tb["date"] = pd.to_datetime(tb["published"].str[:10])

    # Count reports published each month.
    tb = count_per_period(tb, id_column="id", column="malicious_packages_reported", country="World", start=START)
    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "date"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()
