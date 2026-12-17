"""Load a meadow dataset and create a garden dataset."""

import json

import pandas as pd
from owid.catalog import Table

from etl.helpers import PathFinder

from .shared import count_per_period

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Name of the source for GitHub's malware advisories.
SOURCE_GITHUB = "ghsa-malware"

# First month to keep. The database started importing GitHub's malware advisories in July 2023, when it added all the
# ones GitHub had published until then at once.
START = "2023-08-01"


def github_import_time(origins: str) -> str | None:
    """Earliest time a GitHub malware advisory on the package was added to the database, if there is one."""
    times = [o["import_time"] for o in json.loads(origins) if o.get("source") == SOURCE_GITHUB and o.get("import_time")]
    return min(times) if times else None


def sanity_check_inputs(tb: Table) -> None:
    sources = {o.get("source") for origins in tb["origins"] for o in json.loads(origins)}
    assert SOURCE_GITHUB in sources, f"No reports from {SOURCE_GITHUB}; sources are {sources}."
    has_github = tb["origins"].apply(lambda origins: any(o.get("source") == SOURCE_GITHUB for o in json.loads(origins)))
    times = tb["origins"].apply(github_import_time)
    assert (has_github == times.notna()).all(), "Some GitHub reports have no import time."
    assert times.dropna().min() >= "2023-07-01", "GitHub advisories imported before the importer started."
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
    # Keep packages GitHub published a malware advisory on, since GitHub reports at a fairly even pace. Other sources
    # sometimes report tens of thousands of packages at once (over 140,000 in November 2025), which would make the
    # trend depend on when each source reports.
    # NOTE: Since July 2026, GitHub's Advisory Database also republishes reports from other sources. Those don't carry
    # a ghsa-malware origin here, so they are not counted; GitHub's own raw totals since then are not comparable.
    tb["github_import_time"] = tb["origins"].apply(github_import_time).copy_metadata(tb["origins"])
    tb = tb[tb["github_import_time"].notna()]

    # Drop reports that were later withdrawn as mistaken.
    tb = tb[tb["withdrawn"].isna()]

    # Date each package by the day GitHub's advisory was added to the database (in UTC), shortly after GitHub
    # published it. Dating by the report's first publication instead would move packages to months before GitHub
    # reported them, sometimes by a year.
    tb["date"] = pd.to_datetime(tb["github_import_time"].str[:10])
    tb["date"] = tb["date"].copy_metadata(tb["github_import_time"])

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
