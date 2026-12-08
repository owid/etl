"""Load a meadow dataset and create a garden dataset."""

import pandas as pd
from owid.catalog import Table

from etl.helpers import PathFinder

from .shared import count_per_period

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# First month to keep. Before February 2020, the field saying which organization issued each CVE ID is empty for
# whole months, so vulnerabilities in Microsoft's own products can't be told apart reliably before then.
START = "2020-02-01"


def sanity_check_inputs(tb: Table) -> None:
    assert set(tb["vuln_type"]) == {"Security Vulnerability", "Security Advisory"}, (
        f"Unexpected entry types: {set(tb['vuln_type'])}."
    )
    microsoft = tb[(tb["issuing_cna"] == "Microsoft") & (tb["release_date"] >= START)]
    # A handful of Microsoft-issued CVEs are tagged as Azure Linux (Mariner) because the flawed Microsoft code (e.g. .NET)
    # is packaged there too; they are kept. Many more would mean the guide changed how it tags them.
    # NOTE: The snapshot downloaded in December 2026 had 4.
    n_mariner = microsoft["is_mariner"].sum()
    assert n_mariner < 20, f"{n_mariner} Microsoft-issued CVEs are tagged as Azure Linux (Mariner) packages."
    assert not tb["cve_number"].duplicated().any(), "Duplicate CVE IDs."


def sanity_check_outputs(tb: Table) -> None:
    # Every month since February 2020 had a Patch Tuesday release.
    assert (tb["vulnerabilities_fixed"] > 0).all(), "A month without any Microsoft vulnerability."
    assert tb["vulnerabilities_fixed"].max() < 10_000, "Implausibly many vulnerabilities in one month."


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("microsoft_security_vulnerabilities")
    tb = ds_meadow.read("microsoft_security_vulnerabilities")
    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Keep vulnerabilities whose CVE ID Microsoft issued, which leaves out third-party software Microsoft ships
    # (Chromium in Edge, open-source packages in Azure Linux), and advisories that are not vulnerabilities.
    tb = tb[(tb["vuln_type"] == "Security Vulnerability") & (tb["issuing_cna"] == "Microsoft")]

    # Date each vulnerability by the day Microsoft released its fix (in Microsoft's local time, US Pacific).
    tb["date"] = pd.to_datetime(tb["release_date"].str[:10])
    tb["date"] = tb["date"].copy_metadata(tb["release_date"])

    # Count vulnerabilities fixed each month.
    tb = count_per_period(tb, id_column="cve_number", column="vulnerabilities_fixed", country="World", start=START)
    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "date"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)
    ds_garden.save()
