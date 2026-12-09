"""Load a snapshot and create a meadow dataset."""

import re

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot (one row per entry in the Security Update Guide).
    snap = paths.load_snapshot("microsoft_security_vulnerabilities.csv")
    tb = snap.read()

    #
    # Process data.
    #
    # Turn the source's camelCase field names into snake_case (e.g. cveID -> cve_id).
    tb = tb.rename(columns={column: re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", column).lower() for column in tb.columns})

    # Store the low-cardinality columns as categoricals.
    for column in [
        "release_number",
        "vuln_type",
        "issuing_cna",
        "tag",
        "severity",
        "impact",
        "publicly_disclosed",
        "exploited",
    ]:
        tb[column] = tb[column].astype("category")

    # Improve tables format.
    tables = [tb.format(["cve_number"])]

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)
    ds_meadow.save()
