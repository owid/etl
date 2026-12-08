"""Load a snapshot and create a meadow dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot (one row per malicious-package report).
    snap = paths.load_snapshot("malicious_npm_packages.csv")
    tb = snap.read(dtype=str)

    #
    # Process data.
    #
    # Store the low-cardinality column as categorical.
    tb["sources"] = tb["sources"].astype("category")

    # Improve tables format.
    tables = [tb.format(["id"])]

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)
    ds_meadow.save()
