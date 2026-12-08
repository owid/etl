"""Load a snapshot and create a meadow dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot (one row per CVE record).
    snap = paths.load_snapshot("cve_records.csv")
    tb = snap.read(dtype=str)

    #
    # Process data.
    #
    # Store the low-cardinality columns as categoricals.
    for column in ["state", "assigner_short_name"]:
        tb[column] = tb[column].astype("category")

    # Improve tables format.
    tables = [tb.format(["cve_id"])]

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)
    ds_meadow.save()
