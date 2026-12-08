"""Load a snapshot and create a meadow dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot: one row per breach report, data type and type of person affected.
    snap = paths.load_snapshot("uk_data_security_incidents.csv")
    tb = snap.read(encoding="utf-8-sig")

    #
    # Process data.
    #
    # Store the low-cardinality columns as categoricals.
    for column in tb.columns:
        if column not in ["BI Reference", "Year"]:
            tb[column] = tb[column].astype("category")

    # Improve tables format.
    tables = [tb.format(["bi_reference", "data_subject_type", "data_type"])]

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)
    ds_meadow.save()
