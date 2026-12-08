"""Load a snapshot and create a meadow dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns that identify a breach report (the free-text description is left out).
KEYS = [
    "list",
    "name_of_covered_entity",
    "state",
    "covered_entity_type",
    "individuals_affected",
    "breach_submission_date",
    "type_of_breach",
    "location_of_breached_information",
    "business_associate_present",
]


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot (one row per breach report, from both the "Under investigation" and "Archive" lists).
    snap = paths.load_snapshot("us_health_data_breaches.csv")
    tb = snap.read(dtype=str)

    #
    # Process data.
    #
    # Turn the portal's column labels into snake_case (e.g. "Type of Breach" -> type_of_breach).
    tb = tb.underscore()

    # Drop reports listed more than once: rows identical in every field except, at most, the free-text description
    # (one such copy says "This is a duplicate case and is being deleted"). Keep the copy with the longest description.
    # NOTE: The snapshot downloaded in December 2026 had 4 such rows; check that the number stays small.
    n_duplicates = tb.duplicated(subset=KEYS).sum()
    assert n_duplicates < 20, f"Unexpectedly many duplicate reports: {n_duplicates}."
    tb["_description_length"] = tb["web_description"].fillna("").str.len()
    tb = tb.sort_values("_description_length", ascending=False).drop_duplicates(subset=KEYS)
    tb = tb.drop(columns=["_description_length"])

    # Store the low-cardinality columns as categoricals.
    for column in ["list", "state", "covered_entity_type", "type_of_breach", "business_associate_present"]:
        tb[column] = tb[column].astype("category")

    # Improve tables format.
    tables = [tb.format(KEYS)]

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)
    ds_meadow.save()
