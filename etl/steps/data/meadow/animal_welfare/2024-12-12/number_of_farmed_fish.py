"""Load a snapshot and create a meadow dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load and process inputs.
    #
    # Retrieve snapshot of data from 2020 onwards.
    snap = paths.load_snapshot("number_of_farmed_fish_from_2020.csv")
    tb_from_2020 = snap.read()

    # Improve table format.
    tb_from_2020 = tb_from_2020.format(
        keys=["country", "year"], sort_columns=True, short_name="number_of_farmed_fish_from_2020"
    )

    #
    # Save outputs.
    #
    # Create a new meadow dataset with the same metadata as the snapshot.
    ds_meadow = paths.create_dataset(
        tables=[tb_from_2020], default_metadata=snap.metadata, check_variables_metadata=True
    )
    ds_meadow.save()
