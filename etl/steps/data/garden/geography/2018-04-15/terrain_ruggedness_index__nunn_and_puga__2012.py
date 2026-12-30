"""Load snapshot and create a garden dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load data from snapshot.
    #
    snap = paths.load_snapshot()
    tb = snap.read(safe_types=False).set_index(["country", "year"])

    #
    # Process data.
    #
    # Convert ruggedness from hundreds of meters to meters.
    column = "Terrain Ruggedness Index 100m (Nunn and Puga 2012)"
    tb[column] = tb[column] * 100

    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the snapshot.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=snap.metadata)

    # Save changes in the new garden dataset.
    ds_garden.save()
