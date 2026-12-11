"""Load a garden dataset and create a grapher dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load garden dataset.
    ds_garden = paths.load_dataset("top500_supercomputers")

    # Read table from garden dataset.
    tb = ds_garden.read("top500_supercomputers", reset_index=False)

    #
    # Save outputs.
    #
    # Initialize a new grapher dataset, without repacking: float32 would round values like 1.809e9 to 1,808,999,936.
    ds_grapher = paths.create_dataset(tables=[tb], default_metadata=ds_garden.metadata, repack=False)

    # Save grapher dataset.
    ds_grapher.save()
