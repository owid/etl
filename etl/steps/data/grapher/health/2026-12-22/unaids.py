"""Load a garden dataset and create a grapher dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load garden dataset.
    ds_garden = paths.load_dataset("unaids")

    # Read table from garden dataset.
    tables = [
        ds_garden.read("epi", reset_index=False),
        ds_garden.read("gam", reset_index=False),
        ds_garden.read("gam_sex", reset_index=False),
        ds_garden.read("gam_age", reset_index=False),
        ds_garden.read("gam_group", reset_index=False),
        ds_garden.read("gam_estimates", reset_index=False),
        ds_garden.read("gam_hepatitis", reset_index=False),
        ds_garden.read("gam_age_group", reset_index=False),
        ds_garden.read("gam_sex_group", reset_index=False),
        ds_garden.read("gam_age_sex", reset_index=False),
        ds_garden.read("gam_age_sex_group", reset_index=False),
    ]

    #
    # Save outputs.
    #
    # Initialize a new grapher dataset.
    ds_grapher = paths.create_dataset(tables=tables, default_metadata=ds_garden.metadata)

    # Save grapher dataset.
    ds_grapher.save()
