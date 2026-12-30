"""Load a garden dataset and create a grapher dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    ds_garden = paths.load_dataset("ncd_risc")

    # Read every table, keeping their indexes: sex (and age, for height) become dimensions in grapher.
    tables = [ds_garden.read(table_name, reset_index=False) for table_name in ds_garden.table_names]

    #
    # Save outputs.
    #
    ds_grapher = paths.create_dataset(tables=tables, default_metadata=ds_garden.metadata)
    ds_grapher.save()
