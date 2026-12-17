"""Load a snapshot and create a meadow dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshot.
    snap = paths.load_snapshot("top500_supercomputers.csv")

    # Load data from snapshot.
    tb = snap.read()

    #
    # Process data.
    #
    # Keep the rank, the list it belongs to, and its Rmax.
    # Lists up to June 2011 label Rmax "RMax", later ones up to 2016 "Rmax" (both in Gflop/s). Since 2017 it is "Rmax [TFlop/s]".
    tb = tb[["Rank", "list_year", "list_month", "RMax", "Rmax", "Rmax [TFlop/s]"]]

    # Combine the two Gflop/s columns, which differ only in their label.
    tb["rmax_gflops"] = tb["RMax"].fillna(tb["Rmax"])
    tb = tb.drop(columns=["RMax", "Rmax"]).rename(columns={"Rmax [TFlop/s]": "rmax_tflops"})

    # Improve tables format.
    tables = [tb.format(["rank", "list_year", "list_month"])]

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset, without repacking: float32 would round values like 1.809e9 to 1,808,999,936.
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata, repack=False)

    # Save meadow dataset.
    ds_meadow.save()
