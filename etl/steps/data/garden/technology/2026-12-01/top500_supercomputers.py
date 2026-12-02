"""Load a meadow dataset and create a garden dataset."""

from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# First year with a TOP500 list.
START_YEAR = 1993


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("top500_supercomputers")

    # Read table from meadow dataset.
    tb = ds_meadow.read("top500_supercomputers")
    sanity_check_inputs(tb)

    #
    # Process data.
    #
    # Express Rmax in Gflop/s: lists since 2017 report it in Tflop/s.
    tb["rmax"] = tb["rmax_gflops"]
    tb.loc[tb["rmax_tflops"].notna(), "rmax"] = tb.loc[tb["rmax_tflops"].notna(), "rmax_tflops"] * 1000

    # Keep the peak performance (maximum Rmax) of each year, across the lists published that year.
    tb_world = tb.groupby("list_year", as_index=False)["rmax"].max()

    # Add country column with "World".
    tb_world["country"] = "World"

    # Rename columns.
    tb_world = tb_world.rename(columns={"list_year": "year", "rmax": "computational_capacity_fastest_supercomputer"})

    sanity_check_outputs(tb_world)

    # Improve table format.
    tb_world = tb_world.format(["country", "year"])

    #
    # Save outputs.
    #
    # Initialize a new garden dataset, without repacking: float32 would round values like 1.809e9 to 1,808,999,936.
    ds_garden = paths.create_dataset(tables=[tb_world], default_metadata=ds_meadow.metadata, repack=False)

    # Save garden dataset.
    ds_garden.save()


def sanity_check_inputs(tb: Table) -> None:
    # Every list ranks exactly 500 systems, from rank 1 to 500.
    list_sizes = tb.groupby(["list_year", "list_month"]).size()
    assert (list_sizes == 500).all(), f"Lists without exactly 500 systems: {list_sizes[list_sizes != 500].to_dict()}"
    assert set(tb["rank"]) == set(range(1, 501)), "Ranks are not 1 to 500."
    # Every year since the first list has at least one list.
    years = set(tb["list_year"])
    assert years == set(range(START_YEAR, max(years) + 1)), (
        f"Missing years: {set(range(START_YEAR, max(years) + 1)) - years}"
    )
    # Every system has its Rmax in exactly one unit, and it is positive.
    has_gflops, has_tflops = tb["rmax_gflops"].notna(), tb["rmax_tflops"].notna()
    assert (has_gflops ^ has_tflops).all(), "Systems without exactly one Rmax value (in Gflop/s or Tflop/s)."
    assert (tb[["rmax_gflops", "rmax_tflops"]].max(axis=1) > 0).all(), "Non-positive Rmax values."
    # Tflop/s is used from 2017 onward.
    assert set(tb.loc[has_tflops, "list_year"]) == set(range(2017, max(years) + 1)), (
        "Unexpected lists reporting Rmax in Tflop/s."
    )


def sanity_check_outputs(tb: Table) -> None:
    col = "computational_capacity_fastest_supercomputer"
    tb = tb.sort_values("year")
    # Values are in Gflop/s: the first #1 system (1993) ran at about 60 Gflop/s, and the fastest one in 2025 at about 1.8 exaflop/s (1.8 billion Gflop/s).
    assert 10 < tb[col].iloc[0] < 1_000, f"First-year value out of the expected Gflop/s range: {tb[col].iloc[0]}"
    assert 1e9 < tb[col].max() < 1e11, f"Latest peak out of the expected Gflop/s range: {tb[col].max()}"
    # The fastest system of a year has always been at least as fast as the previous year's.
    assert tb[col].is_monotonic_increasing, "Peak performance decreased from one year to the next."
