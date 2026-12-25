"""OWID Deflator dataset.

This is meant to be an auxiliary dataset with indicators commonly used to do inflation adjustments.
"""

from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def prepare_bls_consumer_price_index(tb_bls: Table) -> Table:
    # Select the US consumer price index for all items.
    tb_bls = tb_bls[["country", "year", "all_items"]].rename(columns={"all_items": "cpi_bls"}, errors="raise")

    # The BLS data includes the year when it was accessed, as the average of the months available at that time.
    # Keep only complete years.
    year_accessed = int(str(tb_bls["cpi_bls"].metadata.origins[0].date_accessed)[:4])
    tb_bls = tb_bls[tb_bls["year"] < year_accessed].dropna(subset=["cpi_bls"]).reset_index(drop=True)

    return tb_bls


def sanity_check_outputs(tb: Table) -> None:
    tb_bls = tb.dropna(subset=["cpi_bls"])
    error = "The consumer price index from BLS should only have values for the United States."
    assert set(tb_bls["country"]) == {"United States"}, error

    # The consumer price indexes from BLS and WDI have different base years, so compare how they change over time.
    tb_us = tb_bls.dropna(subset=["cpi"])
    ratio = tb_us["cpi_bls"] / tb_us["cpi"]
    error = "The US consumer price indexes from BLS and WDI no longer agree."
    assert ((ratio / ratio.median() - 1).abs() < 0.005).all(), error

    error = "The US consumer price index from BLS should be at least as up to date as the one from WDI."
    tb_wdi_us = tb[tb["country"] == "United States"].dropna(subset=["cpi"])
    assert tb_bls["year"].max() >= tb_wdi_us["year"].max(), error


def run() -> None:
    #
    # Load inputs.
    #
    # Load WDI auxiliary dataset with prices-related indicators, and read its table.
    ds_wdi = paths.load_dataset("wdi_prices")
    tb_wdi = ds_wdi.read("wdi_prices")

    # Load the US consumer prices dataset from the U.S. Bureau of Labor Statistics (BLS), and read its table.
    ds_bls = paths.load_dataset("us_consumer_prices")
    tb_bls = ds_bls.read("us_consumer_prices")

    #
    # Process data.
    #
    # Prepare the US consumer price index from BLS, which is more up to date than the one from WDI.
    tb_bls = prepare_bls_consumer_price_index(tb_bls=tb_bls)

    # Combine tables.
    tb = tb_wdi.merge(tb_bls, on=["country", "year"], how="outer")

    # Sanity check outputs.
    sanity_check_outputs(tb=tb)

    # Improve table format.
    tb = tb.format(short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the snapshot.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_wdi.metadata)

    # Save changes in the new garden dataset.
    ds_garden.save()
