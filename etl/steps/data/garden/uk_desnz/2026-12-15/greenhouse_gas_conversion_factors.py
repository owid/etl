"""Load a meadow dataset and create a garden dataset.

The producer's table has thousands of conversion factors. This step keeps the ones for passenger transport that our
chart of emissions per kilometer by transport mode uses.
"""

import math

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns of the producer's table that identify the row of each transport mode.
KEY_COLUMNS = ["level_1", "level_2", "level_3", "level_4", "column_text", "uom"]

# Row of the producer's table that we use for each transport mode, given by the columns above.
# The unit of measure ("uom") is a vehicle kilometer for cars and motorbikes, and a passenger kilometer for the rest.
# "With RF" (radiative forcing) means that flights include the extra warming of emissions at altitude.
# fmt: off
MODES = {
    "Diesel car": ("Business travel- land", "Cars (by size)", "Average car", None, "Diesel", "km"),
    "Petrol car": ("Business travel- land", "Cars (by size)", "Average car", None, "Petrol", "km"),
    "Electric car": ("Business travel- land", "Cars (by size)", "Average car", None, "Battery Electric Vehicle", "km"),
    "Plug-in hybrid": ("Business travel- land", "Cars (by size)", "Average car", None, "Plug-in Hybrid Electric Vehicle", "km"),
    "Motorbike": ("Business travel- land", "Motorbike", "Average", None, None, "km"),
    "Bus (average)": ("Business travel- land", "Bus", "Average local bus", None, None, "passenger.km"),
    "Bus (local London)": ("Business travel- land", "Bus", "Local London bus", None, None, "passenger.km"),
    "Coach (bus)": ("Business travel- land", "Bus", "Coach", None, None, "passenger.km"),
    "National rail": ("Business travel- land", "Rail", "National rail", None, None, "passenger.km"),
    "Eurostar (to Paris)": ("Business travel- land", "Rail", "International rail", None, None, "passenger.km"),
    "Tram": ("Business travel- land", "Rail", "Light rail and tram", None, None, "passenger.km"),
    "London Underground": ("Business travel- land", "Rail", "London Underground", None, None, "passenger.km"),
    "Domestic flight": ("Business travel- air", "Flights", "Domestic, to/from UK", "Average passenger", "With RF", "passenger.km"),
    "Short-haul flight": ("Business travel- air", "Flights", "Short-haul, to/from UK", "Economy class", "With RF", "passenger.km"),
    "Long-haul flight": ("Business travel- air", "Flights", "Long-haul, to/from UK", "Economy class", "With RF", "passenger.km"),
    "Ferry (foot passenger)": ("Business travel- sea", "Ferry", "Foot passenger", None, None, "passenger.km"),
}
# fmt: on

# The producer's factor for international rail (Eurostar) covers the whole route until the 2025 edition, and only the
# section of the route inside the UK from the 2026 edition. They are different things, so we keep the whole-route
# factor of the 2025 edition. It is the factor in kg CO2e of this row of the flat file of that edition:
# "Business travel- land", "Rail", "International rail", "passenger.km".
# https://assets.publishing.service.gov.uk/media/6846b6ea57f3515d9611f0dd/ghg-conversion-factors-2025-flat-format.xlsx
# NOTE: At each update, check whether the producer's factor for international rail covers the whole route again.
EUROSTAR_WHOLE_ROUTE_YEAR = 2025
EUROSTAR_WHOLE_ROUTE_FACTOR = 0.00446


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("greenhouse_gas_conversion_factors")

    # Read table from meadow dataset.
    tb = ds_meadow.read("greenhouse_gas_conversion_factors")

    #
    # Process data.
    #
    # Editions in the data.
    years = set(tb["year"])

    # Keep the total factor of each row, in kilograms of CO2 equivalents (other rows give one gas at a time).
    tb = tb[tb["ghg_unit"] == "kg CO2e"]

    sanity_check_inputs(tb=tb)

    # Select the row of each transport mode. Empty cells in the key columns match each other.
    tb_modes = pr.read_from_records(
        [(mode, *cells) for mode, cells in MODES.items()], columns=["country"] + KEY_COLUMNS
    )
    tb = pr.merge(tb, tb_modes, on=KEY_COLUMNS, how="inner")
    tb = tb[["country", "year", "ghg_conversion_factor"]].rename(
        columns={"ghg_conversion_factor": "transport_emissions_factor"}, errors="raise"
    )

    sanity_check_outputs(tb=tb, years=years)

    # Replace the producer's factor for Eurostar, which covers only the section of the route inside the UK, with the
    # whole-route factor of the 2025 edition.
    is_eurostar = tb["country"] == "Eurostar (to Paris)"
    # NOTE: The factor that we replace is 0.01135 in the 2026 edition. If it changes, check what the new one covers.
    [uk_section_factor] = tb[is_eurostar]["transport_emissions_factor"]
    assert math.isclose(uk_section_factor, 0.01135, rel_tol=1e-6), "The factor for international rail changed."
    tb.loc[is_eurostar, "year"] = EUROSTAR_WHOLE_ROUTE_YEAR
    tb.loc[is_eurostar, "transport_emissions_factor"] = EUROSTAR_WHOLE_ROUTE_FACTOR

    # Improve table format.
    tb = tb.format(["country", "year"])

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save garden dataset.
    ds_garden.save()


def sanity_check_inputs(tb: Table) -> None:
    # For electric and plug-in hybrid cars, the source gives the emissions of the fuel burned, of the electricity
    # used, and of the electricity lost in transmission and distribution, each in its own table. The factor that we
    # use ("Business travel- land") is their total.
    tb_cars = tb[
        (tb["level_2"] == "Cars (by size)")
        & (tb["level_3"] == "Average car")
        & (tb["column_text"].isin(["Battery Electric Vehicle", "Plug-in Hybrid Electric Vehicle"]))
        & (tb["uom"] == "km")
    ]
    factors = tb_cars.pivot(index=["column_text", "year"], columns="level_1", values="ghg_conversion_factor")
    parts = ["Passenger vehicles", "UK electricity for EVs", "UK electricity T&D for EVs"]
    # The source rounds each factor to five decimals, so the parts can differ from the total by a few 1e-5.
    difference = (factors[parts].sum(axis=1) - factors["Business travel- land"]).abs()
    assert (difference < 5e-5).all(), "For electric or plug-in hybrid cars, the total is not the sum of its parts."


def sanity_check_outputs(tb: Table, years: set[int]) -> None:
    # Each transport mode has exactly one row of the source in each edition.
    assert not tb.duplicated(subset=["country", "year"]).any(), "A transport mode matches several rows of the source."
    missing = {(mode, year) for mode in MODES for year in years} - set(zip(tb["country"], tb["year"]))
    assert not missing, f"Transport modes without a row in the source: {sorted(missing)}"
    assert tb["transport_emissions_factor"].notna().all(), "A transport mode has no factor."

    # Factors are in kilograms of CO2 equivalents per kilometer. The largest (a domestic flight) is below 0.3, so a
    # factor above 1 would mean that the source changed its unit.
    assert (tb["transport_emissions_factor"] > 0).all(), "A factor is zero or negative."
    assert (tb["transport_emissions_factor"] < 1).all(), "A factor is above 1 kg per kilometer."
