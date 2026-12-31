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
    "Eurostar": ("Business travel- land", "Rail", "International rail", None, None, "passenger.km"),
    "Light rail and tram": ("Business travel- land", "Rail", "Light rail and tram", None, None, "passenger.km"),
    "London Underground": ("Business travel- land", "Rail", "London Underground", None, None, "passenger.km"),
    "Domestic flight": ("Business travel- air", "Flights", "Domestic, to/from UK", "Average passenger", "With RF", "passenger.km"),
    "Short-haul flight": ("Business travel- air", "Flights", "Short-haul, to/from UK", "Economy class", "With RF", "passenger.km"),
    "Long-haul flight": ("Business travel- air", "Flights", "Long-haul, to/from UK", "Economy class", "With RF", "passenger.km"),
    "Ferry (foot passenger)": ("Business travel- sea", "Ferry", "Foot passenger", None, None, "passenger.km"),
}
# fmt: on

# The producer's factor for international rail (Eurostar) covers the whole route until the 2025 edition, and only the
# section of the route inside the UK from the 2026 edition. They are different things, so we take Eurostar from the
# 2025 edition, and every other transport mode from the latest edition.
# NOTE: At each update, check whether the producer's factor for international rail covers the whole route again.
EUROSTAR_WHOLE_ROUTE_YEAR = 2025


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

    # Convert kilograms to grams, the unit that our chart shows.
    tb["transport_emissions_factor"] *= 1000

    sanity_check_outputs(tb=tb, years=years)

    # Keep the latest edition of each transport mode, except for Eurostar, whose latest edition covers only the section
    # of the route inside the UK: keep its whole-route factor of the 2025 edition.
    latest_year = max(years)
    is_eurostar = tb["country"] == "Eurostar"
    # NOTE: The factor that we leave out is 11.35 grams in the 2026 edition. If it changes, check what the new one covers.
    [uk_section_factor] = tb[is_eurostar & (tb["year"] == latest_year)]["transport_emissions_factor"]
    assert math.isclose(uk_section_factor, 11.35, rel_tol=1e-6), "The factor for international rail changed."
    tb = tb[(is_eurostar & (tb["year"] == EUROSTAR_WHOLE_ROUTE_YEAR)) | (~is_eurostar & (tb["year"] == latest_year))]
    assert sorted(tb["country"]) == sorted(MODES), "Each transport mode should be left with one row."

    # Improve table format.
    tb = tb.format(["country", "year"])

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(
        tables=[tb],
        default_metadata=ds_meadow.metadata,
        yaml_params={"eurostar_year": EUROSTAR_WHOLE_ROUTE_YEAR, "latest_year": int(latest_year)},
    )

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

    # Factors are in grams of CO2 equivalents per kilometer. The smallest (Eurostar) is above 4 and the largest (a
    # domestic flight) is below 300, so a factor outside 1 to 1000 would mean that the unit is wrong.
    assert (tb["transport_emissions_factor"] > 1).all(), "A factor is below 1 gram per kilometer."
    assert (tb["transport_emissions_factor"] < 1000).all(), "A factor is above 1 kilogram per kilometer."
