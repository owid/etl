"""Load a garden dataset and create a grapher dataset.

Each country's effective year is embedded in the status value (e.g. "Banned (2015)") so that the map tooltip shows it.
"""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Current year.
CURRENT_YEAR = int(paths.version.split("-")[0])


def run() -> None:
    #
    # Load inputs.
    #
    # Load garden dataset, and read its main table.
    ds_garden = paths.load_dataset("bullfighting_laws")
    tb = ds_garden.read("bullfighting_laws")

    #
    # Process data.
    #
    # Embed each country's effective year (where known) in the status value so it shows in the map tooltip.
    has_year = tb["year_effective"].notna()
    tb.loc[has_year, "status"] = (
        tb.loc[has_year, "status"] + " (" + tb.loc[has_year, "year_effective"].astype(str) + ")"
    )

    # Keep only the status, for the current year (there should be no timeline in the chart).
    tb = tb[["country", "status"]]
    tb["year"] = CURRENT_YEAR

    # Improve table format.
    tb = tb.format(["country", "year"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Create a new grapher dataset.
    ds_grapher = paths.create_dataset(tables=[tb], default_metadata=ds_garden.metadata)
    ds_grapher.save()
