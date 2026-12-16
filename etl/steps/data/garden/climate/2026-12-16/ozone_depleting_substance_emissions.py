"""Load a meadow dataset and create a garden dataset."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("ozone_depleting_substance_emissions")

    # Read table from meadow dataset.
    tb = ds_meadow.read("ozone_depleting_substance_emissions")

    #
    # Process data.
    #
    # Keep only the values based on observations or industry data, and drop the projections.
    tb = tb[~tb["is_projection"]].drop(columns=["is_projection"])

    # Make total and natural emissions two entities of the same indicator, as the chart shows them.
    tb = tb.melt(id_vars=["year"], var_name="country", value_name="ozone_depleting_substance_emissions")
    tb["country"] = tb["country"].replace(
        {"total_emissions": "Total emissions", "natural_emissions": "Natural emissions"}
    )

    # Round to thousands of tonnes, since the values are read from a graph.
    tb["ozone_depleting_substance_emissions"] = tb["ozone_depleting_substance_emissions"].round(3)

    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(["country", "year"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save garden dataset.
    ds_garden.save()


def sanity_check_outputs(tb) -> None:
    assert set(tb["country"]) == {"Total emissions", "Natural emissions"}, "Unexpected entities."
    for country in ["Total emissions", "Natural emissions"]:
        years = sorted(tb[tb["country"] == country]["year"])
        assert years == list(range(1960, years[-1] + 1)), f"{country}: expected yearly values from 1960, with no gaps."
    assert tb["ozone_depleting_substance_emissions"].notnull().all(), "Missing values."
    assert (tb["ozone_depleting_substance_emissions"] > 0).all(), "Emissions must be positive."
