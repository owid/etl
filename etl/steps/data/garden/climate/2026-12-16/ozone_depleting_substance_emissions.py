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

    # Drop 2021 as well. Figure Q0-1 draws it as observed, but the report's Q18 says this series is based on observations only up to 2020, and projected from 2021.
    # NOTE: This applies to the 2022 report. On the next update, check which years the new report says are observed, and update or remove this filter.
    assert tb["year"].max() == 2021, (
        "The latest year drawn as observed has changed: check whether the filter below still applies."
    )
    tb = tb[tb["year"] < 2021]

    # Make total and natural emissions two entities of the same indicator, as the chart shows them.
    tb = tb.melt(id_vars=["year"], var_name="country", value_name="ozone_depleting_substance_emissions")
    tb["country"] = tb["country"].replace(
        {"total_emissions": "Total emissions", "natural_emissions": "Natural emissions"}
    )

    # Convert megatonnes to tonnes, and round to thousands of tonnes, since the values are read from a graph.
    tb["ozone_depleting_substance_emissions"] = (tb["ozone_depleting_substance_emissions"] * 1e6).round(-3)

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
    assert 1e6 < tb["ozone_depleting_substance_emissions"].max() < 2e6, "Peak emissions should be 1-2 million tonnes."
