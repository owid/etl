from etl.data_helpers import geo
from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("harmonized_scores")

    # Read table from meadow dataset.
    tb = ds_meadow.read("harmonized_scores")
    # Harmonize country names.
    tb = geo.harmonize_countries(df=tb, countries_file=paths.country_mapping_path)
    tb["sex"] = tb["sex"].replace({"Total": "all students", "Male": "male students", "Female": "female students"})

    # Normalize every score by the highest score in the data, across all countries, years, and sexes (how many years of
    # effective learning you get for every year of education).
    tb["normalized_hci"] = tb["harmonized_test_scores"] / tb["harmonized_test_scores"].max()

    tb = tb.format(["country", "year", "sex"])
    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the snapshot.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save changes in the new garden dataset.
    ds_garden.save()
