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

    # Normalize every score by the highest score in the data, across all years and sexes (how many years of effective
    # learning you get for every year of education).
    # NOTE: The metadata of normalized_hci, and the subtitle of chart quality_vs_quantity_of_schooling, name the group
    # with that score. If this check fails, update both.
    top = tb.nlargest(1, "harmonized_test_scores").iloc[0]
    assert (top["country"], top["year"], top["sex"]) == ("Singapore", 2017, "female students"), (
        f"The highest score is now that of {top['sex']} in {top['country']} in {top['year']}: update the texts naming it."
    )
    tb["normalized_hci"] = tb["harmonized_test_scores"] / top["harmonized_test_scores"]

    tb = tb.format(["country", "year", "sex"])
    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the snapshot.
    ds_garden = paths.create_dataset(tables=[tb], default_metadata=ds_meadow.metadata)

    # Save changes in the new garden dataset.
    ds_garden.save()
