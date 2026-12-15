"""Load a meadow dataset and create a garden dataset."""

import shared as sh
from structlog import get_logger

from etl.helpers import PathFinder

log = get_logger()

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Groups kept in the output (race and education breakdowns are dropped for their small samples).
EXPECTED_GROUPS = {"All adults", "Ages 18-29", "Ages 30-44", "Ages 45-64", "Ages 65+", "Men", "Women"}
# One column per answer option, as the source labels them (before `format` snake-cases them).
EXPECTED_COLUMNS = {
    "Most robots have already developed higher levels of intelligence than humans",
    "Robots will be able to develop higher levels of intelligence than humans in the future",
    "Robots will never be able to develop higher levels of intelligence than humans",
    "None of these",
    "Don't know",
}


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("yougov_robots")

    # Read table from meadow dataset.
    tb = ds_meadow.read("yougov_robots")
    #
    # Process data.
    #
    # Remove specific groups from the group column (likely small sample sizes for some of these resulting in strange values sometimes)
    groups_to_remove = [
        "Middle Eastern",
        "Native American",
        "Other",
        "Asian",
        "Black",
        "Hispanic",
        "Two or more races",
        "White",
        "No HS",
        "High school graduate",
        "Some college",
        "2-year",
        "4-year",
        "Post-grad",
    ]
    tb = tb[~tb["group"].isin(groups_to_remove)]

    tb = sh.preprocess_data(
        tb,
        index_columns=["group", "date"],
        pivot_column="which_one__if_any__of_the_following_statements_do_you_most_agree_with",
        value_column="value",
    )
    # Check the output before formatting.
    sh.sanity_check_outputs(tb, expected_groups=EXPECTED_GROUPS, expected_columns=EXPECTED_COLUMNS)

    tb = tb.format(["group", "date"])
    #
    # Save outputs.
    #
    # Create a new garden dataset with the same metadata as the meadow dataset.
    ds_garden = paths.create_dataset(tables=[tb], check_variables_metadata=True, default_metadata=ds_meadow.metadata)
    # Save changes in the new garden dataset.
    ds_garden.save()
