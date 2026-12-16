"""Load a garden dataset and create a grapher dataset."""

import pandas as pd
from owid.catalog import Annotation

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load garden dataset.
    ds_garden = paths.load_dataset("weekly_wildfires")

    # Read table from garden dataset.
    tb = ds_garden["weekly_wildfires"]
    #
    # Process data.
    #
    tb = tb.reset_index()

    # The source reports almost no burnt area anywhere in the world from the week of 11 November to the week of
    # 9 December 2018, and none from 18 November, although it reports fire emissions as usual in those weeks.
    incomplete = tb[(tb["country"] == "World") & tb["date"].between("2018-11-18", "2018-12-09")]
    assert (len(incomplete) == 4) and (incomplete["area_ha"] == 0).all(), (
        "The source now reports burnt area in late 2018: remove the annotations on those weeks, here and in "
        "wildfires_by_week, and the line that clears them in wildfires_by_week_average."
    )
    # Line charts only show annotations that name their entities, so list every country and region.
    for column in ["area_ha", "share_area_ha"]:
        tb[column].metadata.annotations = [
            Annotation(
                text="Wildfire data is incomplete during these weeks.",
                entities=sorted(set(tb["country"])),
                time="2018-11-11",
                time_end="2018-12-09",
            )
        ]

    tb["days_since_2000"] = (tb["date"] - pd.to_datetime("2000-01-01")).dt.days
    #  Use the days since colimn instead of year and month for grapher
    tb = tb.rename(columns={"days_since_2000": "year"})
    tb = tb.drop(columns=["date"])
    tb = tb.format(["country", "year"])

    for column in tb.columns:
        tb[column].metadata.display = {}
        tb[column].metadata.display["zeroDay"] = "2000-01-01"
        tb[column].metadata.display["timeInterval"] = "week"

    #
    # Save outputs.
    #
    # Create a new grapher dataset with the same metadata as the garden dataset.
    ds_grapher = paths.create_dataset(tables=[tb], default_metadata=ds_garden.metadata)

    # Save changes in the new grapher dataset.
    ds_grapher.save()
