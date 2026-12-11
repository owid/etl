"""Load a garden dataset and create a grapher dataset."""

import owid.catalog.processing as pr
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
    tb = ds_garden["weekly_wildfires"].reset_index()

    #
    # Process data.
    #
    tb["date"] = pr.to_datetime(tb["date"])
    tb["year"] = tb["date"].dt.year
    # Sort by date and get week numbers
    tb = tb.sort_values("date")
    tb["week_of_year"] = (tb.groupby("year").date.transform(lambda x: pd.qcut(x, 52, labels=range(1, 53)))).astype(int)

    # Weeks of 2018 with almost no burnt area in the source (see the weekly_wildfires grapher step).
    incomplete_weeks = tb.loc[tb["date"].between("2018-11-11", "2018-12-09"), "week_of_year"]

    tb = tb.drop(columns=["date"], errors="raise")

    # Create an indicator for each year (week becomes the index)
    tb_pivot_area_cum = process_data(tb, "area_ha_cumulative", "Cumulative area burnt by wildfires in ")
    tb_pivot_area_share_cum = process_data(
        tb, "share_area_ha_cumulative", "Cumulative share of total area burnt by wildfires in "
    )
    tb_pivot_co2_cum = process_data(tb, "co2_cumulative", "Cumulative CO₂ emissions released by wildfires in ")
    tb_pivot_pm25_cum = process_data(tb, "pm2_5_cumulative", "Cumulative PM2.5 emissions released by wildfires in ")

    tb_pivot_area = process_data(tb, "area_ha", "Area burnt by wildfires in ")
    tb_pivot_events = process_data(tb, "events", "Number of wildfires in ")

    tb_pivot_area_share = process_data(tb, "share_area_ha", "Share of total area burnt by wildfires in ")
    tb_pivot_co2 = process_data(tb, "co2", "CO₂ emissions released by wildfires in ")
    tb_pivot_pm25 = process_data(tb, "pm2_5", "PM2.5 emissions released by wildfires in ")

    tb_pivot_all = pr.concat(
        [
            tb_pivot_area,
            tb_pivot_co2,
            tb_pivot_pm25,
            tb_pivot_area_share,
            tb_pivot_area_cum,
            tb_pivot_co2_cum,
            tb_pivot_pm25_cum,
            tb_pivot_area_share_cum,
            tb_pivot_events,
        ],
        axis=1,
    )

    # Line charts only show annotations that name their entities, so list every country and region.
    for column in ["2018_area_ha_cumulative", "2018_share_area_ha_cumulative"]:
        tb_pivot_all[column].metadata.annotations = [
            Annotation(
                text="Wildfire data is incomplete during these weeks.",
                entities=sorted(set(tb["country"])),
                time=int(incomplete_weeks.min()),
                time_end=int(incomplete_weeks.max()),
            )
        ]

    #
    # Save outputs.
    #
    # Create a new grapher dataset with the same metadata as the garden dataset.
    ds_grapher = paths.create_dataset(tables=[tb_pivot_all], default_metadata=ds_garden.metadata)
    ds_grapher.metadata.title = "Seasonal wildfire trends by week"
    ds_grapher.save()


def process_data(tb, column_name, title):
    """
    This function processes the input Table to create a pivot table based on the specified column.
    It also sets metadata for each column in the pivot table.

    """
    # Create a pivot table with 'country' and 'week_of_year' as index, 'year' as columns, and 'column_name' as values
    tb_pivot = (
        tb[["country", "year", "week_of_year", column_name]]
        .pivot(index=["country", "week_of_year"], columns="year", values=column_name)
        .reset_index()
    )

    # Rename the 'week_of_year' column to 'year'
    tb_pivot = tb_pivot.rename(columns={"week_of_year": "year"})

    # Set 'country' and 'year' as the index of the DataFrame
    tb_pivot = tb_pivot.set_index(["country", "year"])

    # Drop columns where all values are NaN
    tb_pivot = tb_pivot.dropna(axis=1, how="all")

    # Rename columns to include the first part of 'column_name'
    tb_pivot.columns = [str(col) + "_" + column_name for col in tb_pivot.columns]

    # Set metadata for each column
    for column in tb_pivot.columns:
        tb_pivot[column].metadata.title = title + str(column[:4])
        tb_pivot[column].metadata.presentation.title_public = str(column[:4])
        tb_pivot[column].metadata.display = {}
        tb_pivot[column].metadata.display["name"] = str(column[:4])

    return tb_pivot
