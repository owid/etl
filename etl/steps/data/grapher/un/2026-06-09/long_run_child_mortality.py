"""Load a garden dataset and create a grapher dataset."""

import os

from structlog import get_logger

from etl.data_helpers.misc import export_table_to_gsheet, get_team_folder_id
from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)
log = get_logger()


def run() -> None:
    #
    # Load inputs.
    #
    # Load garden dataset.
    ds_garden = paths.load_dataset("long_run_child_mortality")

    # Read table from garden dataset.
    tb = ds_garden["long_run_child_mortality"]
    tb_sel = ds_garden["long_run_child_mortality_selected"]
    tb_regions = ds_garden["long_run_child_mortality_regions"]
    tb_un_wpp = ds_garden["un_wpp_child_mortality"]
    tb_with_un_wpp = ds_garden["long_run_child_mortality_with_un_wpp"]
    tb_sel["child_mortality_rate"] = tb_sel["child_mortality_rate"].astype(float).round(2)
    # Export the table to a Google Sheet, only when EXPORT_GSHEET=1 is set.
    # Can only be run locally, not in prod or staging.
    # NOTE: Run this step with EXPORT_GSHEET=1 before merging, so the public sheet matches the data.
    if os.environ.get("EXPORT_GSHEET") == "1":
        team_folder_id = get_team_folder_id()
        sheet_url, sheet_id = export_table_to_gsheet(
            table=tb_sel,
            sheet_title="Long-run child mortality rate",
            update_existing=True,
            folder_id=team_folder_id,
            metadata_variables=["child_mortality_rate"],
            role="reader",
            general_access="anyone",
        )  # ty: ignore
        log.info(f"Google Sheet exported successfully. URL: {sheet_url}, ID: {sheet_id}")
    else:
        log.warning("Skipping Google Sheet export; set EXPORT_GSHEET=1 to export.")
    # Dropping columns we only want in the GSheet and not in grapher
    tb = tb.drop(columns=["source_url"])
    tb_sel = tb_sel.drop(columns=["source_url"])
    tb_with_un_wpp = tb_with_un_wpp.drop(columns=["source_url"])
    #
    # Save outputs.
    #
    # Create a new grapher dataset with the same metadata as the garden dataset.
    ds_grapher = paths.create_dataset(
        tables=[tb, tb_sel, tb_regions, tb_un_wpp, tb_with_un_wpp],
        check_variables_metadata=True,
        default_metadata=ds_garden.metadata,
    )

    # Save changes in the new grapher dataset.
    ds_grapher.save()
