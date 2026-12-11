"""Create the multidim of animal welfare laws, from its adjacent config file.

The statuses of chick culling and bullfighting embed each country's effective year (e.g. "Banned (2023)"), so this step
expands the colors of each plain status defined in the config into one entry per status-year value found in the data,
labeled with its plain status.
"""

import re

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)


def run() -> None:
    #
    # Load inputs.
    #
    # Load configuration from adjacent yaml file.
    config = paths.load_config()

    # Load grapher datasets of chick culling and bullfighting laws, and read their statuses.
    statuses = {
        "chick_culling": paths.load_dataset("chick_culling_laws").read("chick_culling_laws")["status"],
        "bullfighting": paths.load_dataset("bullfighting_laws").read("bullfighting_laws")["status"],
    }

    #
    # Process data.
    #
    # Expand the colors of each plain status into one entry per status-year value found in the data.
    for view in config["views"]:
        policy = view["dimensions"]["policy"]
        if policy not in statuses:
            continue
        color_scale = view["config"]["map"]["colorScale"]
        status_colors = color_scale["customCategoryColors"]
        plain_statuses = {value: re.sub(r" \(\d{4}\)$", "", value) for value in sorted(set(statuses[policy]))}
        error = f"Status values of {policy} do not match the statuses with a color defined in the config."
        assert set(plain_statuses.values()) == set(status_colors), error
        color_scale["customCategoryColors"] = {value: status_colors[plain] for value, plain in plain_statuses.items()}
        color_scale["customCategoryLabels"] = {value: plain for value, plain in plain_statuses.items()}

    #
    # Save outputs.
    #
    c = paths.create_chart(config=config)
    c.save()
