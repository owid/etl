"""Create the multidim of live farmed animals."""

from etl.helpers import PathFinder
from etl.viz.chart.model.view import View

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Indicators of live animals, in total and per person (each with one column per animal).
LIVE_ANIMALS = {"live_animals": "false", "live_animals_per_capita": "true"}

# Live land animals stacked, from bottom to top (from the most to the least numerous).
LAND_ANIMALS_STACKED = [
    "chickens",
    "cattle",
    "sheep",
    "ducks",
    "goats",
    "pigs",
    "geese",
    "turkeys",
    "buffaloes",
    "rabbits",
    "other_land_animals",
]

# Settings shared by all views.
COMMON = {"originUrl": "https://ourworldindata.org/animal-welfare", "entityType": "country"}
# Settings of the views of a single animal.
ONE_ANIMAL = {
    **COMMON,
    "hasMapTab": True,
    "chartTypes": ["LineChart", "DiscreteBar", "SlopeChart"],
    "hideRelativeToggle": False,
}
# Settings of the views that show several areas for one country at a time.
ONE_COUNTRY = {**COMMON, "addCountryMode": "change-country", "selectedEntityNames": ["World"]}

# Title and subtitle of the stacked view (the subtitle is that of the indicator of all land animals).
TITLE_STACKED = "Live land animals"
SUBTITLE_STACKED = (
    "Number of farmed land animals alive at a given time of the year. This is different from the number of animals "
    "killed in a given year."
)


def title_stacked(view: View) -> str:
    return f"{TITLE_STACKED}{' per person' if view.dimensions['per_capita'] == 'true' else ''}"


def run() -> None:
    #
    # Load inputs.
    #
    # Load configuration from adjacent yaml file.
    config = paths.load_config()

    # Load grapher dataset of animals used for food, and read the metadata of its table of live animals.
    tb = paths.load_dataset("animals_used_for_food").read("live_animals", load_data=False)

    #
    # Process data.
    #
    # Turn the indicators in total and per person into one indicator with a "per_capita" dimension, so that the chart
    # can be expanded from the table.
    for column in tb.columns:
        meta = tb[column].metadata
        if not meta.dimensions:
            continue
        assert meta.original_short_name in LIVE_ANIMALS, f"Unexpected indicator {meta.original_short_name}."
        meta.dimensions = {**meta.dimensions, "per_capita": LIVE_ANIMALS[meta.original_short_name]}
        meta.original_short_name = "live_animals"

    # Create one view for each animal, in total and per person.
    c = paths.create_chart(
        config=config,
        tb=tb,
        indicator_names="live_animals",
        dimensions=["animal", "per_capita"],
        common_view_config=ONE_ANIMAL,
    )

    # Add the views that stack land animals.
    c.group_views(
        [
            {
                "dimension": "animal",
                "choices": LAND_ANIMALS_STACKED,
                "choice_new_slug": "land_animals_stacked",
                "view_config": {
                    **ONE_COUNTRY,
                    "title": title_stacked,
                    "subtitle": SUBTITLE_STACKED,
                    "chartTypes": ["StackedArea"],
                    "hasMapTab": False,
                    "hideRelativeToggle": False,
                    # By default, a stacked chart only shows the years when every animal has data.
                    "missingDataStrategy": "show",
                },
                "view_metadata": {
                    "presentation": {"title_public": title_stacked},
                    "description_short": SUBTITLE_STACKED,
                    "description_from_producer": "",
                },
            }
        ]
    )

    # Other land animals have no view of their own (they are only needed to build the stacked view).
    c.drop_views({"animal": "other_land_animals"})

    #
    # Save outputs.
    #
    c.save()
