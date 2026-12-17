"""Create the multidim of live farmed animals."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Indicator of live animals, for each choice of "Per capita" (one view per animal).
LIVE_ANIMALS = {"false": "live_animals", "true": "live_animals_per_capita"}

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

# Color of each animal in the stacked view, so that an animal keeps its color when switching countries (otherwise colors
# are assigned in order to the animals that have data). Same colors as in the multidim of animals killed for food.
COLORS_STACKED = {
    "chickens": "#bc8e5a",
    "cattle": "#883039",
    "sheep": "#970046",
    "ducks": "#00847e",
    "goats": "#578145",
    "pigs": "#00295b",
    "geese": "#d73c50",
    "turkeys": "#b13507",
    "buffaloes": "#6d3e91",
    "rabbits": "#b16214",
    "other_land_animals": "#4c6a9c",
}

# Settings shared by all views.
COMMON = {"originUrl": "https://ourworldindata.org/animal-welfare", "entityType": "country"}
# Settings of the views of a single animal.
ONE_ANIMAL = {
    **COMMON,
    "hasMapTab": True,
    "map": {"colorScale": {"baseColorScheme": "OrRd"}},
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
    views = []

    # Views of each live animal.
    for per_capita, indicator in LIVE_ANIMALS.items():
        for column in tb.columns:
            if tb[column].metadata.original_short_name != indicator:
                continue
            animal = tb[column].metadata.dimensions["animal"]
            # Other land animals have no view of their own (they are only needed to build the stacked view).
            if animal == "other_land_animals":
                continue
            views.append(
                {
                    "dimensions": {"animal": animal, "per_capita": per_capita},
                    "indicators": {"y": [{"catalogPath": f"live_animals#{indicator}__animal_{animal}"}]},
                    "config": ONE_ANIMAL,
                }
            )

    # Views that stack land animals.
    for per_capita, indicator in LIVE_ANIMALS.items():
        title = f"{TITLE_STACKED}{' per person' if per_capita == 'true' else ''}"
        views.append(
            {
                "dimensions": {"animal": "land_animals_stacked", "per_capita": per_capita},
                "indicators": {
                    "y": [
                        {
                            "catalogPath": f"live_animals_stacked#{indicator}__animal_{animal}",
                            "display": {"color": COLORS_STACKED[animal]},
                        }
                        for animal in LAND_ANIMALS_STACKED
                    ]
                },
                "config": {
                    **ONE_COUNTRY,
                    "title": title,
                    "subtitle": SUBTITLE_STACKED,
                    "chartTypes": ["StackedArea"],
                    "hasMapTab": False,
                    "hideRelativeToggle": False,
                    # By default, a stacked chart only shows the years when every animal has data.
                    "missingDataStrategy": "show",
                },
                "metadata": {
                    "presentation": {"title_public": title},
                    "description_short": SUBTITLE_STACKED,
                    "description_from_producer": "",
                },
            }
        )

    config["views"] = views

    #
    # Save outputs.
    #
    c = paths.create_chart(config=config)
    c.save()
