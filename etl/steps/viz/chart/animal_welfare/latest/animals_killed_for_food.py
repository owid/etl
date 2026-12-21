"""Create the multidim of animals killed for food, based on production or on consumption."""

from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Indicator of land animals killed for meat, for each choice of "Based on" and "Per capita" (one view per animal).
LAND_ANIMALS_KILLED = {
    "production": {"false": "land_animals_killed", "true": "land_animals_killed_per_capita"},
    "consumption": {
        "false": "land_animals_killed_based_on_consumption",
        "true": "land_animals_killed_based_on_consumption_per_capita",
    },
}
# Indicator of chickens killed for eggs, for each choice of "Based on" and "Per capita".
CHICKENS_KILLED_FOR_EGGS = {
    "production": {"false": "chickens_killed_for_eggs", "true": "chickens_killed_for_eggs_per_capita"},
    "consumption": {
        "false": "chickens_killed_for_eggs_based_on_consumption",
        "true": "chickens_killed_for_eggs_based_on_consumption_per_capita",
    },
}
# Indicator of fish and crustaceans, for each choice of "Animal" and "Per capita". They are only counted where they
# are killed, and each one is estimated as a range (a midpoint, an upper limit, and a lower limit).
FISH_AND_CRUSTACEANS = {
    "wild_caught_fish": {"false": "wild_caught_fish", "true": "wild_caught_fish_per_capita"},
    "farmed_fish": {"false": "farmed_fish", "true": "farmed_fish_per_capita"},
    "farmed_crustaceans": {"false": "farmed_crustaceans", "true": "farmed_crustaceans_per_capita"},
    # NOTE: These fish are also included in wild-caught fish, so they are not shown next to other animals.
    # They only have world totals, and no values per person.
    "fish_for_fishmeal_and_oil": {"false": "wild_caught_fish_for_fishmeal_and_fish_oil"},
}

# Land animals stacked, from bottom to top (as in our chart of land animals slaughtered for meat).
LAND_ANIMALS_STACKED = [
    "chickens",
    "ducks",
    "pigs",
    "geese",
    "sheep",
    "rabbits",
    "turkeys",
    "goats",
    "cattle",
    "other_land_animals",
]

# Color of each animal in the stacked views, so that an animal keeps its color when switching views (otherwise colors
# are assigned in order to the animals that have data). Same colors as in the multidim of live farmed animals.
COLORS_STACKED = {
    "chickens": "#bc8e5a",
    "ducks": "#00847e",
    "pigs": "#00295b",
    "geese": "#d73c50",
    "sheep": "#970046",
    "rabbits": "#b16214",
    "turkeys": "#b13507",
    "goats": "#578145",
    "cattle": "#883039",
    "other_land_animals": "#4c6a9c",
}

# Fish and crustaceans shown next to land animals (as bars) in the view of land and aquatic animals.
FISH_AND_CRUSTACEANS_NEXT_TO_LAND_ANIMALS = ["wild_caught_fish", "farmed_fish", "farmed_crustaceans"]

# Settings shared by all views.
COMMON = {"originUrl": "https://ourworldindata.org/animal-welfare", "entityType": "country"}
# Colors of the maps.
MAP = {"colorScale": {"baseColorScheme": "OrRd"}}
# Settings of the views of a single animal.
ONE_ANIMAL = {
    **COMMON,
    "hasMapTab": True,
    "map": MAP,
    "chartTypes": ["LineChart", "DiscreteBar", "SlopeChart"],
    "hideRelativeToggle": False,
}
# Settings of the views that show several lines, areas or bars for one country at a time.
ONE_COUNTRY = {**COMMON, "addCountryMode": "change-country", "selectedEntityNames": ["World"]}

# Colors of the midpoint and of the limits of each range, as in our charts on wild-caught and farmed fish.
COLOR_MIDPOINT = "#ae2032"
COLOR_LIMITS = "#716b6c"

# Titles of the views of fish and crustaceans.
TITLES_FISH = {
    "wild_caught_fish": "Wild-caught fish killed for food",
    "farmed_fish": "Farmed fish killed for food",
    "farmed_crustaceans": "Farmed crustaceans killed for food",
    "fish_for_fishmeal_and_oil": "Wild fish caught for fishmeal and fish oil",
}
# Subtitles of the views of fish and crustaceans.
SUBTITLES_FISH = {
    # Same subtitle as our chart of fishes caught from the wild (countries only have an average of several years).
    "wild_caught_fish": "This data does not include unrecorded fish capture, such as fish caught illegally and those"
    " caught as bycatch and discarded. Data for countries and regions is based on the average tonnage of annual catch"
    " from 2003 to 2022, and estimated mean weights for fish species.",
    # Same subtitles as our charts of farmed fish and of farmed crustaceans.
    "farmed_fish": "This data does not include crustaceans, wild-caught fish, on-farm mortalities, or farmed fish used"
    " as bait.",
    "farmed_crustaceans": "The data includes farmed crustaceans such as shrimps, crabs, lobsters, prawns, and crayfish.",
    "fish_for_fishmeal_and_oil": "Fishmeal and fish oil are mostly used as feed on fish and shrimp farms.",
}
# Footnotes of the views of fish and crustaceans, which explain their three lines (as in our charts of each of them).
NOTES_FISH = {
    "wild_caught_fish": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint values (also"
    " shown in the map), which are the average of those bounds. Fishcount rounds small estimates to the closest million,"
    " and shows values below 500,000 as “< 1 million”; for those, we use a lower bound of zero, an upper bound of"
    " 500,000, and a midpoint of 250,000.",
    "farmed_fish": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint values (also shown"
    " in the map), which are the average of those bounds. Fishcount rounds small estimates to the closest million, and"
    " shows values below 500,000 as “< 1 million”; for those, we use a lower bound of zero, an upper bound of 500,000,"
    " and a midpoint of 250,000.",
    "farmed_crustaceans": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint values (also"
    " shown in the map), which are the average of those bounds. Fishcount rounds small estimates to the closest million,"
    " and shows values below 500,000 as “< 1 million”; for those, we use a lower bound of zero, an upper bound of"
    " 500,000, and a midpoint of 250,000.",
    # There is no map of fishmeal and fish oil (they only have world totals).
    "fish_for_fishmeal_and_oil": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint"
    " values, which are the average of those bounds.",
}

# Footnote of the views of land animals killed for meat, based on consumption.
NOTE_MEAT_CONSUMPTION = (
    "If a country consumes more than it produces, the extra is estimated using an average meat per animal in exporting"
    " countries. The data includes animals whose meat is not consumed, but wasted."
)
# End of the source line of the views of chickens killed for eggs (as in our chart of chickens killed in egg production).
METHODOLOGY_EGGS = " following methodology by Faunalytics"
# Footnote of the views of chickens killed for eggs (as in our chart of chickens killed in egg production).
NOTE_EGGS = (
    "The estimate does not account for the reduction in male chicks killed due to in-ovo sexing in countries like"
    " Germany and France."
)

# Titles and subtitles of the stacked views (as in the views of each land animal).
TITLES_STACKED = {
    "production": "Land animals killed for meat production",
    "consumption": "Land animals killed for meat consumption",
}
SUBTITLES_STACKED = {
    "production": "Animals are attributed to the country where they are killed, not where their meat is consumed.",
    "consumption": "Animals are attributed to the country where the meat is consumed, not where they are killed.",
}
# Key points of the data pages of the stacked views (as in the views of all land animals). Otherwise, a data page shows
# the text of the first indicator of its view (here, chickens).
DESCRIPTION_KEYS_STACKED = {
    "production": [
        "Additional deaths that happen during meat and dairy production prior to the slaughter, for example due to"
        " disease or accidents, are not included."
    ],
    "consumption": [],
}

# Title, subtitle, footnote, and key points of the view of land and aquatic animals.
TITLE_LAND_AND_AQUATIC = "Animals killed for food"
SUBTITLE_LAND_AND_AQUATIC = (
    "Animals are attributed to the country where they are killed, not where the food is consumed. Fish and crustaceans"
    " are shown as the midpoint of their estimated range."
)
# As the note of the static chart of land animals killed for food (with the name the chickens have here).
NOTE_LAND_AND_AQUATIC = (
    "Chickens killed for eggs include male chickens, most culled soon after hatching, and laying hens. Some are later"
    " sold for meat, so adding up the numbers would count those chickens twice."
)
DESCRIPTION_KEY_LAND_AND_AQUATIC = [
    "This chart does not include wild-caught crustaceans. According to one estimate by"
    " [Rethink Priorities](https://rethinkpriorities.org/research-area/shrimp-the-animals-most-commonly-used-and-killed-for-food-production/),"
    " around 25 trillion shrimps and prawns were caught from the wild in 2020, with a range of 6.5 to"
    " 66 trillion.",
    "This chart does not include farmed insects. According to one estimate by"
    " [Rethink Priorities](https://rethinkpriorities.org/research-area/insects-raised-for-food-and-feed/),"
    " 1 to 1.2 trillion insects are raised on farms each year. People eat some of them, and others"
    " are used as feed for livestock, farmed fish, and pets. The countries that farm the most insects"
    " are Thailand, France, South Africa, China, Canada, and the United States.",
]
# Names of the bars of fish and crustaceans in the view of land and aquatic animals.
FISH_BAR_NAMES = {
    "wild_caught_fish": "Wild-caught fish",
    "farmed_fish": "Farmed fish",
    "farmed_crustaceans": "Farmed crustaceans",
}


# Source line of a chart of our own estimate (a data page already adds "with major processing by Our World in Data").
def source_line(tb: Table, column: str) -> str:
    years = [
        origin.date_published[:4]
        for origin in tb[column].metadata.origins
        if origin.producer == "Food and Agriculture Organization of the United Nations"
    ]
    assert years, f"No FAOSTAT data found among the origins of {column}."

    return f"Food and Agriculture Organization of the United Nations ({max(years)}); calculations by Our World in Data"


def run() -> None:
    #
    # Load inputs.
    #
    # Load configuration from adjacent yaml file.
    config = paths.load_config()

    # Load grapher dataset of animals used for food, and read the metadata of its tables of animals killed.
    ds = paths.load_dataset("animals_used_for_food")
    tb_land = ds.read("land_animals_killed", load_data=False)
    tb_eggs = ds.read("chickens_killed_for_eggs", load_data=False)
    tb_fish = ds.read("fish_and_crustaceans_killed", load_data=False)

    #
    # Process data.
    #
    views = []

    # Views of each land animal killed for meat.
    for based_on, indicators in LAND_ANIMALS_KILLED.items():
        for per_capita, indicator in indicators.items():
            for column in tb_land.columns:
                if tb_land[column].metadata.original_short_name != indicator:
                    continue
                animal = tb_land[column].metadata.dimensions["animal"]
                # Other land animals have no view of their own (they are only needed to build the stacked view).
                if animal == "other_land_animals":
                    continue
                views.append(
                    {
                        "dimensions": {
                            "animal": "chickens_meat" if animal == "chickens" else animal,
                            "based_on": based_on,
                            "per_capita": per_capita,
                        },
                        "indicators": {"y": [{"catalogPath": f"land_animals_killed#{indicator}__animal_{animal}"}]},
                        "config": {
                            **ONE_ANIMAL,
                            **(
                                {"sourceDesc": source_line(tb_land, column), "note": NOTE_MEAT_CONSUMPTION}
                                if based_on == "consumption"
                                else {}
                            ),
                        },
                    }
                )

    # Views of chickens killed for eggs.
    for based_on, indicators in CHICKENS_KILLED_FOR_EGGS.items():
        for per_capita, indicator in indicators.items():
            views.append(
                {
                    "dimensions": {"animal": "chickens_eggs", "based_on": based_on, "per_capita": per_capita},
                    "indicators": {"y": [{"catalogPath": f"chickens_killed_for_eggs#{indicator}"}]},
                    "config": {
                        **ONE_ANIMAL,
                        "note": NOTE_EGGS,
                        "sourceDesc": source_line(tb_eggs, indicator) + METHODOLOGY_EGGS,
                    },
                }
            )

    # Views of fish and crustaceans, which show the estimated range as three lines.
    for animal, indicators in FISH_AND_CRUSTACEANS.items():
        for per_capita, indicator in indicators.items():
            views.append(
                {
                    "dimensions": {"animal": animal, "based_on": "production", "per_capita": per_capita},
                    "indicators": {
                        "y": [
                            {
                                "catalogPath": f"fish_and_crustaceans_killed#{indicator}__estimate_midpoint",
                                "display": {"color": COLOR_MIDPOINT},
                            },
                            {
                                "catalogPath": f"fish_and_crustaceans_killed#{indicator}__estimate_upper_limit",
                                "display": {"color": COLOR_LIMITS},
                            },
                            {
                                "catalogPath": f"fish_and_crustaceans_killed#{indicator}__estimate_lower_limit",
                                "display": {"color": COLOR_LIMITS},
                            },
                        ]
                    },
                    "config": {
                        **ONE_COUNTRY,
                        "title": f"{TITLES_FISH[animal]}{' per person' if per_capita == 'true' else ''}",
                        "subtitle": SUBTITLES_FISH[animal],
                        "note": NOTES_FISH[animal],
                        # The map shows the midpoint (the first indicator). Fish for fishmeal and oil only have world
                        # totals, so their map would be empty.
                        "hasMapTab": animal != "fish_for_fishmeal_and_oil",
                        **({"map": MAP} if animal != "fish_for_fishmeal_and_oil" else {}),
                    },
                }
            )

    # Views that stack land animals.
    for based_on, indicators in LAND_ANIMALS_KILLED.items():
        for per_capita, indicator in indicators.items():
            title = f"{TITLES_STACKED[based_on]}{' per person' if per_capita == 'true' else ''}"
            views.append(
                {
                    "dimensions": {"animal": "land_animals_stacked", "based_on": based_on, "per_capita": per_capita},
                    "indicators": {
                        "y": [
                            {
                                "catalogPath": f"land_animals_killed#{indicator}__animal_{animal}",
                                "display": {"color": COLORS_STACKED[animal]},
                            }
                            for animal in LAND_ANIMALS_STACKED
                        ]
                    },
                    "config": {
                        **ONE_COUNTRY,
                        "title": title,
                        "subtitle": SUBTITLES_STACKED[based_on],
                        # All stacked animals come from the same sources, so the first one gives the source line.
                        **(
                            {
                                "sourceDesc": source_line(tb_land, f"{indicator}__animal_{LAND_ANIMALS_STACKED[0]}"),
                                "note": NOTE_MEAT_CONSUMPTION,
                            }
                            if based_on == "consumption"
                            else {}
                        ),
                        "chartTypes": ["StackedArea"],
                        "hasMapTab": False,
                        "hideRelativeToggle": False,
                        # By default, a stacked chart only shows the years when every animal has data.
                        "missingDataStrategy": "show",
                    },
                    "metadata": {
                        "presentation": {"title_public": title},
                        "description_short": SUBTITLES_STACKED[based_on],
                        "description_key": DESCRIPTION_KEYS_STACKED[based_on],
                        "description_from_producer": "",
                    },
                }
            )

    # Views that show land and aquatic animals side by side, as bars: the land animals of the stacked view (where the
    # smaller ones are added up as other land animals), chickens killed for eggs, and the midpoint of fish and
    # crustaceans. They are based on production, since fish and crustaceans have no numbers based on consumption.
    # NOTE: Chickens killed for eggs are never stacked with other animals, since laying hens are also counted among the
    # chickens slaughtered for meat.
    for per_capita, indicator in LAND_ANIMALS_KILLED["production"].items():
        title = f"{TITLE_LAND_AND_AQUATIC}{' per person' if per_capita == 'true' else ''}"
        chickens_eggs = f"chickens_killed_for_eggs#{CHICKENS_KILLED_FOR_EGGS['production'][per_capita]}"
        fish_midpoints = {
            animal: f"fish_and_crustaceans_killed#{FISH_AND_CRUSTACEANS[animal][per_capita]}__estimate_midpoint"
            for animal in FISH_AND_CRUSTACEANS_NEXT_TO_LAND_ANIMALS
        }
        bars = [
            *[(tb_land, f"land_animals_killed#{indicator}__animal_{animal}") for animal in LAND_ANIMALS_STACKED],
            (tb_eggs, chickens_eggs),
            *[(tb_fish, catalog_path) for catalog_path in fish_midpoints.values()],
        ]
        # Name the bars of chickens and of fish and crustaceans.
        displays = {
            f"land_animals_killed#{indicator}__animal_chickens": {"name": "Chickens (meat)"},
            chickens_eggs: {"name": "Chickens (eggs)"},
            **{catalog_path: {"name": FISH_BAR_NAMES[animal]} for animal, catalog_path in fish_midpoints.items()},
        }
        # NOTE: A data page lists only the sources of the first indicator of its view (chickens), so list those of
        # all indicators, once each (some come in several snapshots of the same data product).
        # Remove this once https://github.com/owid/owid-grapher/issues/7626 is fixed.
        origins = {}
        for tb, catalog_path in bars:
            for origin in tb[catalog_path.split("#")[-1]].metadata.origins:
                origins.setdefault((origin.producer, origin.title), origin)
        views.append(
            {
                "dimensions": {
                    "animal": "land_and_aquatic_animals",
                    "based_on": "production",
                    "per_capita": per_capita,
                },
                "indicators": {
                    "y": [
                        # Let each bar show the latest value of up to 5 years earlier, since fish and crustaceans have
                        # no data for the latest years.
                        {"catalogPath": catalog_path, "display": {"tolerance": 5, **displays.get(catalog_path, {})}}
                        for _, catalog_path in bars
                    ]
                },
                "config": {
                    **ONE_COUNTRY,
                    "title": title,
                    "subtitle": SUBTITLE_LAND_AND_AQUATIC,
                    "note": NOTE_LAND_AND_AQUATIC,
                    "hasMapTab": False,
                    # Only bars: as lines, the animals are either flat at zero (on a linear scale) or tangled (on a
                    # log scale), and each one has its own view.
                    "chartTypes": ["DiscreteBar"],
                },
                "metadata": {
                    "presentation": {"title_public": title},
                    "description_short": SUBTITLE_LAND_AND_AQUATIC,
                    "description_key": DESCRIPTION_KEY_LAND_AND_AQUATIC,
                    "description_from_producer": "",
                    # Chickens killed in egg production are our own estimate.
                    "processing_level": "major",
                    "origins": [origin.to_dict() for origin in origins.values()],
                },
            }
        )

    config["views"] = views

    #
    # Save outputs.
    #
    c = paths.create_chart(config=config)
    c.save()
