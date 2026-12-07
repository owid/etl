"""Create the multidim of animals killed for food, based on production or on consumption."""

from typing import Any

from owid.catalog import Table, VariableMeta

from etl.helpers import PathFinder
from etl.viz.chart.model.view import Indicator, View

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Choices of "Based on" and "Per capita" of an indicator, given by the suffix of its name.
SUFFIXES = {
    "": ("production", "false"),
    "_per_capita": ("production", "true"),
    "_based_on_consumption": ("consumption", "false"),
    "_based_on_consumption_per_capita": ("consumption", "true"),
}

# Animal of each indicator of fish and crustaceans. They are only counted where they are killed, and each one is
# estimated as a range (a midpoint, an upper limit, and a lower limit).
FISH_AND_CRUSTACEANS = {
    "wild_caught_fish": "wild_caught_fish",
    "farmed_fish": "farmed_fish",
    "farmed_crustaceans": "farmed_crustaceans",
    # NOTE: These fish are also included in wild-caught fish, so they are not shown next to other animals.
    # They only have world totals, and no values per person.
    "wild_caught_fish_for_fishmeal_and_fish_oil": "fish_for_fishmeal_and_oil",
}

# Land animals stacked, from bottom to top (as in our chart of land animals slaughtered for meat).
LAND_ANIMALS_STACKED = [
    "chickens_meat",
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

# Fish and crustaceans shown next to land animals (as bars) in the view of land and aquatic animals.
FISH_AND_CRUSTACEANS_NEXT_TO_LAND_ANIMALS = ["wild_caught_fish", "farmed_fish", "farmed_crustaceans"]

# Settings shared by all views.
COMMON = {"originUrl": "https://ourworldindata.org/animal-welfare", "entityType": "country"}
# Settings of the views of a single animal.
ONE_ANIMAL = {
    **COMMON,
    "hasMapTab": True,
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
    " shown in the map), which are the average of those bounds.",
    "farmed_fish": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint values (also shown"
    " in the map), which are the average of those bounds. Figures below 1 million are assigned a value of 500,000 fish.",
    "farmed_crustaceans": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint values (also"
    " shown in the map), which are the average of those bounds.",
    # There is no map of fishmeal and fish oil (they only have world totals).
    "fish_for_fishmeal_and_oil": "Due to large uncertainties, the chart shows upper and lower bounds, and midpoint"
    " values, which are the average of those bounds.",
}

# Footnote of the views of land animals killed for meat, based on consumption.
NOTE_MEAT_CONSUMPTION = (
    "Imported meat is assumed to come from animals that yield as much meat as the local ones. The data includes"
    " animals whose meat is not consumed, but wasted."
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
# Names of the bars of chickens and of fish and crustaceans in the view of land and aquatic animals.
BAR_NAMES = {
    "chickens_meat": "Chickens (meat)",
    "chickens_eggs": "Chickens (eggs)",
    "wild_caught_fish": "Wild-caught fish",
    "farmed_fish": "Farmed fish",
    "farmed_crustaceans": "Farmed crustaceans",
}


def set_dimensions(tb: Table, column: str, base: str, animal: str) -> None:
    """Give a column the dimensions of the chart, and the indicator name all columns share, to expand the chart."""
    meta = tb[column].metadata
    based_on, per_capita = SUFFIXES[(meta.original_short_name or column).removeprefix(base)]
    meta.dimensions = {"animal": animal, "based_on": based_on, "per_capita": per_capita}
    meta.original_short_name = "animals_killed"


def per_person(view: View) -> str:
    return " per person" if view.dimensions["per_capita"] == "true" else ""


def title_stacked(view: View) -> str:
    return TITLES_STACKED[view.dimensions["based_on"]] + per_person(view)


def title_land_and_aquatic(view: View) -> str:
    return TITLE_LAND_AND_AQUATIC + per_person(view)


def column_metadata(indicator: Indicator, tables: dict[str, Table]) -> VariableMeta:
    """Metadata of the column of an indicator of a view."""
    table, column = indicator.catalogPath.split("/")[-1].split("#")
    return tables[table][column].metadata


def source_line(view: View, tables: dict[str, Table]) -> str:
    """Source line of a view of our own estimate (a data page already adds "with major processing by Our World in Data")."""
    years = [
        origin.date_published[:4]
        for origin in column_metadata(view.indicators.y[0], tables).origins
        if origin.producer == "Food and Agriculture Organization of the United Nations"
    ]
    assert years, f"No FAOSTAT data found among the origins of view {view.dimensions}."

    return f"Food and Agriculture Organization of the United Nations ({max(years)}); calculations by Our World in Data"


def all_origins(view: View, tables: dict[str, Table]) -> list[dict[str, Any]]:
    """Origins of all indicators of a view, once each (some come in several snapshots of the same data product)."""
    origins = {}
    for indicator in view.indicators.y:
        for origin in column_metadata(indicator, tables).origins:
            origins.setdefault((origin.producer, origin.title), origin)

    return [origin.to_dict() for origin in origins.values()]


def run() -> None:
    #
    # Load inputs.
    #
    # Load configuration from adjacent yaml file.
    config = paths.load_config()

    # Load grapher dataset of animals used for food, and read the metadata of its tables of animals killed.
    ds = paths.load_dataset("animals_used_for_food")
    tables = {
        name: ds.read(name, load_data=False)
        for name in ["land_animals_killed", "chickens_killed_for_eggs", "fish_and_crustaceans_killed"]
    }
    tb_land, tb_eggs, tb_fish = tables.values()

    #
    # Process data.
    #
    # Give all indicators of animals killed the same dimensions (animal, based on, and per capita), so that the chart
    # can be expanded from them.
    for column in tb_land.columns:
        if tb_land[column].metadata.dimensions:
            animal = tb_land[column].metadata.dimensions["animal"]
            set_dimensions(tb_land, column, "land_animals_killed", "chickens_meat" if animal == "chickens" else animal)
    for column in tb_eggs.columns:
        if column.startswith("chickens_killed_for_eggs"):
            set_dimensions(tb_eggs, column, "chickens_killed_for_eggs", "chickens_eggs")
    # Of fish and crustaceans, only the midpoints are expanded (the limits are added to their views below).
    midpoints = [column for column in tb_fish.columns if column.endswith("__estimate_midpoint")]
    for column in midpoints:
        indicator = tb_fish[column].metadata.original_short_name.removesuffix("_per_capita")
        set_dimensions(tb_fish, column, indicator, FISH_AND_CRUSTACEANS[indicator])

    # Create one view for each animal and choice of "Based on" and "Per capita".
    c = paths.create_chart(
        config=config,
        tb=[tb_land, tb_eggs, tb_fish[midpoints]],
        indicator_names="animals_killed",
        dimensions=["animal", "based_on", "per_capita"],
        common_view_config=[ONE_ANIMAL, ONE_ANIMAL, ONE_COUNTRY],
    )

    # Add the views that combine several animals.
    c.group_views(
        [
            # Land animals, stacked.
            {
                "dimension": "animal",
                "choices": LAND_ANIMALS_STACKED,
                "choice_new_slug": "land_animals_stacked",
                "view_config": {
                    **ONE_COUNTRY,
                    "title": title_stacked,
                    "subtitle": lambda view: SUBTITLES_STACKED[view.dimensions["based_on"]],
                    "chartTypes": ["StackedArea"],
                    "hasMapTab": False,
                    "hideRelativeToggle": False,
                    # By default, a stacked chart only shows the years when every animal has data.
                    "missingDataStrategy": "show",
                },
                "view_metadata": {
                    "presentation": {"title_public": title_stacked},
                    "description_short": lambda view: SUBTITLES_STACKED[view.dimensions["based_on"]],
                    "description_key": lambda view: DESCRIPTION_KEYS_STACKED[view.dimensions["based_on"]],
                    "description_from_producer": "",
                },
            },
            # Land and aquatic animals side by side, as bars: the land animals of the stacked view (where the smaller
            # ones are added up as other land animals), chickens killed for eggs, and the midpoint of fish and
            # crustaceans.
            # NOTE: Chickens killed for eggs are never stacked with other animals, since laying hens are also counted
            # among the chickens slaughtered for meat.
            {
                "dimension": "animal",
                "choices": LAND_ANIMALS_STACKED + ["chickens_eggs"] + FISH_AND_CRUSTACEANS_NEXT_TO_LAND_ANIMALS,
                "choice_new_slug": "land_and_aquatic_animals",
                "view_config": {
                    **ONE_COUNTRY,
                    "title": title_land_and_aquatic,
                    "subtitle": SUBTITLE_LAND_AND_AQUATIC,
                    "note": NOTE_LAND_AND_AQUATIC,
                    "hasMapTab": False,
                    # Only bars: as lines, the animals are either flat at zero (on a linear scale) or tangled (on a
                    # log scale), and each one has its own view.
                    "chartTypes": ["DiscreteBar"],
                },
                "view_metadata": {
                    "presentation": {"title_public": title_land_and_aquatic},
                    "description_short": SUBTITLE_LAND_AND_AQUATIC,
                    "description_key": DESCRIPTION_KEY_LAND_AND_AQUATIC,
                    "description_from_producer": "",
                    # Chickens killed in egg production are our own estimate.
                    "processing_level": "major",
                    # NOTE: A data page lists only the sources of the first indicator of its view (chickens), so list
                    # those of all indicators. Remove this once https://github.com/owid/owid-grapher/issues/7626 is fixed.
                    "origins": lambda view: all_origins(view, tables),
                },
            },
        ]
    )

    # Other land animals have no view of their own (they are only needed to build the stacked view), and the view of
    # land and aquatic animals is only based on production (fish and crustaceans have no numbers based on consumption).
    c.drop_views([{"animal": "other_land_animals"}, {"animal": "land_and_aquatic_animals", "based_on": "consumption"}])

    # Adjust the views of each kind of animal.
    for view in c.views:
        animal, based_on = view.dimensions["animal"], view.dimensions["based_on"]
        if animal in TITLES_FISH:
            # Show the estimated range as three lines: the midpoint (also shown in the map) and its two limits.
            midpoint = view.indicators.y[0]
            midpoint.display = {"color": COLOR_MIDPOINT}
            view.indicators.y += [
                Indicator(
                    catalogPath=midpoint.catalogPath.replace("__estimate_midpoint", f"__estimate_{limit}"),
                    display={"color": COLOR_LIMITS},
                )
                for limit in ["upper_limit", "lower_limit"]
            ]
            view.config = {
                **view.config,
                "title": TITLES_FISH[animal] + per_person(view),
                "subtitle": SUBTITLES_FISH[animal],
                "note": NOTES_FISH[animal],
                # Fish for fishmeal and oil only have world totals, so their map would be empty.
                "hasMapTab": animal != "fish_for_fishmeal_and_oil",
            }
        elif animal == "land_and_aquatic_animals":
            # Let each bar show the latest value of up to 5 years earlier, since fish and crustaceans have no data for
            # the latest years. Name the bars of chickens and of fish and crustaceans.
            for indicator in view.indicators.y:
                name = BAR_NAMES.get(column_metadata(indicator, tables).dimensions["animal"])
                indicator.display = {"tolerance": 5, **({"name": name} if name else {})}
        elif animal == "chickens_eggs":
            view.config = {**view.config, "note": NOTE_EGGS, "sourceDesc": source_line(view, tables) + METHODOLOGY_EGGS}
        elif based_on == "consumption":
            view.config = {**view.config, "note": NOTE_MEAT_CONSUMPTION, "sourceDesc": source_line(view, tables)}

    #
    # Save outputs.
    #
    c.save()
