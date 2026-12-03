"""Create the handwashing facilities multidim from the WHO/UNICEF JMP household data."""

from shared import MAP_SHARE_GOOD, build_views, sanity_check_stack

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Service-level choice slug -> JMP indicator code, whether a higher value is good, whether the "number of
# people not using" indicator exists for it, and the phrase and definition used in its urban vs. rural WYSK.
# Shares with limited or no facilities go above 90% in some countries, so the bad levels use the full 0-100%
# scale. Definitions follow the JMP hygiene ladder (https://washdata.org/topics/hygiene).
LEVELS = {
    "basic": {
        "code": "hyg_bas",
        "good": True,
        "has_without": True,
        "phrase": "have basic handwashing facilities",
        "definition": "Having basic handwashing facilities means that people have a handwashing facility at home with soap and water.",
    },
    "limited": {
        "code": "hyg_lim",
        "good": False,
        "map_share_bad": MAP_SHARE_GOOD,
        "phrase": "have limited handwashing facilities",
        "definition": "Having limited handwashing facilities means that people have a handwashing facility at home that lacks soap, water, or both.",
    },
    "no_facility": {
        "code": "hyg_nfac",
        "good": False,
        "map_share_bad": MAP_SHARE_GOOD,
        "phrase": "have no handwashing facility",
        "definition": "Having no handwashing facility means that there is no handwashing facility at home.",
    },
}

# Why handwashing matters, after UNICEF (https://www.unicef.org/wash/hygiene, https://www.unicef.org/wash/handwashing).
RATIONALE = "Handwashing with soap and water protects against a range of diseases, including pneumonia and diarrhea. It is a highly effective public health measure."

# Bullets shared by all urban vs. rural scatter views. There is no use vs. access bullet: the JMP measures
# handwashing facilities by whether they are available at home.
SCATTER = {
    "rationale": RATIONALE,
    "service": "hygiene service",
    "closing": [
        "This data is provided by the WHO/UNICEF Joint Monitoring Programme for Water Supply, Sanitation and Hygiene (JMP). They compile data from nationally representative household surveys and censuses, administrative data, and service provider data. To learn more, see the [JMP Methodology](https://washdata.org/topics/methods/data-sources).",
    ],
}

# The comparison view stacks the three rungs of the ladder, which add up to 100%.
COMPARISON = {
    "stack": {
        "basic": ("Basic (with soap and water)", "#91bfdb"),
        "limited": ("Limited (without soap or water)", "#ffffbf"),
        "no_facility": ("No facility", "#fc8d59"),
    },
    "title": {
        "share_of_population": "Share of population using different levels of handwashing facilities",
        "number_using": "People using different levels of handwashing facilities",
    },
    "subtitle": {
        "share_of_population": "Share of the population with [basic handwashing facilities](#dod:basic-handwashing) (with soap and water), [limited handwashing facilities](#dod:limited-handwashing) (without soap or water), or [no handwashing facilities](#dod:no_handwashing) at home.",
        "number_using": "Number of people with [basic handwashing facilities](#dod:basic-handwashing) (with soap and water), [limited handwashing facilities](#dod:limited-handwashing) (without soap or water), or [no handwashing facilities](#dod:no_handwashing) at home.",
    },
    "description_key": [
        RATIONALE,
        "The JMP ranks hygiene services on a ladder of three levels. Basic means a handwashing facility at home with soap and water. Limited means a handwashing facility at home without soap or water. No facility means no handwashing facility at home.",
        "Handwashing facilities data is not available for all countries and all levels. Where some data is missing, the bars will not add up to 100%.",
        "This data is provided by the WHO/UNICEF Joint Monitoring Programme for Water Supply, Sanitation and Hygiene (JMP). They compile data from nationally representative household surveys and censuses, administrative data, and service provider data. To learn more, see the [JMP Methodology](https://washdata.org/topics/methods/data-sources).",
    ],
}


def run() -> None:
    # Load the grapher dataset.
    ds = paths.load_dataset("household")
    tb = ds.read("household")

    # Check that the stacked levels add up to 100%.
    # NOTE: The JMP doesn't report all three levels for every country (20 countries in 2024), and there is no
    # combined level to fill the gap with, so gaps are only logged.
    sanity_check_stack(tb, LEVELS, list(COMPARISON["stack"]), require_complete=False)

    # Build all views from the ladder.
    config = paths.load_config()
    config["views"] = build_views(
        tb,
        levels=LEVELS,
        palette_share_good="GnBu",
        palette_number_good="Purples",
        comparison=COMPARISON,
        scatter=SCATTER,
    )

    # Create the multidim.
    c = paths.create_chart(config=config)
    c.save()
