"""Create the sanitation multidim from the WHO/UNICEF JMP household data."""

from shared import MAP_SHARE_GOOD, build_views, sanity_check_stack

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Service-level choice slug -> JMP indicator code, whether a higher value is good, whether the "number of
# people not using" indicator exists for it, and the phrase and definition used in its urban vs. rural WYSK.
# Open defecation goes above 80% in some countries, so it uses the full 0-100% scale. Definitions follow the
# JMP sanitation ladder (https://washdata.org/topics/sanitation).
LEVELS = {
    "safely_managed": {
        "code": "san_sm",
        "good": True,
        "has_without": True,
        "phrase": "use safely managed sanitation",
        "definition": "Safely managed sanitation means that people use [improved facilities](#dod:improved-sanitation) that are not shared with other households, and their excreta are either safely disposed of on site or removed and treated elsewhere.",
    },
    "at_least_basic": {
        "code": "san_basal",
        "good": True,
        "phrase": "use at least basic sanitation",
        "definition": "At least basic sanitation means that people use [improved facilities](#dod:improved-sanitation) that are not shared with other households. This includes safely managed sanitation.",
    },
    "basic": {
        "code": "san_bas",
        "good": True,
        "phrase": "use basic sanitation",
        "definition": "Basic sanitation means that people use [improved facilities](#dod:improved-sanitation) that are not shared with other households, but don't meet all the conditions for safely managed sanitation.",
    },
    "limited": {
        "code": "san_lim",
        "good": False,
        "phrase": "use limited sanitation",
        "definition": "Limited sanitation means that people use [improved facilities](#dod:improved-sanitation) that are shared between two or more households.",
    },
    "unimproved": {
        "code": "san_unimp",
        "good": False,
        "phrase": "use unimproved sanitation",
        "definition": "Unimproved sanitation means that people use pit latrines without a slab or platform, hanging latrines, or bucket latrines.",
    },
    "open_defecation": {
        "code": "san_ns",
        "good": False,
        "map_share_bad": MAP_SHARE_GOOD,
        "phrase": "practice open defecation",
        "definition": "Open defecation means that people dispose of human feces in fields, forests, bushes, open bodies of water, beaches, or other open spaces, or with solid waste.",
    },
    "improved": {
        "code": "san_imp",
        "good": True,
        "has_without": True,
        "phrase": "use improved sanitation facilities",
        "definition": "Improved sanitation facilities are those designed to separate excreta from human contact: flush or pour-flush toilets connected to sewers, septic tanks, or pit latrines; pit latrines with a slab; and composting toilets. This includes safely managed, basic, and limited sanitation.",
    },
}

# Bullets shared by all urban vs. rural scatter views.
SCATTER = {
    "rationale": "Having access to safe and comfortable sanitation facilities is essential to a healthy and dignified life. Improved sanitation facilities help prevent the spread of diseases such as cholera, dysentery, and typhoid by providing safe separation from human waste.",
    "service": "sanitation service",
    "closing": [
        "This data is provided by the WHO/UNICEF Joint Monitoring Programme for Water Supply, Sanitation and Hygiene (JMP). They compile data from nationally representative household surveys and censuses, administrative data, and service provider data. To learn more, see the [JMP Methodology](https://washdata.org/topics/methods/data-sources).",
        'This data reflects actual service use, which is directly linked to health outcomes and can be consistently measured across countries using household surveys. It is possible to have access to water and sanitation infrastructure but not use it for daily needs. Therefore we refer to "use" or "using" rather than "access" to better reflect the underlying data.',
    ],
}

# The comparison view stacks the five rungs of the ladder, which add up to 100%. Where the JMP doesn't split
# "at least basic" into safely managed and basic, the "no split" indicator takes the place of both.
COMPARISON = {
    "stack": {
        "safely_managed": ("Safely managed", "#2b83ba"),
        "san_basal_no_split": ("At least basic*", "#66c2a5"),
        "basic": ("Basic", "#abdda4"),
        "limited": ("Limited", "#ffffbf"),
        "unimproved": ("Unimproved", "#fdae61"),
        "open_defecation": ("Open defecation", "#d7191c"),
    },
    "title": {
        "share_of_population": "Share of population with different levels of sanitation facilities",
        "number_using": "Number of people with different levels of sanitation facilities",
    },
    "subtitle": {
        "share_of_population": "Share of the population using five levels of sanitation services: [safely managed](#dod:sanitation-safely-managed), [basic](#dod:sanitation-basic), [limited](#dod:sanitation-limited), [unimproved](#dod:sanitation-unimproved), and [open defecation](#dod:sanitation-open-defecation).",
        "number_using": "Number of people using five levels of sanitation services: [safely managed](#dod:sanitation-safely-managed), [basic](#dod:sanitation-basic), [limited](#dod:sanitation-limited), [unimproved](#dod:sanitation-unimproved), and [open defecation](#dod:sanitation-open-defecation).",
    },
    "description_key": [
        "Having access to safe and comfortable sanitation facilities is essential to a healthy and dignified life. Improved sanitation facilities help prevent the spread of diseases such as cholera, dysentery, and typhoid by providing safe separation from human waste.",
        "The JMP ranks sanitation services on a ladder of five levels. Safely managed means [improved facilities](#dod:improved-sanitation) not shared with other households, where excreta are safely disposed of on site or removed and treated elsewhere. Basic means improved facilities not shared with other households. Limited means improved facilities shared between two or more households. Unimproved means pit latrines without a slab or platform, hanging latrines, or bucket latrines. Open defecation means disposing of human feces in fields, forests, bushes, open bodies of water, beaches, or other open spaces.",
        "Each person is counted at one level only, so the five levels add up to the whole population.",
        'For some countries, detailed data for safely managed and basic service use is not available. Where this is the case, "at least basic service use" is recorded instead. This chart uses that data for a comparison between countries.',
        "This data is provided by the WHO/UNICEF Joint Monitoring Programme for Water Supply, Sanitation and Hygiene (JMP). They compile data from nationally representative household surveys and censuses, administrative data, and service provider data. To learn more, see the [JMP Methodology](https://washdata.org/topics/methods/data-sources).",
        'This data reflects actual service use, which is directly linked to health outcomes and can be consistently measured across countries using household surveys. It is possible to have access to sanitation infrastructure but not use it for daily needs. Therefore we refer to "use" or "using" rather than "access" to better reflect the underlying data.',
    ],
    "note": '*Where detailed safely managed and basic usage data is not available, "at least basic" usage data is shown instead.',
}


def run() -> None:
    # Load the grapher dataset.
    ds = paths.load_dataset("household")
    tb = ds.read("household")

    # Check that the stacked levels add up to 100%.
    sanity_check_stack(tb, LEVELS, list(COMPARISON["stack"]))

    # Build all views from the ladder.
    config = paths.load_config()
    config["views"] = build_views(
        tb,
        levels=LEVELS,
        palette_share_good="YlGnBu",
        palette_number_good="Greens",
        comparison=COMPARISON,
        scatter=SCATTER,
    )

    # Create the multidim.
    c = paths.create_chart(config=config)
    c.save()
