"""Create the drinking water multidim from the WHO/UNICEF JMP household data."""

from shared import build_views, sanity_check_stack

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Service-level choice slug -> JMP indicator code, whether a higher value is good, whether the "number of
# people not using" indicator exists for it, and the phrase and definition used in its urban vs. rural WYSK.
# Definitions follow the JMP drinking water ladder (https://washdata.org/topics/drinking-water).
LEVELS = {
    "safely_managed": {
        "code": "wat_sm",
        "good": True,
        "has_without": True,
        "phrase": "use safely managed drinking water",
        "definition": "Safely managed drinking water means that water comes from an [improved source](#dod:improved-water-source) on the premises, is available when needed, and is free from fecal and priority chemical contamination.",
    },
    "at_least_basic": {
        "code": "wat_basal",
        "good": True,
        "has_without": True,
        # The line chart this replaces (people-with-access-to-at-least-basic-drinking-water) opened on the line tab.
        "tab_number_using": "line",
        "phrase": "use at least basic drinking water",
        "definition": "At least basic drinking water means that water comes from an [improved source](#dod:improved-water-source) within a 30-minute round trip, including queuing. This includes safely managed drinking water.",
    },
    "basic": {
        "code": "wat_bas",
        "good": True,
        "phrase": "use basic drinking water",
        "definition": "Basic drinking water means that water comes from an [improved source](#dod:improved-water-source) within a 30-minute round trip, including queuing, but doesn’t meet all the conditions for safely managed drinking water.",
    },
    "limited": {
        "code": "wat_lim",
        "good": False,
        "phrase": "use limited drinking water",
        "definition": "Limited drinking water means that water comes from an [improved source](#dod:improved-water-source) that takes more than 30 minutes to collect, there and back, including queuing.",
    },
    "unimproved": {
        "code": "wat_unimp",
        "good": False,
        "phrase": "use unimproved drinking water",
        "definition": "Unimproved drinking water means that water comes from an unprotected dug well or an unprotected spring.",
    },
    "surface_water": {
        "code": "wat_ns",
        "good": False,
        "phrase": "use surface water for drinking",
        "definition": "Surface water means that drinking water is taken directly from a river, dam, lake, pond, stream, canal, or irrigation canal.",
    },
    "improved": {
        "code": "wat_imp",
        "good": True,
        "has_without": True,
        "phrase": "use an improved drinking water source",
        "definition": "Improved drinking water sources are those that can deliver safe water because of how they are designed and built: piped water, boreholes or tubewells, protected dug wells, protected springs, rainwater, and packaged or delivered water. This includes safely managed, basic, and limited drinking water.",
    },
}

# Bullets shared by all urban vs. rural scatter views.
SCATTER = {
    "rationale": "Easy and reliable access to drinking water is fundamental to human health and well-being. Improved drinking water sources reduce the risk of contamination and the spread of waterborne diseases.",
    "service": "drinking water service",
    "closing": [
        "This data is provided by the WHO/UNICEF Joint Monitoring Programme for Water Supply, Sanitation and Hygiene (JMP). They compile data from nationally representative household surveys and censuses, administrative data, and service provider data. To learn more, see the [JMP Methodology](https://washdata.org/topics/methods/data-sources).",
        "This data reflects actual service use, which is directly linked to health outcomes and can be consistently measured across countries using household surveys. It is possible to have access to water and sanitation infrastructure but not use it for daily needs. Therefore we refer to “use” or “using” rather than “access” to better reflect the underlying data.",
    ],
}

# The comparison view stacks the five rungs of the ladder, which add up to 100%. Where the JMP doesn't split
# "at least basic" into safely managed and basic, the "no split" indicator takes the place of both.
COMPARISON = {
    "stack": {
        "safely_managed": ("Safely managed", "#2b83ba"),
        "wat_basal_no_split": ("At least basic*", "#66c2a5"),
        "basic": ("Basic", "#abdda4"),
        "limited": ("Limited", "#ffffbf"),
        "unimproved": ("Unimproved", "#fdae61"),
        "surface_water": ("Surface water", "#d7191c"),
    },
    "title": {
        "share_of_population": "Share of population using different levels of drinking water services",
        "number_using": "People using different levels of drinking water services",
    },
    "subtitle": {
        "share_of_population": "Share of the population using five levels of drinking water services: [safely managed](#dod:water-safely-managed), [basic](#dod:water-basic), [limited](#dod:water-limited), [unimproved](#dod:water-unimproved), and [surface water](#dod:water-surface-water).",
        "number_using": "Number of people using five levels of drinking water services: [safely managed](#dod:water-safely-managed), [basic](#dod:water-basic), [limited](#dod:water-limited), [unimproved](#dod:water-unimproved), and [surface water](#dod:water-surface-water).",
    },
    "description_key": [
        "Easy and reliable access to drinking water is fundamental to human health and well-being. Improved drinking water sources reduce the risk of contamination and the spread of waterborne diseases.",
        "The JMP ranks drinking water services on a ladder of five levels. Safely managed means water from an [improved source](#dod:improved-water-source) that is on premises, available when needed, and free from contamination. Basic means water from an improved source within a 30-minute round trip, including queuing. Limited means water from an improved source that takes longer than that to collect. Unimproved means water from an unprotected dug well or spring. Surface water means water taken directly from rivers, lakes, ponds, canals, or irrigation channels.",
        "Each person is counted at one level only, so the five levels add up to the whole population.",
        "For some countries, detailed data for safely managed and basic service use is not available. Where this is the case, “at least basic service use” is recorded instead. This chart uses that data for a comparison between countries.",
        "This data is provided by the WHO/UNICEF Joint Monitoring Programme for Water Supply, Sanitation and Hygiene (JMP). They compile data from nationally representative household surveys and censuses, administrative data, and service provider data. To learn more, see the [JMP Methodology](https://washdata.org/topics/methods/data-sources).",
        "This data reflects actual service use, which is directly linked to health outcomes and can be consistently measured across countries using household surveys. It is possible to have access to water infrastructure but not use it for daily needs. Therefore we refer to “use” or “using” rather than “access” to better reflect the underlying data.",
    ],
    "note": "*Where detailed safely managed and basic usage data is not available, “at least basic” usage data is shown instead.",
}


def run() -> None:
    # Load the grapher dataset.
    ds = paths.load_dataset("household")
    tb = ds.read("household")

    # Check that the stacked levels add up to 100%.
    # NOTE: The JMP publishes no surface water estimate for Latin America and the Caribbean (UN SDG) from 2018,
    # so its stack reaches about 98-99% there.
    sanity_check_stack(tb, LEVELS, list(COMPARISON["stack"]), known_gaps=["Latin America and the Caribbean (UN SDG)"])

    # Build all views from the ladder.
    config = paths.load_config()
    config["views"] = build_views(
        tb,
        levels=LEVELS,
        palette_share_good="YlGnBu",
        palette_number_good="PuBuGn",
        comparison=COMPARISON,
        scatter=SCATTER,
    )

    # Create the multidim.
    c = paths.create_chart(config=config)
    c.save()
