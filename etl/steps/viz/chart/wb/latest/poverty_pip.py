"""Poverty multidim from the World Bank Poverty and Inequality Platform."""

from copy import deepcopy

from etl.helpers import PathFinder
from etl.viz import filter_columns_by_dimension_choices

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Define PPP year
PPP_YEAR = 2021

# Define indicators to use
INDICATORS = [
    "headcount_ratio",
    "headcount",
]

# Poverty lines, in cents per day
# NOTE: Update lines when prices change
POVERTY_LINES = ["100", "300", "420", "830", "1000", "2000", "3000", "4000"]

DIMENSIONS_CONFIG = {
    "poverty_line": POVERTY_LINES,
    "table": ["Income or consumption consolidated", "Income with spells", "Consumption with spells"],
    "survey_comparability": "*",
}

# Settings every view gets, grouped ones included (they are created after `common_views` would apply).
ALL_VIEWS_CONFIG = {
    "originUrl": "ourworldindata.org/poverty",
}

# Views that combine several poverty lines, by choice of the "Poverty line" dropdown: a line chart of the share or
# number below each line ("lines"), or a stacked chart of the bands between them ("bands").
COMBINED_VIEWS = {
    "multiple_lines": {"kind": "lines", "lines": POVERTY_LINES},
    "distribution": {"kind": "bands", "lines": POVERTY_LINES},
}

# Colors of the bands, by number of bands, from the poorest to the richest.
BAND_COLORS = {
    9: ["#D73027", "#F46D43", "#FDAE61", "#FEE090", "#FFFFBF", "#E0F3F8", "#ABD9E9", "#74ADD1", "#4575B4"],
}

# Chart titles of the combined views, by indicator and kind of view.
COMBINED_TITLES = {
    ("headcount_ratio", "lines"): "Share of population living below a range of poverty lines",
    ("headcount", "lines"): "Number of people living below a range of poverty lines",
    ("headcount_ratio", "bands"): "Distribution of population between different poverty lines",
    ("headcount", "bands"): "Number of people between different poverty lines",
}
COMBINED_SUBJECTS = {"headcount_ratio": "Percentage of population", "headcount": "Number of people"}

# Countries selected by default at the highest poverty lines, where the poorest countries are all close to 100%: the
# default selection, with two high-income countries instead of Mozambique and Bangladesh. From the poorest to the richest.
HIGHEST_POVERTY_LINES = ["2000", "3000", "4000"]
COUNTRIES_HIGHEST_POVERTY_LINES = ["Nigeria", "Indonesia", "Bolivia", "Poland", "United States", "Denmark"]

# Region (color) indicator of the Marimekko tab.
# Given in short form (`table#column`); `Chart.save` resolves it against the step's dependencies.
REGION_PATH = "regions#owid_region"

# Combined views have no option to show the breaks, so two of the garden bullets are edited: the one about breaks is
# dropped, and the one about income and consumption loses its last sentence. These constants mirror the garden texts
# verbatim; an assertion below catches drift in the source.
SHOW_BREAKS = "The exact surveys that countries run can change over time, creating breaks across which data points are less comparable. The World Bank provides an indicator of where these breaks occur, and this chart gives the option to show the breaks."
CHOOSE_SHOW_BREAKS = (
    " To see whether a data point is based on income or consumption, choose “Show” under “Breaks in data”."
)


def run() -> None:
    #
    # Load inputs.
    #
    # Default chart config
    config = paths.load_config()

    # Load grapher dataset (only metadata, which is much faster).
    ds = paths.load_dataset("world_bank_pip")
    tb = ds.read("poverty", load_data=False)

    # Keep only indicators for a specific PPP year, and drop that dimension.
    tb = filter_columns_by_dimension_choices(tb, {"ppp_version": PPP_YEAR})

    # Remove dimensions that are not needed.
    for column in tb.columns:
        dimensions = tb[column].metadata.dimensions
        if dimensions:
            for dimension in ["welfare_type"]:
                dimensions.pop(dimension, None)

    # Get all survey_comparability values except "No spells" for spell views, sorted so that the series keep the
    # same order in every build.
    survey_comp_values = set()
    for col in tb.columns:
        if tb[col].metadata.dimensions and "survey_comparability" in tb[col].metadata.dimensions:
            survey_comp_values.add(tb[col].metadata.dimensions["survey_comparability"])
    survey_comp_spells = sorted(
        (v for v in survey_comp_values if v != "No spells"), key=lambda v: (len(str(v)), str(v))
    )

    # Add the views that combine several poverty lines.
    config["views"] = config.get("views", []) + [
        _combined_view(indicator=indicator, choice=choice, definitions=config["definitions"])
        for indicator in INDICATORS
        for choice in COMBINED_VIEWS
    ]

    #
    # Create chart object
    #
    c = paths.create_chart(
        config=config,
        short_name="poverty_pip",
        tb=tb,
        indicator_names=INDICATORS,
        dimensions=DIMENSIONS_CONFIG,
    )

    # First, group survey_comparability (this must happen first)
    c.group_views(
        groups=[
            {
                "dimension": "survey_comparability",
                "choices": survey_comp_spells,
                "choice_new_slug": "Spells",
                "replace": True,
                "view_config": {
                    "hideRelativeToggle": False,
                    "selectedFacetStrategy": "entity",
                    "hasMapTab": False,
                    "tab": "chart",
                    "chartTypes": ["LineChart"],
                },
            },
        ],
    )

    # Then, group the table dimension
    c.group_views(
        groups=[
            {
                "dimension": "table",
                "choices": ["Income with spells", "Consumption with spells"],
                "choice_new_slug": "Income or consumption consolidated",
                "replace": True,
                "view_config": {
                    "hideRelativeToggle": False,
                    "selectedFacetStrategy": "entity",
                    "hasMapTab": False,
                    "tab": "chart",
                    "chartTypes": ["LineChart"],
                },
            },
        ],
    )

    # Add the settings shared by all views.
    for view in c.views:
        view.config = {**deepcopy(ALL_VIEWS_CONFIG), **(view.config or {})}

    # Give each panel of the faceted "Number in poverty" views with breaks its own axis, since countries differ in
    # population by orders of magnitude (the views in the config set this themselves).
    for view in c.views:
        if view.dimensions["indicator"] == "headcount" and view.dimensions["survey_comparability"] == "Spells":
            view.config["yAxis"] = {**view.config.get("yAxis", {}), "facetDomain": "independent"}

    # Add high-income countries to the default selection of the highest poverty lines.
    for view in c.views:
        if view.dimensions["poverty_line"] in HIGHEST_POVERTY_LINES:
            view.config["selectedEntityNames"] = COUNTRIES_HIGHEST_POVERTY_LINES

    # Add a Marimekko tab to the views of a single poverty line without breaks. It has no x indicator (e.g. population),
    # so all bars have the same width.
    for view in c.views:
        if view.dimensions["poverty_line"] in POVERTY_LINES and view.dimensions["survey_comparability"] == "No spells":
            view.config["chartTypes"] = ["LineChart", "DiscreteBar", "Marimekko"]
            view.config["matchingEntitiesOnly"] = True
            view.indicators.set_indicator(color=REGION_PATH)

    # Build the key information of the views that combine several poverty lines.
    for view in c.views:
        combined = COMBINED_VIEWS.get(view.dimensions["poverty_line"])
        if combined:
            columns = [
                _column_name(indicator=view.dimensions["indicator"], poverty_line=line) for line in combined["lines"]
            ]
            view.metadata = view.metadata or {}
            view.metadata["description_key"] = _combined_description_key(
                tb,
                columns,
                first_bullet=config["definitions"][f"description_key_{view.dimensions['poverty_line']}"],
            )

    #
    # Save & upload
    #
    c.save()


def _column_name(indicator: str, poverty_line: str) -> str:
    """Return the column of the consolidated series of an indicator at a poverty line (or between two, "300_and_420")."""
    return f"{indicator}__ppp_version_{PPP_YEAR}__poverty_line_{poverty_line}__welfare_type_income_or_consumption__table_income_or_consumption_consolidated__survey_comparability_no_spells"


def _combined_view(indicator: str, choice: str, definitions: dict) -> dict:
    """Return the view of a choice that combines several poverty lines, for one indicator.

    A "lines" view shows the share or number below each line, e.g. below $1, $3, and $4.20 a day. A "bands" view stacks
    the share or number between consecutive lines, from the richest band to the poorest, e.g. above $4.20, $3–$4.20,
    $1–$3, and below $1 a day.
    """
    kind = COMBINED_VIEWS[choice]["kind"]
    lines = COMBINED_VIEWS[choice]["lines"]
    labels = [_dollars(line) for line in lines]
    is_share = indicator == "headcount_ratio"
    title = COMBINED_TITLES[(indicator, kind)]
    config = {
        "title": title,
        "subtitle": definitions["ppp_adjustment_subtitle"],
        "note": definitions["note"],
        "hasMapTab": False,
        "tab": "chart",
    }

    if kind == "lines":
        # Show one country at a time, starting with the World, since several panels of eight lines are hard to read.
        config["selectedEntityNames"] = ["World"]
        config["addCountryMode"] = "change-country"
        y = [
            {"catalogPath": f"poverty#{_column_name(indicator, line)}", "display": {"name": f"Below {label} a day"}}
            for line, label in zip(lines, labels)
        ]
        config["chartTypes"] = ["LineChart"]
        # Shares share the 0–100% axis; numbers get one axis per country, since populations differ by orders of magnitude.
        config["yAxis"] = {"max": 100} if is_share else {"facetDomain": "independent"}
        description_short = f"{COMBINED_SUBJECTS[indicator]} with an income or consumption below different poverty lines, from {labels[0]} to {labels[-1]} a day."
    else:
        # Bands from the poorest to the richest: below the first line, between consecutive lines, above the last one.
        bands = (
            [(lines[0], f"Below {labels[0]}")]
            + [
                (f"{low}_and_{high}", f"{label_low}–{label_high}")
                for low, high, label_low, label_high in zip(lines, lines[1:], labels, labels[1:])
            ]
            + [(lines[-1], f"Above {labels[-1]}")]
        )
        prefixes = [indicator] + [f"{indicator}_between"] * (len(bands) - 2) + [f"{indicator}_above"]
        colors = BAND_COLORS[len(bands)]
        # Stack from the richest band to the poorest, so that the poorest is at the bottom of the area chart.
        y = [
            {
                "catalogPath": f"poverty#{_column_name(prefix, line)}",
                "display": {"name": f"{name} a day", "color": color},
            }
            for prefix, (line, name), color in reversed(list(zip(prefixes, bands, colors)))
        ]
        config.update(
            {
                "chartTypes": ["StackedArea", "StackedDiscreteBar"],
                "selectedFacetStrategy": "entity",
                "baseColorScheme": "RdYlBu",
                "stackMode": "absolute",
                "hideRelativeToggle": is_share,
                "hideTotalValueLabel": is_share,
                "yAxis": {"facetDomain": "independent"},
            }
        )
        # Sort the bars of shares by the second poorest band, since the poorest one is close to zero in most countries,
        # and those of numbers by the total population.
        if is_share:
            sort_column = _column_name(f"{indicator}_between", f"{lines[0]}_and_{lines[1]}")
            config.update({"sortBy": "column", "sortColumnSlug": f"poverty#{sort_column}"})
        else:
            config["sortBy"] = "total"
        description_short = f"{COMBINED_SUBJECTS[indicator]} in each income or consumption band, from below {labels[0]} to above {labels[-1]} a day."

    return {
        "dimensions": {
            "indicator": indicator,
            "poverty_line": choice,
            "table": "Income or consumption consolidated",
            "survey_comparability": "No spells",
        },
        "indicators": {"y": y},
        "config": config,
        "metadata": {"presentation": {"title_public": title}, "description_short": description_short},
    }


def _dollars(poverty_line: str) -> str:
    """Return a poverty line in cents per day ("420") as dollars ("$4.20"), dropping zero cents ("1000" -> "$10")."""
    return f"${int(poverty_line) / 100:.2f}".removesuffix(".00")


def _combined_description_key(tb, columns: list[str], first_bullet: str) -> list[str]:
    """Return the key information of a view that combines several poverty lines.

    It starts with a bullet about the view, followed by the bullets that all its poverty lines share (so not those about
    a single line), edited for a view without the option to show breaks.
    """
    bullets_by_column = [_description_key_bullets(tb, column) for column in columns]
    bullets_shared = [
        bullet for bullet in bullets_by_column[0] if all(bullet in bullets for bullets in bullets_by_column)
    ]
    assert SHOW_BREAKS in bullets_shared and any(bullet.endswith(CHOOSE_SHOW_BREAKS) for bullet in bullets_shared), (
        "Breaks bullets not found in description_key — garden text changed, update SHOW_BREAKS/CHOOSE_SHOW_BREAKS."
    )

    return [first_bullet] + [
        bullet.removesuffix(CHOOSE_SHOW_BREAKS) for bullet in bullets_shared if bullet != SHOW_BREAKS
    ]


def _description_key_bullets(tb, col_name: str) -> list[str]:
    """Return an indicator's description_key as a list of bullet strings.

    The grapher channel stores description_key as a single markdown string (bullets joined with "\\n- ") for some
    datasets and as a list for others. Normalize both to a list so bullets can be dropped or swapped individually.
    """
    assert col_name in tb.columns, f"Column {col_name} not found in the poverty table."
    dk = tb[col_name].metadata.description_key
    if dk is None:
        return []
    if not isinstance(dk, str):
        return list(dk)
    lines = [line.strip() for line in dk.split("\n") if line.strip()]
    if lines and all(line.startswith("- ") for line in lines):
        return [line[2:].strip() for line in lines]
    return [dk.strip()]
