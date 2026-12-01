"""Shared logic for the three WASH multidims (drinking water, sanitation, handwashing facilities).

Each multidim has the same three dimensions (service level, residence, metric), and its views follow from
the JMP service ladder of its resource. So each step only declares its ladder, and the views are built here.
"""

from typing import Any

import structlog
from owid.catalog import Table

log = structlog.get_logger()

RESIDENCES = ["total", "urban", "rural"]

# Metric choice slug -> suffix of the indicator short name, before "__residence_<residence>".
METRIC_SUFFIXES = {
    "share_of_population": "",
    "number_using": "_pop",
    "number_not_using": "_pop_without",
}

# Map brackets. Shares of a good level use 0-100% in steps of 10; shares of a bad level use steps of 5,
# with an open "45% and above" (the trailing value below the last edge opens the top bracket). Numbers of
# people use log-like steps (1, 3, 10, ...) with an open "100 million and above", like the charts these replace.
# A level can override the bad-share scale with `map_share_bad`.
# Number-of-people maps then drop the brackets above the highest country value (trim_brackets).
MAP_SHARE_GOOD = {"binningStrategy": "manual", "customNumericValues": [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]}
MAP_SHARE_BAD = {"binningStrategy": "manual", "customNumericValues": [0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 0]}
MAP_NUMBER = {
    "binningStrategy": "manual",
    "customNumericValues": [0, 100_000, 300_000, 1_000_000, 3_000_000, 10_000_000, 30_000_000, 100_000_000, 0],
}

# Palettes for indicators where a higher value is bad.
PALETTE_BAD = "YlOrRd"


def build_views(
    tb: Table,
    levels: dict[str, dict[str, Any]],
    palette_share_good: str,
    palette_number_good: str,
    comparison: dict[str, Any],
    scatter: dict[str, Any],
) -> list[dict[str, Any]]:
    """Build every view of a WASH multidim.

    `levels` maps each service-level choice slug to its JMP indicator code (e.g. "wat_sm"), whether a higher
    value is good, and whether the "number not using" metric exists for it. `comparison` lists the levels
    stacked in the "Comparison across levels" view (they must add up to 100%), each with its legend name
    and color, plus the view's FAUST and metadata.

    Each level also gets an "Urban vs. rural" scatter of its share, with one dot per country. Its WYSK is
    assembled from `scatter` (the resource's bullets) and the level's `phrase` and `definition` in `levels`.
    """
    # Highest value among countries (not regions or income groups), across all years, to trim map brackets.
    countries = tb[~tb["country"].astype(str).str.contains(r"\(|countries|World", regex=True)]
    views = []
    for level, spec in levels.items():
        metrics = ["share_of_population", "number_using"]
        if spec.get("has_without"):
            metrics.append("number_not_using")
        for residence in RESIDENCES:
            for metric in metrics:
                column = f"{spec['code']}{METRIC_SUFFIXES[metric]}__residence_{residence}"
                assert column in tb.columns, f"Indicator {column} is missing from the grapher dataset."
                # "Not using" a level is bad, whatever the level.
                is_good = spec["good"] and metric != "number_not_using"
                if metric == "share_of_population":
                    color_scale = MAP_SHARE_GOOD if is_good else spec.get("map_share_bad", MAP_SHARE_BAD)
                    palette = palette_share_good if is_good else PALETTE_BAD
                else:
                    # Number-of-people maps drop the brackets no country reaches; share maps keep their scale.
                    color_scale = trim_brackets(MAP_NUMBER, float(countries[column].max()))
                    palette = palette_number_good if is_good else PALETTE_BAD
                views.append(
                    {
                        "dimensions": {"service_level": level, "residence": residence, "metric": metric},
                        "indicators": {"y": [{"catalogPath": f"household#{column}"}]},
                        "config": {
                            # Titles and subtitles come from each indicator's garden metadata, with "Number of
                            # people …" shortened to "People …" in the multidims.
                            "title": people_title(tb[column].metadata.title),
                            "subtitle": tb[column].metadata.description_short,
                            # Maps fill a missing year with data from up to 5 years earlier or later (the indicators
                            # themselves allow 10, which the line and bar charts keep).
                            "map": {"timeTolerance": 5, "colorScale": {"baseColorScheme": palette, **color_scale}},
                            # A level can open a metric on another tab than the map (`tab_<metric>`), e.g. so a
                            # redirected line chart lands on a line chart.
                            **({"tab": spec[f"tab_{metric}"]} if f"tab_{metric}" in spec else {}),
                        },
                    }
                )

        # Add the "Urban vs. rural" scatter: the urban share against the rural share, one dot per country.
        urban = f"{spec['code']}__residence_urban"
        rural = f"{spec['code']}__residence_rural"
        total = tb[f"{spec['code']}__residence_total"].metadata
        title = f"{total.title} in urban vs. rural areas"
        subtitle = total.description_short
        views.append(
            {
                "dimensions": {"service_level": level, "residence": "urban_vs_rural", "metric": "share_of_population"},
                "indicators": {
                    "y": [{"catalogPath": f"household#{urban}", "display": {"name": "Urban share"}}],
                    "x": {"catalogPath": f"household#{rural}", "display": {"name": "Rural share"}},
                    # Color countries by continent.
                    "color": "regions#owid_region",
                },
                # The data page would otherwise show the urban indicator's metadata alone.
                "metadata": {
                    "description_short": subtitle,
                    "description_key": scatter_description_key(scatter, spec),
                    "presentation": {"title_public": title},
                },
                "config": {
                    "title": title,
                    "subtitle": subtitle,
                    "chartTypes": ["ScatterPlot"],
                    "hasMapTab": False,
                    "tab": "chart",
                    # Show the latest year as dots rather than lines connecting every year.
                    "minTime": "latest",
                    # Drop regions and income groups, which belong to no continent. The page's default
                    # selection holds only those, so select nothing here, or every country turns grey.
                    "matchingEntitiesOnly": True,
                    "selectedEntityNames": [],
                    "xAxis": {"min": 0, "max": 100},
                    "yAxis": {"min": 0, "max": 100},
                    "comparisonLines": [{"label": "Urban = Rural", "yEquals": "x"}],
                },
            }
        )

    # Add the "Comparison across levels" views, which stack the whole ladder.
    for residence in RESIDENCES:
        for metric in ["share_of_population", "number_using"]:
            y = []
            for level, (name, color) in comparison["stack"].items():
                column = f"{_stack_code(levels, level)}{METRIC_SUFFIXES[metric]}__residence_{residence}"
                assert column in tb.columns, f"Indicator {column} is missing from the grapher dataset."
                # Colors are set per level, since the stacked area tab ignores the color scheme. Tolerance is
                # off, so a level the JMP leaves empty in a year isn't filled from an older year, which would
                # mix years in one bar and push it past 100%.
                y.append(
                    {
                        "catalogPath": f"household#{column}",
                        "display": {"name": name, "color": color, "tolerance": 0},
                    }
                )
            title = comparison["title"][metric]
            if residence != "total":
                title = f"{title} in {residence} areas"
            subtitle = comparison["subtitle"][metric]
            config: dict[str, Any] = {
                "title": title,
                "subtitle": subtitle,
                "chartTypes": ["StackedDiscreteBar", "StackedArea"],
                "hasMapTab": False,
                "tab": "stacked-discrete-bar",
                "sortBy": "column",
                # The "at least basic*" segment is empty wherever safely managed and basic are reported, and the
                # other way around. Without this, the stacked area drops every year with any segment missing,
                # which is all of them.
                "missingDataStrategy": "show",
            }
            if metric == "share_of_population":
                config["yAxis"] = {"min": 0, "max": 100}
            else:
                # Numbers of people open as a stacked area for the world, like the charts these replace.
                config["tab"] = "stacked-area"
                config["selectedEntityNames"] = ["World"]
            if "note" in comparison:
                config["note"] = comparison["note"]
            views.append(
                {
                    "dimensions": {"service_level": "comparison", "residence": residence, "metric": metric},
                    "indicators": {"y": y},
                    "config": config,
                    # The data page of a stacked view shows its first indicator's metadata, so describe all
                    # the stacked levels here.
                    "metadata": {
                        "description_short": subtitle,
                        "description_key": comparison["description_key"],
                        "presentation": {"title_public": title},
                    },
                }
            )

    return views


def people_title(title: str) -> str:
    """Shorten an indicator title for a multidim view, e.g. "Number of people using safely managed drinking water"
    to "People using safely managed drinking water". Other titles are returned as they are."""
    return "People " + title.removeprefix("Number of people ") if title.startswith("Number of people ") else title


def trim_brackets(color_scale: dict[str, Any], max_value: float) -> dict[str, Any]:
    """Drop map brackets that no country reaches in any year, and keep the last bracket open.

    Keeps the edges below `max_value`, and opens the top bracket at the highest of them. For example, with edges
    0, 100k, ..., 100M and an open "100 million and above" bracket, a maximum of 3 million keeps 0, 100k, 300k, 1M,
    with an open "1 million and above". When the maximum lies beyond the last edge, the scale is left as it is.
    """
    values = color_scale["customNumericValues"]
    # A trailing value below the previous edge opens the top bracket (see MAP_SHARE_BAD); set it aside.
    open_top = len(values) > 1 and values[-1] < values[-2]
    edges = values[:-1] if open_top else values
    below = [e for e in edges if e < max_value]
    if len(below) == len(edges):
        return color_scale
    # Keep at least one closed bracket below the open one, even if no country has a value above zero.
    kept = edges[: max(len(below), 2)]
    return {**color_scale, "customNumericValues": kept + [0]}


def scatter_description_key(scatter: dict[str, Any], spec: dict[str, Any]) -> list[str]:
    """Assemble the WYSK of an "Urban vs. rural" scatter view.

    For example, for safely managed drinking water, `spec["phrase"]` is "use safely managed drinking water",
    and the second bullet reads "This chart compares which share of people in rural regions use safely
    managed drinking water with the share in urban regions."

    The third bullet speaks of "this level of drinking water service" for a good level, and repeats the
    phrase for a bad one ("practice open defecation"), where "use this level of service" reads oddly.
    """
    position = f"use this level of {scatter['service']}" if spec["good"] else spec["phrase"]
    return [
        scatter["rationale"],
        f"This chart compares which share of people in rural regions {spec['phrase']} with the share in urban regions.",
        "Each dot is a country. Its position on that chart shows which share of people in rural vs urban areas "
        f"{position}. Countries above the dashed line have a higher share in urban areas than in rural areas. "
        "Countries below it have a higher share in rural areas.",
        spec["definition"],
        f"The data source estimates {scatter['service']} in urban and rural areas separately. For some countries, "
        "the data doesn’t separate urban and rural areas, so these countries are not shown in this chart.",
        *scatter["closing"],
    ]


def _stack_code(levels: dict[str, dict[str, Any]], key: str) -> str:
    """Return the indicator code of a stacked segment: a service level's code, or the key itself for an
    indicator that is stacked but has no service level of its own (such as "wat_basal_no_split")."""
    return levels[key]["code"] if key in levels else key


def sanity_check_stack(
    tb: Table,
    levels: dict[str, dict[str, Any]],
    stack: list[str],
    require_complete: bool = True,
    known_gaps: list[str] | None = None,
) -> None:
    """Check that the stacked segments of the comparison view add up to 100% for every country and year.

    Missing segments count as zero, so a stack with a gap fails the check. With `require_complete=False`,
    gaps are only logged, for ladders the producer doesn't report in full for every country. Entities in
    `known_gaps` are skipped, for gaps the producer leaves on purpose.
    """
    tb = tb.reset_index()
    tb = tb[~tb["country"].isin(known_gaps or [])]
    for residence in RESIDENCES:
        columns = [f"{_stack_code(levels, key)}__residence_{residence}" for key in stack]
        reported = tb[columns].notna().any(axis=1)
        total = tb.loc[reported, columns].fillna(0).sum(axis=1)
        assert not total.empty, f"No rows with any stacked segment reported ({residence})."
        off = tb.loc[total[(total - 100).abs() > 1].index, "country"]
        message = (
            f"Stacked segments {stack} don't add up to 100% in {len(off)} of {len(total)} rows ({residence}), "
            f"e.g. for {sorted(set(off))[:5]}."
        )
        if require_complete:
            assert off.empty, message
        elif not off.empty:
            log.warning(message)
