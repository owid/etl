"""Shared logic for the three WASH multidims (drinking water, sanitation, handwashing facilities).

Each multidim has the same three dimensions (service level, residence, metric), and its views follow from
the JMP service ladder of its resource. So each step only declares its ladder, and the views are built here.
"""

from typing import Any

from owid.catalog import Table

RESIDENCES = ["total", "urban", "rural"]

# Metric choice slug -> suffix of the indicator short name, before "__residence_<residence>".
METRIC_SUFFIXES = {
    "share_of_population": "",
    "number_using": "_pop",
    "number_not_using": "_pop_without",
}

# Map brackets. Shares of a good level use 0-100% in steps of 10; shares of a bad level use steps of 5,
# with an open "45% and above" (the trailing value below the last edge opens the top bracket).
MAP_SHARE_GOOD = {"binningStrategy": "manual", "customNumericValues": [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]}
MAP_SHARE_BAD = {"binningStrategy": "manual", "customNumericValues": [0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 0]}
MAP_NUMBER = {"binningStrategy": "log-10"}

# Palettes for indicators where a higher value is bad.
PALETTE_BAD = "YlOrRd"


def build_views(
    tb: Table,
    levels: dict[str, dict[str, Any]],
    palette_share_good: str,
    palette_number_good: str,
    comparison: dict[str, Any],
) -> list[dict[str, Any]]:
    """Build every view of a WASH multidim.

    `levels` maps each service-level choice slug to its JMP indicator code (e.g. "wat_sm"), whether a higher
    value is good, and whether the "number not using" metric exists for it. `comparison` lists the levels
    stacked in the "Comparison across levels" view (they must add up to 100%), with its FAUST and metadata.
    """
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
                    color_scale = MAP_NUMBER
                    palette = palette_number_good if is_good else PALETTE_BAD
                views.append(
                    {
                        "dimensions": {"service_level": level, "residence": residence, "metric": metric},
                        "indicators": {"y": [{"catalogPath": f"household#{column}"}]},
                        "config": {
                            # Titles and subtitles come from each indicator's garden metadata.
                            "title": tb[column].metadata.title,
                            "subtitle": tb[column].metadata.description_short,
                            "map": {"colorScale": {"baseColorScheme": palette, **color_scale}},
                        },
                    }
                )

    # Add the "Comparison across levels" views, which stack the whole ladder.
    for residence in RESIDENCES:
        for metric in ["share_of_population", "number_using"]:
            y = []
            for level, name in comparison["stack"].items():
                column = f"{levels[level]['code']}{METRIC_SUFFIXES[metric]}__residence_{residence}"
                assert column in tb.columns, f"Indicator {column} is missing from the grapher dataset."
                y.append({"catalogPath": f"household#{column}", "display": {"name": name}})
            title = comparison["title"][metric]
            if residence != "total":
                title = f"{title} in {residence} areas"
            subtitle = comparison["subtitle"][metric]
            config: dict[str, Any] = {
                "title": title,
                "subtitle": subtitle,
                "chartTypes": ["StackedDiscreteBar"],
                "hasMapTab": False,
                "tab": "chart",
                # Inverted, so the best level is blue and the worst is red, as on the charts these replace.
                "baseColorScheme": comparison.get("color_scheme", "Spectral"),
                "invertColorScheme": True,
                "sortBy": "column",
            }
            if metric == "share_of_population":
                config["yAxis"] = {"min": 0, "max": 100}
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


def sanity_check_stack(tb: Table, levels: dict[str, dict[str, Any]], stack: list[str]) -> None:
    """Check that the stacked levels of the comparison view add up to 100% where all of them are reported."""
    columns = [f"{levels[level]['code']}__residence_total" for level in stack]
    total = tb[columns].dropna().sum(axis=1)
    assert not total.empty, "No rows with all stacked levels reported."
    off = total[(total - 100).abs() > 1]
    assert off.empty, f"Stacked levels {stack} don't add up to 100% in {len(off)} rows (e.g. {off.head().to_dict()})."
