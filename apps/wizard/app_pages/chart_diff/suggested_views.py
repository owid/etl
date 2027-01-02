"""Views of a chart that show what changed in it.

A chart as published often doesn't: the countries with the largest revisions aren't selected, or the chart opens on
the map. No Streamlit here. `suggested_views` picks at most one view (or few) for each kind of change, so their number
doesn't grow with the number of changes.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from apps.wizard.app_pages.chart_diff.chart_changes import ChartComparison, IndicatorComparison
from apps.wizard.app_pages.chart_diff.data_changes import TINY_REVISION, DataChange, Revision

# Entities selected in a view, and how many of them its name has
MAX_ENTITIES = 5
MAX_NAMED = 3

# Lines or bars that can still be told apart. With several indicators, each entity has one for each of them.
MAX_SERIES = 40

# Entities are shown together only if their values are of a similar size: at most this many times larger or smaller
SIMILAR_SIZE = 5

# Years before the first new one that a view of the new years starts with
YEARS_BEFORE = 10

# Charts that show all years at once. The others show a single one (or two).
CHARTS_OVER_TIME = {"LineChart", "StackedArea", "StackedBar"}
DEFAULT_CHART_TYPES = ("LineChart", "DiscreteBar")

# Revisions, each with the indicator that has it
Revisions = list[tuple[Revision, IndicatorComparison]]


@dataclass(frozen=True)
class SuggestedView:
    name: str
    # Settings that take the place of those of the chart
    settings: dict[str, Any]

    def apply(self, config: dict[str, Any]) -> dict[str, Any]:
        """The config of a chart that opens in this view."""
        merged = {k: {**(config.get(k) or {}), **v} if isinstance(v, dict) else v for k, v in self.settings.items()}
        return {**config, **merged}


def suggested_views(
    old_config: dict[str, Any], new_config: dict[str, Any], comparison: ChartComparison
) -> list[SuggestedView]:
    """Views that show what changed between two versions of a chart, the most telling ones first."""
    changed = [indicator for indicator in comparison.indicators if indicator.data and indicator.data.has_changes]
    data = [indicator.data for indicator in changed if indicator.data]
    chart_type = next(iter(new_config.get("chartTypes", DEFAULT_CHART_TYPES)), None)

    views = []
    if chart_type is not None:
        views += _views_of_revisions(old_config, new_config, changed, chart_type)
        views += _view_of_new_years(new_config, data, chart_type)
        for name, entities in (
            ("New entities", (entity for change in data for entity in change.entities_added)),
            ("Removed entities", (entity for change in data for entity in change.entities_removed)),
        ):
            names = [entity for entity in dict.fromkeys(entities) if _can_show(new_config, entity)]
            if names:
                settings = {"selectedEntityNames": names[: _max_entities(new_config)], **_all_years(chart_type)}
                views.append(SuggestedView(f"{name}: {_list(names)}", settings))

    has_new_map = any(change.group == "Map settings" for change in comparison.settings)
    if has_new_map and new_config.get("hasMapTab") and new_config.get("tab") != "map":
        views.append(SuggestedView("Map", {"tab": "map"}))
    return views


def _views_of_revisions(
    old_config: dict[str, Any], new_config: dict[str, Any], indicators: list[IndicatorComparison], chart_type: str
) -> list[SuggestedView]:
    """The entities with the largest revisions, those with values of a similar size together."""
    revisions = [
        (revision, indicator)
        for indicator in indicators
        if indicator.data
        for revision in indicator.data.largest_revisions
        if _can_show(new_config, revision.entity, revision.year)
    ]
    # An entity comes with all the indicators of the chart, so its revisions in any of them count. The largest is first.
    by_entity: dict[str, Revisions] = {}
    for revision, indicator in sorted(revisions, key=lambda r: r[0].size, reverse=True):
        by_entity.setdefault(revision.entity, []).append((revision, indicator))
    entities = [entity for entity, revisions in by_entity.items() if revisions[0][0].size >= TINY_REVISION]
    entities = entities[:MAX_ENTITIES]

    views = []
    while entities:
        first = by_entity[entities[0]]
        # In a scatter plot, a small value doesn't get lost next to a large one
        names = [e for e in entities if chart_type == "ScatterPlot" or _is_similar(by_entity[e], first)]
        names = names[: _max_entities(new_config)]
        entities = [entity for entity in entities if entity not in names]
        settings = {"selectedEntityNames": names, **_all_years(chart_type, first[0][0].year)}
        if chart_type == "LineChart" and new_config.get("stackMode") != "relative":
            settings |= _same_axis(old_config, new_config, [revision for name in names for revision in by_entity[name]])
        views.append(SuggestedView(f"{'More' if views else 'Largest'} changes: {_list(names)}", settings))
    return views


def _max_entities(config: dict[str, Any]) -> int:
    """How many entities fit in a view."""
    n_indicators = sum(dimension["property"] == "y" for dimension in config.get("dimensions", []))
    return max(1, min(MAX_ENTITIES, MAX_SERIES // max(1, n_indicators)))


def _is_similar(revisions: Revisions, others: Revisions) -> bool:
    """Whether two entities have values of a similar size, given their revisions."""
    size, other_size = _largest_value(revisions), _largest_value(others)
    if size is None or other_size is None:
        return size == other_size
    return max(size, other_size) <= SIMILAR_SIZE * min(size, other_size)


def _largest_value(revisions: Revisions) -> float | None:
    """The largest value that an entity had in the indicators where it was revised. None if they aren't numbers."""
    ranges = [revision.value_range for revision, _ in revisions if revision.value_range is not None]
    return max((abs(value) for range_ in ranges for value in range_), default=None)


def _same_axis(old_config: dict[str, Any], new_config: dict[str, Any], revisions: Revisions) -> dict[str, Any]:
    """The same y axis for both versions. Otherwise each one adapts to its values, which hides how they changed."""
    lows, highs = [], []
    for revision, indicator in revisions:
        old_factor, new_factor = _conversion_factors(old_config, new_config, indicator)
        if revision.value_range is None or old_factor != new_factor:
            return {}
        low, high = sorted(value * new_factor for value in revision.value_range)
        lows.append(low)
        highs.append(high)
    axis = {"max": max(highs)}
    # Line charts start at 0, unless they are told not to or go below it
    if (new_config.get("yAxis") or {}).get("min") == "auto" or min(lows) < 0:
        axis["min"] = min(lows)
    return {"yAxis": axis}


def _conversion_factors(
    old_config: dict[str, Any], new_config: dict[str, Any], indicator: IndicatorComparison
) -> tuple[float, float]:
    """What each version of the chart multiplies the values of an indicator by."""

    def _factor(config: dict[str, Any], id_: int | None, default: float) -> float:
        for dim in config.get("dimensions", []):
            if dim["variableId"] == id_:
                return (dim.get("display") or {}).get("conversionFactor") or default
        return default

    pair, (old_default, new_default) = indicator.pair, indicator.conversion_factors
    old = _factor(old_config, pair.old.id if pair.old else None, old_default)
    return old, _factor(new_config, pair.new.id if pair.new else None, new_default)


def _view_of_new_years(new_config: dict[str, Any], data: list[DataChange], chart_type: str) -> list[SuggestedView]:
    """The years that production doesn't have, with some of those before (or after) them."""
    spans = [(change.years_old, change.years_new) for change in data if change.time_interval == "year"]
    spans = [(old, new) for old, new in spans if old is not None and new is not None]
    if not spans:
        return []
    old_start, old_end = min(old[0] for old, _ in spans), max(old[1] for old, _ in spans)  # ty: ignore
    new_start, new_end = min(new[0] for _, new in spans), max(new[1] for _, new in spans)  # ty: ignore
    if new_end > old_end:  # ty: ignore
        first, last, start, end = old_end + 1, new_end, old_end - YEARS_BEFORE, "latest"  # ty: ignore
    elif new_start < old_start:  # ty: ignore
        first, last, start, end = new_start, old_start - 1, "earliest", old_start + YEARS_BEFORE  # ty: ignore
    else:
        return []
    name = f"New year: {last}" if first == last else f"New years: {first}–{last}"
    if chart_type not in CHARTS_OVER_TIME:
        start = end = last
    settings = {"tab": "chart", "minTime": start, "maxTime": end}

    # The entities of the chart may have no data in the new years
    entities = [entity for change in data for entity in change.entities_in_new_years if _can_show(new_config, entity)]
    if entities and not set(entities) & set(new_config.get("selectedEntityNames", [])):
        settings["selectedEntityNames"] = list(dict.fromkeys(entities))[: _max_entities(new_config)]
    return [SuggestedView(name, settings)]


def _all_years(chart_type: str, year: Any = None) -> dict[str, Any]:
    """Settings to see all years or, in charts that only show one, a given one."""
    if chart_type in CHARTS_OVER_TIME:
        return {"tab": "chart", "minTime": "earliest", "maxTime": "latest"}
    # In a config, dates are numbers that depend on the version of the data
    return {"tab": "chart", "minTime": year, "maxTime": year} if isinstance(year, int) else {"tab": "chart"}


def _can_show(config: dict[str, Any], entity: str, year: Any = None) -> bool:
    """Whether a reader can get to see an entity in the chart, in some year."""
    included = config.get("includedEntityNames")
    if entity in config.get("excludedEntityNames", []) or (included and entity not in included):
        return False
    start, end = config.get("timelineMinTime"), config.get("timelineMaxTime")
    if not isinstance(year, int):
        return True
    return not (isinstance(start, int) and year < start) and not (isinstance(end, int) and year > end)


def _list(names: Iterable[str]) -> str:
    names = list(names)
    more = len(names) - MAX_NAMED
    return ", ".join(names[:MAX_NAMED]) + (f" and {more} more" if more > 0 else "")
