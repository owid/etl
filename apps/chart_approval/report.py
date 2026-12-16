"""What changed in each chart of the diff, and whether a reader sees it when the chart opens.

Every chart is compared over all its entities and times, plus its text and settings, and goes in one of three groups:

- `unchanged`: nothing differs.
- `hidden`: something differs, but not in what the chart shows when it opens.
- `visible`: the opening view differs, or the script can't tell what it shows (then it says why).

The opening view depends on the chart. Lines and stacks: the selected entities within the chart's time range, minus the
times at which a stack lacks one of its parts, which Grapher doesn't draw. Bars: the selected entities at one time.
Maps: every country at one time, and the color each one gets. Scatter plots and Marimekko charts: every entity.

Reads only. The source line and the rest of the "about this data" text aren't compared: Metadata Diff shows them.
"""

import datetime as dt
import re
from bisect import bisect_left
from dataclasses import asdict, dataclass, field
from functools import lru_cache
from typing import Any

from apps.chart_approval.config_utils import (
    _round_values_intelligently,
    blank_variable_ids,
    clean_chart_config,
    get_indicator_metadata,
    resolve_defaults,
)
from apps.chart_approval.target import IndicatorAPI
from etl.http import session as http_session

UNCHANGED, HIDDEN, VISIBLE = "unchanged", "hidden", "visible"
# An opening view whose values change by at most about this much (in %) is called small
SMALL_CHANGE_PCT = 1
# Day 0 of Grapher's time axis, for indicators by day
EPOCH = dt.date(2020, 1, 21)

# What `tab` can name besides "chart", "map" and "table"
TAB_CHART_TYPES = {
    "line": "LineChart",
    "slope": "SlopeChart",
    "discrete-bar": "DiscreteBar",
    "marimekko": "Marimekko",
    "scatter": "ScatterPlot",
    "stacked-area": "StackedArea",
    "stacked-bar": "StackedBar",
    "stacked-discrete-bar": "StackedDiscreteBar",
    "dumbbell": "Dumbbell",
    "swimlane": "Swimlane",
}
SELECTED_OVER_TIME = {"LineChart", "SlopeChart", "Dumbbell", "StackedArea", "StackedBar"}
SELECTED_AT_ONE_TIME = {"DiscreteBar", "StackedDiscreteBar"}
EVERY_ENTITY = {"ScatterPlot", "Marimekko"}

# Settings a reader doesn't see until they do something. Any setting not listed counts as visible.
HIDDEN_SETTINGS = {
    "$schema",
    "id",
    "slug",
    "isPublished",
    "isInheritanceEnabled",
    "forceDatapage",
    "originUrl",
    "internalNotes",
    "variantName",
    "relatedQuestions",
    "addCountryMode",
    "peerCountryStrategy",
    "entityType",
    "entityTypePlural",
    "timelineMinTime",
    "timelineMaxTime",
    "hideTimeline",
    "chartTypes",
    "hasMapTab",
}
HIDDEN_DISPLAY_SETTINGS = {"tableDisplay", "description"}
ENTITY_NOTE = ".entityNotes."

# A point of the opening view: (position of the dimension, entity, time), or time None in a view of a single time,
# where the value comes with the time it is from: {key: (value, time)}.
View = dict[tuple[int, str, int | None], tuple[Any, int]]


@dataclass
class Indicator:
    """An indicator's data, on Grapher's time axis."""

    name: str
    points: dict[tuple[str, int], Any]
    codes: dict[str, str | None] = field(default_factory=dict)
    by_day: bool = False

    def label(self, time: int) -> str:
        return (EPOCH + dt.timedelta(days=time)).isoformat() if self.by_day else str(time)


@lru_cache(maxsize=512)
def load_indicator(data_url: str, metadata_url: str, round_values: bool = True) -> Indicator:
    response = http_session.get(data_url)
    response.raise_for_status()
    data = response.json()
    metadata = get_indicator_metadata(metadata_url)
    values = _round_values_intelligently(data["values"]) if round_values else data["values"]
    entities = {e["id"]: e for e in metadata.get("dimensions", {}).get("entities", {}).get("values", [])}
    names = {i: entities.get(i, {}).get("name", str(i)) for i in set(data["entities"])}
    display = metadata.get("display") or {}
    by_day = bool(display.get("yearIsDay"))
    shift = (dt.date.fromisoformat(display["zeroDay"]) - EPOCH).days if by_day and display.get("zeroDay") else 0
    return Indicator(
        name=display.get("name") or metadata.get("name") or data_url,
        points={(names[e], t + shift): v for e, t, v in zip(data["entities"], data["years"], values)},
        codes={entities[i]["name"]: entities[i].get("code") for i in names if i in entities},
        by_day=by_day,
    )


@dataclass
class Opening:
    """What a chart shows when it opens."""

    kind: str
    points: View = field(default_factory=dict)
    # The time a view of a single time is set to
    time: int | None = None
    # Why the opening view can't be told, or None
    undecided: str | None = None


def opening_view(config: dict[str, Any], indicators: list[Indicator]) -> Opening:
    """The points a chart draws when it opens. `config` has its defaults resolved (a missing field is the default)."""
    dimensions = config.get("dimensions") or []
    chart_types = config.get("chartTypes", ["LineChart", "DiscreteBar"])
    tab = config.get("tab", "chart")
    if tab == "chart":
        kind = chart_types[0] if chart_types else ("map" if config.get("hasMapTab") else "table")
    else:
        kind = TAB_CHART_TYPES.get(tab, tab)
    if kind == "map":
        return _map_view(config, indicators)

    y = [i for i, d in enumerate(dimensions) if d.get("property") == "y"]
    main = [i for i, d in enumerate(dimensions) if d.get("property") in ("y", "x")]
    if kind in SELECTED_OVER_TIME | SELECTED_AT_ONE_TIME:
        shown = set(config.get("selectedEntityNames") or [])
        if not shown:
            return Opening(kind, undecided="no entity is selected, so the chart picks what it opens with")
        used = y
    elif kind in EVERY_ENTITY:
        included = set(config.get("includedEntityNames") or [])
        shown = {e for i in main for e, _ in indicators[i].points if not included or e in included}
        shown -= set(config.get("excludedEntityNames") or [])
        used = list(range(len(dimensions)))
    else:
        return Opening(kind, undecided=f"the script doesn't know what a {kind} view opens with")
    if any(dimensions[i].get("targetYear") is not None for i in used):
        return Opening(kind, undecided="one of its indicators is fixed to a year of its own")

    drawn = {i: {(e, t): v for (e, t), v in indicators[i].points.items() if e in shown} for i in used}
    tolerances = {i: (dimensions[i].get("display") or {}).get("tolerance", 0) for i in used}
    if kind in ("StackedArea", "StackedBar") and config.get("missingDataStrategy") != "show":
        drawn = _complete_stacks(drawn, interpolated=kind == "StackedArea")
    low, high = config.get("timelineMinTime", "earliest"), config.get("timelineMaxTime", "latest")
    times = sorted(
        {
            t
            for i in (y if kind not in EVERY_ENTITY else main)
            for _, t in drawn[i]
            if (low == "earliest" or t >= low) and (high == "latest" or t <= high)
        }
    )
    if not times:
        return Opening(kind)
    if kind in EVERY_ENTITY:
        # A point needs a value in both axes, so the last time drawn can be earlier than the last one in either
        times = _times_with_all(drawn, main, times, tolerances) or times
    start, end = (
        _closest(times, config.get(bound, default))
        for bound, default in (("minTime", "earliest"), ("maxTime", "latest"))
    )
    # A line chart on a single time turns into bars
    if kind in SELECTED_AT_ONE_TIME or kind == "Marimekko" or start == end:
        points: View = {}
        for i in used:
            for entity, point in _at(drawn[i], end, tolerances[i]).items():
                points[(i, entity, None)] = point
        return Opening(kind, points, time=end)
    # In a scatter plot, a value can stand in for a time up to its tolerance away
    reach = {i: tolerances[i] if kind in EVERY_ENTITY else 0 for i in used}
    return Opening(
        kind,
        {(i, e, t): (v, t) for i in used for (e, t), v in drawn[i].items() if start - reach[i] <= t <= end + reach[i]},
    )


def _times_with_all(
    drawn: dict[int, dict], axes: list[int], times: list[int], tolerances: dict[int, float]
) -> list[int]:
    """The times at which some entity has a value in every axis, within each one's tolerance."""
    series: dict[str, dict[int, list[int]]] = {}
    for i in axes:
        for entity, t in sorted(drawn[i], key=lambda point: point[1]):
            series.setdefault(entity, {}).setdefault(i, []).append(t)

    def has(own: list[int], t: int, tolerance: float) -> bool:
        position = bisect_left(own, t - tolerance)
        return position < len(own) and own[position] <= t + tolerance

    complete = [s for s in series.values() if len(s) == len(axes)]
    return [t for t in times if any(all(has(s[i], t, tolerances[i]) for i in axes) for s in complete)]


def _map_view(config: dict[str, Any], indicators: list[Indicator]) -> Opening:
    dimensions = config.get("dimensions") or []
    position = map_dimension(config)
    settings = config.get("map") or {}
    if position is None:
        return Opening("map", undecided="it has no indicator to map")
    if settings.get("startTime") is not None:
        return Opening("map", undecided="it opens with one map per time")
    indicator = indicators[position]
    drawn = {(e, t): v for (e, t), v in indicator.points.items() if is_mapped(indicator.codes.get(e))}
    if not drawn:
        return Opening("map")
    time = _closest(sorted({t for _, t in drawn}), settings.get("time", "latest"))
    tolerance = settings.get("timeTolerance", (dimensions[position].get("display") or {}).get("tolerance", 0))
    strategy = settings.get("toleranceStrategy", "closest")
    return Opening("map", {(position, e, None): p for e, p in _at(drawn, time, tolerance, strategy).items()}, time=time)


def map_dimension(config: dict[str, Any]) -> int | None:
    """Position of the indicator the map draws: a dedicated one, or the first y."""
    properties = [d.get("property") for d in config.get("dimensions") or []]
    return next((properties.index(p) for p in ("map", "y") if p in properties), None)


def is_mapped(code: str | None) -> bool:
    """Whether the map draws an entity: countries have an ISO code, aggregates have none or one of ours."""
    return bool(code) and (code == "OWID_KOS" or (len(code) == 3 and code.isalpha()))  # ty: ignore


def _closest(times: list[int], bound: Any) -> int:
    if bound == "earliest":
        return times[0]
    if bound == "latest":
        return times[-1]
    return min(times, key=lambda t: abs(t - bound))


def _at(points: dict[tuple[str, int], Any], time: int, tolerance: float, strategy: str = "closest") -> dict[str, Any]:
    """Each entity's value at one time, or the closest within the tolerance: {entity: (value, time it is from)}."""
    best: dict[str, tuple[Any, int]] = {}
    for (entity, t), value in points.items():
        if abs(t - time) > tolerance:
            continue
        if (strategy == "backwards" and t > time) or (strategy == "forwards" and t < time):
            continue
        if entity not in best or abs(t - time) < abs(best[entity][1] - time):
            best[entity] = (value, t)
    return best


def _complete_stacks(drawn: dict[int, dict], interpolated: bool) -> dict[int, dict]:
    """Drop the points at times a stack can't draw: those where the entity lacks one of the stacked indicators.

    A stacked area fills gaps inside a series, so there only the times before its start or after its end are missing.
    """
    times: dict[tuple[int, str], set[int]] = {}
    for i, points in drawn.items():
        for entity, t in points:
            times.setdefault((i, entity), set()).add(t)
    bounds = {key: (min(own), max(own)) for key, own in times.items()}

    def has(i: int, entity: str, t: int) -> bool:
        if (i, entity) not in times:
            return False
        start, end = bounds[(i, entity)]
        return start <= t <= end if interpolated else t in times[(i, entity)]

    return {
        i: {(e, t): v for (e, t), v in points.items() if all(has(j, e, t) for j in drawn)}
        for i, points in drawn.items()
    }


def map_bin(value: Any, settings: dict[str, Any]) -> Any:
    """What decides a country's color on the map, or None when the bins follow from the data."""
    if isinstance(value, str):
        return value
    scale = settings.get("colorScale") or {}
    if scale.get("binningStrategy") != "manual":
        return None
    edges = scale.get("customNumericValues") or []
    # The first and last bins also take the values beyond the outer edges, so only the inner edges separate colors
    return sum(value > edge for edge in edges[1:-1]) if len(edges) > 1 else None


@dataclass
class ValueChange:
    """The changes of one kind in one entity of one indicator."""

    indicator: str
    entity: str
    # "changed", "added" (only on staging) or "removed" (only on production)
    kind: str
    # As a reader would write them, e.g. "1992-2017, 2020"
    years: str
    n: int
    # Whether the chart shows them when it opens, or None when the script can't tell
    in_view: bool | None
    # Of the largest change, for changed numbers
    largest_pct: float | None = None
    largest_year: str | None = None
    old: Any = None
    new: Any = None


@dataclass
class SettingChange:
    field: str
    old: Any
    new: Any
    in_view: bool


@dataclass
class ChartReport:
    chart_id: int
    slug: str
    title: str
    draft: bool
    status: str = VISIBLE
    opens_as: str = ""
    settings: list[SettingChange] = field(default_factory=list)
    values: list[ValueChange] = field(default_factory=list)
    # The time a view of a single time is set to, when it moves: "2025 instead of 2024"
    opens_on: str | None = None
    # Countries whose color changes on the map the chart opens with
    map_color_changes: list[str] = field(default_factory=list)
    # What the script couldn't decide or compare: the chart is in the visible group because of it
    undecided: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    # Why the chart can't be approved as it is (edited on production since, or not checked), or None
    production_problem: str | None = None
    # Whether the Chart Diff page lists it without changing its filters
    listed: bool = True

    @property
    def largest_pct(self) -> float:
        return max((abs(v.largest_pct or 0) for v in self.values if v.in_view), default=0)

    @property
    def is_small(self) -> bool:
        """Only small changes in the values of the opening view."""
        return (
            self.status == VISIBLE
            and not self.undecided
            and not self.map_color_changes
            and not self.opens_on
            and not any(s.in_view for s in self.settings)
            and all(v.kind == "changed" and v.largest_pct is not None for v in self.values if v.in_view)
            and round(self.largest_pct) <= SMALL_CHANGE_PCT
        )


def compare_chart(
    report: ChartReport,
    staging: dict[str, Any],
    production: dict[str, Any],
    api_staging: IndicatorAPI,
    api_production: IndicatorAPI,
    round_values: bool = True,
) -> ChartReport:
    """Fill in what differs between a chart's two configs and the data behind them. A reason `report.undecided` already
    has (the chart is published on one side only) isn't in the configs, so it is kept even when those are the same."""
    given = list(report.undecided)
    new, old = (
        resolve_defaults(clean_chart_config(c), a) for c, a in ((staging, api_staging), (production, api_production))
    )
    indicators_new, indicators_old = (
        [
            load_indicator(
                a.indicator_data_url(d["variableId"]), a.indicator_metadata_url(d["variableId"]), round_values
            )
            for d in config.get("dimensions") or []
        ]
        for config, a in ((new, api_staging), (old, api_production))
    )
    view_new, view_old = opening_view(new, indicators_new), opening_view(old, indicators_old)
    report.opens_as = view_new.kind
    shown = {entity for view in (view_new, view_old) for _, entity, _ in view.points}
    report.settings = setting_changes(new, old, view_new.kind, None if view_new.undecided else shown)
    if view_new.undecided:
        report.undecided.append(view_new.undecided)

    slots_new, slots_old = ([d.get("property") for d in c.get("dimensions") or []] for c in (new, old))
    if slots_new != slots_old:
        report.undecided.append("it has different indicators on staging, so the values weren't compared")
    elif view_new.kind == view_old.kind:
        report.values = value_changes(indicators_new, indicators_old, view_new, view_old)
        if view_new.time != view_old.time and view_new.time is not None and view_old.time is not None:
            label = indicators_new[0].label
            report.opens_on = f"{label(view_new.time)} instead of {label(view_old.time)}"
        if view_new.kind == "map":
            _compare_colors(report, new, old, indicators_new, indicators_old, view_new, view_old)
    else:
        report.undecided.append(f"it opens as a {view_new.kind} instead of a {view_old.kind}")
        report.values = value_changes(indicators_new, indicators_old, Opening(view_new.kind), Opening(view_old.kind))
    if view_new.undecided or view_new.kind != view_old.kind:
        for change in report.values:
            change.in_view = None

    in_view = any(x.in_view for x in [*report.settings, *report.values])
    if given or (report.undecided and (report.settings or report.values or slots_new != slots_old)):
        report.status = VISIBLE
    elif in_view or report.map_color_changes:
        report.status = VISIBLE
    else:
        report.status = HIDDEN if report.settings or report.values else UNCHANGED
    if report.status == UNCHANGED:
        report.undecided = []
    return report


def _compare_colors(report, new, old, indicators_new, indicators_old, view_new: Opening, view_old: Opening) -> None:
    settings_new, settings_old = new.get("map") or {}, old.get("map") or {}
    unknown = False
    for key in sorted(view_new.points.keys() & view_old.points.keys()):
        bins = map_bin(view_new.points[key][0], settings_new), map_bin(view_old.points[key][0], settings_old)
        if None in bins:
            unknown = True
        elif bins[0] != bins[1]:
            report.map_color_changes.append(key[1])
    position = map_dimension(new)
    # Automatic bins are worked out from every value of the indicator, the ones not on the map included
    if unknown and position is not None and indicators_new[position].points != indicators_old[position].points:
        report.undecided.append("the map's color bins are automatic, so a change in any value can move them")


def setting_changes(
    new: dict[str, Any], old: dict[str, Any], kind: str, shown: set[str] | None = None
) -> list[SettingChange]:
    """Every field that differs. `shown` are the entities of the opening view, or None when they aren't known."""
    changes = []
    leaves_new, leaves_old = _leaves(blank_variable_ids(new)), _leaves(blank_variable_ids(old))
    for path in sorted(leaves_new.keys() | leaves_old.keys()):
        a, b = leaves_new.get(path), leaves_old.get(path)
        if a == b:
            continue
        top = path.split(".")[0].split("[")[0]
        in_view = top not in HIDDEN_SETTINGS
        if top == "map":
            in_view = kind == "map"
        elif top in ("xAxis", "yAxis", "colorScale", "baseColorScheme", "minTime", "maxTime", "selectedEntityNames"):
            in_view = kind != "map"
        elif top == "dimensions" and any(part in HIDDEN_DISPLAY_SETTINGS for part in path.split(".")):
            in_view = False
        elif ENTITY_NOTE in path and shown is not None:
            in_view = path.split(ENTITY_NOTE)[1] in shown and kind != "map"
        changes.append(SettingChange(field=path, old=b, new=a, in_view=in_view))
    return changes


def _leaves(value: Any, path: str = "") -> dict[str, Any]:
    """Flatten a config to `a.b` paths. Lists stay whole, except the dimensions: `dimensions[0].display.unit`."""
    if isinstance(value, dict) and (value or not path):
        return {k: v for key, item in value.items() for k, v in _leaves(item, f"{path}.{key}" if path else key).items()}
    if path == "dimensions" and isinstance(value, list):
        return {k: v for i, item in enumerate(value) for k, v in _leaves(item, f"{path}[{i}]").items()}
    return {path: value}


def value_changes(
    new: list[Indicator], old: list[Indicator], view_new: Opening, view_old: Opening
) -> list[ValueChange]:
    """Every difference between the indicators, grouped by indicator, entity and kind, the largest first."""
    groups: dict[tuple[int, str, str, bool], dict[int, tuple[Any, Any]]] = {}
    moved: dict[tuple[int, str], int] = {}
    seen = {(i, e, t) for view in (view_new, view_old) for (i, e, _), (_, t) in view.points.items()}
    for key in view_new.points.keys() | view_old.points.keys():
        i, entity, _ = key
        a, b = view_new.points.get(key), view_old.points.get(key)
        if a == b:
            continue
        if a is None or b is None:
            kind, time = ("removed", b[1]) if a is None else ("added", a[1])  # ty: ignore
        else:
            kind, time = "changed", a[1]
            # The whole view moving to another time is said once, not for each entity
            if a[1] != b[1] and view_new.time == view_old.time:
                moved[(i, entity)] = b[1]
        groups.setdefault((i, entity, kind, True), {})[time] = (b and b[0], a and a[0])
    for i, (n, o) in enumerate(zip(new, old)):
        for entity, t in n.points.keys() | o.points.keys():
            a, b = n.points.get((entity, t)), o.points.get((entity, t))
            if a == b or (i, entity, t) in seen:
                continue
            kind = "removed" if (entity, t) not in n.points else "added" if (entity, t) not in o.points else "changed"
            groups.setdefault((i, entity, kind, False), {})[t] = (b, a)

    changes = []
    available = {i: sorted({t for _, t in [*new[i].points, *old[i].points]}) for i in {key[0] for key in groups}}
    for (i, entity, kind, in_view), points in groups.items():
        source = new[i]
        change = ValueChange(
            indicator=source.name,
            entity=entity,
            kind=kind,
            years=_time_ranges(sorted(points), available[i], source.label),
            n=len(points),
            in_view=in_view,
        )
        if kind == "changed":
            percentages = {t: _pct(b, a) for t, (b, a) in points.items()}
            largest = max(points, key=lambda t: abs(percentages[t]) if percentages[t] is not None else float("inf"))
            change.largest_pct, change.largest_year = percentages[largest], source.label(largest)
            change.old, change.new = points[largest]
            if in_view and (i, entity) in moved:
                change.years += f" (was {source.label(moved[(i, entity)])})"
        changes.append(change)
    # A change without a percentage (a category, a value that was zero) goes before the ones with one
    return sorted(
        changes,
        key=lambda c: (
            not c.in_view,
            c.kind == "changed",
            -c.n if c.kind != "changed" else 0,
            -(float("inf") if c.largest_pct is None else abs(c.largest_pct)),
            c.entity,
        ),
    )


def _pct(old: Any, new: Any) -> float | None:
    numbers = all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in (old, new))
    return 100 * (new - old) / abs(old) if numbers and old else None


def _time_ranges(times: list[int], available: list[int], label) -> str:
    """Join times that are next to each other in the data: `1992-2017, 2020`."""
    ranges: list[list[int]] = []
    for t in times:
        if ranges and bisect_left(available, t) == bisect_left(available, ranges[-1][1]) + 1:
            ranges[-1][1] = t
        else:
            ranges.append([t, t])
    return ", ".join(label(a) if a == b else f"{label(a)} to {label(b)}" for a, b in ranges)


# Output


def to_json(reports: list[ChartReport], staging: str, production: str, order_is_exact: bool, notes: list[str]) -> dict:
    return {
        "staging": staging,
        "production": production,
        "created_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "order_is_exact": order_is_exact,
        "notes": notes,
        # The charts `--from-report` approves
        "unchanged": [r.chart_id for r in reports if r.status == UNCHANGED and not r.production_problem],
        "charts": [
            asdict(r) | {"position": n, "small": r.is_small, "largest_pct": r.largest_pct}
            for n, r in enumerate(reports, start=1)
        ],
    }


def to_markdown(
    reports: list[ChartReport], staging: str, production: str, order_is_exact: bool, notes: list[str]
) -> str:
    counts = {s: sum(r.status == s for r in reports) for s in (VISIBLE, HIDDEN, UNCHANGED)}
    small = sum(r.is_small for r in reports)
    lines = [
        "# What changed in each chart",
        "",
        f"`{staging}` against {production}, {dt.date.today()}. Charts to review: {len(reports)}, "
        f"{counts[VISIBLE]} with a change in the view they open on ({small} of them of about {SMALL_CHANGE_PCT}% or less), "
        f"{counts[HIDDEN]} with changes only in what they don't show when they open, {counts[UNCHANGED]} unchanged.",
        "",
        "In the order Chart Diff shows them."
        if order_is_exact
        else "**The order is approximate**: the views and article references Chart Diff sorts by couldn't be read.",
        "Every entity and time of each chart was compared, plus its title, subtitle, note and settings. The source line "
        'and the "about this data" text weren\'t: see Metadata Diff.',
        "",
        *[f"- {note}" for note in notes],
        *([""] if notes else []),
        "| # | Chart | Change | What changed |",
        "|---|---|---|---|",
    ]
    for n, r in enumerate(reports, start=1):
        change = {HIDDEN: "Hidden", UNCHANGED: "None"}.get(r.status, "About 1% or less" if r.is_small else "Visible")
        draft = ", draft" if r.draft else ""
        lines.append(f"| {n} | {r.slug} ({r.chart_id}{draft}) | {change} | {_cell('. '.join(describe(r)) or '-')} |")
    return "\n".join(lines) + "\n"


def describe(r: ChartReport, limit: int = 4) -> list[str]:
    """The changes of a chart in a few phrases, what the reader sees first and the largest of those first."""
    parts = [r.production_problem] if r.production_problem else []
    parts += [f"Can't tell what it shows: {reason}" for reason in r.undecided]
    parts += [f"Opens on {r.opens_on}"] if r.opens_on else []
    parts += r.notes
    several = len({v.indicator for v in r.values}) > 1
    for in_view in (True, None, False):
        settings = [s for s in r.settings if s.in_view == in_view]
        values = [v for v in r.values if v.in_view == in_view]
        # The same change in several indicators is one phrase
        fields = list(dict.fromkeys(_setting_phrase(s) for s in sorted(settings, key=lambda s: ENTITY_NOTE in s.field)))
        setting_phrases = fields[:limit]
        if len(fields) > limit:
            setting_phrases.append(f"And {len(fields) - limit} more settings (all in the JSON file)")
        phrases = [_value_phrase(v, several) for v in values[:limit]]
        if len(values) > limit:
            entities = len({v.entity for v in values[limit:]})
            phrases.append(f"And {len(values) - limit} more changes, in {entities} entities (all in the JSON file)")
        if in_view and r.opens_as == "map" and (values or r.map_color_changes) and not r.undecided:
            countries = r.map_color_changes
            more = f" and {len(countries) - 10} more (all in the JSON file)" if len(countries) > 10 else ""
            phrases.append(
                f"{len(countries)} countries change color: {', '.join(countries[:10])}{more}"
                if countries
                else "No country changes color"
            )
        # What a setting does to the opening view matters more than the values. Out of it, it's the other way around
        phrases = setting_phrases + phrases if in_view else phrases + setting_phrases
        if phrases and in_view is False and r.status == VISIBLE:
            phrases[0] = f"Not shown when it opens: {phrases[0]}"
        parts += phrases
    return parts


def _setting_phrase(s: SettingChange) -> str:
    name = re.sub(r"^dimensions\[\d+\]\.", "", s.field)
    if ENTITY_NOTE in s.field:
        name = f"note under {s.field.split(ENTITY_NOTE)[1]}"
    return f"{name}: {_short(s.old)} → {_short(s.new)}"


def _value_phrase(v: ValueChange, several: bool) -> str:
    who = f"{v.entity}, {v.indicator}" if several else v.entity
    if v.kind != "changed":
        return f"{who}: {v.years} {v.kind}"
    size = f"{v.largest_pct:+.2g}%" if v.largest_pct is not None and abs(v.largest_pct) < 10 else None
    size = size or (f"{v.largest_pct:+.0f}%" if v.largest_pct is not None else f"{_short(v.old)} → {_short(v.new)}")
    return f"{who} {v.years}: {size}" if v.n == 1 else f"{who} {v.years}: up to {size} ({v.largest_year})"


def _short(value: Any, limit: int = 160) -> str:
    text = "(not set)" if value is None else str(value)
    return text if len(text) <= limit else f"{text[:limit]}… (cut)"


def _cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ")
