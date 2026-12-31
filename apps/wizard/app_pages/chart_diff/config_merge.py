"""Merge what changed in a chart in production into its version on staging, setting by setting.

No Streamlit here. A chart is in conflict if it changed in production after the staging server was created. Both versions
are compared with the chart as it was when staging was copied from production: what only production changed can be taken
over, what only staging changed stays, and what both changed needs a decision.

How the chart was back then comes from its revisions. Grapher adds one with each edit in the admin, so the last one that
both databases have is from before the copy. It only holds what the admin sets, on top of what the chart inherits from
its indicator and from ETL.
"""

import json
import re
from collections.abc import Iterable
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, NamedTuple

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from apps.chart_approval.config_utils import resolve_defaults
from apps.wizard.app_pages.chart_diff.chart_changes import (
    DISPLAY_KEYS_IGNORE,
    FIRST_SETTINGS,
    Indicator,
    pair_indicators,
    path_label,
)
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff, tags_are_equal
from apps.wizard.app_pages.chart_diff.masked_edits import load_chart_layers
from apps.wizard.app_pages.chart_diff.mdim_changes import VIEW_CONFIG_KEYS_IGNORE, describe_label
from etl.grapher.model import _extract_variable_ids_from_config, _remap_variable_ids

Config = dict[str, Any]
# Where a setting is: the keys that lead to it. For those of an indicator, one of them is its position in `dimensions`.
Path = tuple[str | int, ...]
Settings = dict[Path, Any]


class Versions(NamedTuple):
    """The same thing for each version of a chart: when staging was copied from production, and both of them now."""

    before: Any
    production: Any
    staging: Any


PRODUCTION = 1
STAGING = 2

DIMENSIONS: Path = ("dimensions",)
PUBLISHED: Path = ("published",)
TAGS: Path = ("tags",)
DATA_PAGE: Path = ("forceDatapage",)
INHERITANCE: Path = ("isInheritanceEnabled",)
# Settings of the chart rather than of its config, so its revisions don't have them
OUTSIDE_REVISIONS = (PUBLISHED, TAGS, DATA_PAGE, INHERITANCE)
LABELS = {
    DIMENSIONS: "Indicators",
    PUBLISHED: "Publication",
    TAGS: "Topic tags",
    DATA_PAGE: "Always has a data page",
    INHERITANCE: "Inherits settings from its indicator",
}
# Keys of an indicator in `dimensions` that don't say how the chart shows it
INDICATOR_KEYS_IGNORE = ("property", "variableId", "display.includeInTable", *DISPLAY_KEYS_IGNORE)


class Unknown:
    """Stands for a value that nothing tells."""


UNKNOWN = Unknown()


@dataclass(frozen=True)
class Revision:
    """An edit of a chart in the admin."""

    id: int
    created_at: datetime
    author: str
    config: Config


@dataclass(frozen=True)
class Difference:
    """A setting that production and staging don't have in common. A value is None where it isn't set."""

    path: Path
    label: str
    # When staging was copied from production
    before: Any
    production: Any
    staging: Any
    # The side that changed it since then. None if both did, or if there's no way to know.
    changed_in: int | None
    # Who changed it in production
    author: str | None = None
    # Indicators in production's value that staging doesn't have, so that it can't be used there
    missing_indicators: tuple[str, ...] = ()


@dataclass
class Merge:
    """What to put together from both versions of a chart."""

    differences: list[Difference]
    # The edits in production since staging was copied from it, oldest first
    edits: list[Revision] = field(default_factory=list)
    # Names of indicators by id
    names: dict[int, str] = field(default_factory=dict)

    @property
    def from_production(self) -> list[Difference]:
        return [d for d in self.differences if d.changed_in == PRODUCTION and not d.missing_indicators]

    @property
    def from_staging(self) -> list[Difference]:
        return [d for d in self.differences if d.changed_in == STAGING]

    @property
    def to_decide(self) -> list[Difference]:
        return [d for d in self.differences if d not in self.from_production and d not in self.from_staging]

    def readable(self, path: Path, value: Any) -> Any:
        """The value of a setting for people to read, such as the names of indicators instead of their ids."""
        if value is None or value is UNKNOWN:
            return value
        if path == PUBLISHED:
            return "Published" if value else "Draft"
        if path == TAGS:
            return [tag["name"] for tag in value]
        if path == DIMENSIONS:
            return [self._describe_indicator(dimension) for dimension in value]
        if isinstance(value, str) and re.fullmatch(r"-?\d+", value):
            return self.names.get(int(value), value)
        return value

    def _describe_indicator(self, dimension: Config) -> str:
        name = self.names.get(dimension["variableId"], f"Indicator {dimension['variableId']}")
        shown_as = (dimension.get("display") or {}).get("name")
        return f"{name} (shown as {shown_as})" if shown_as and shown_as != name else name


def load_merge(diff: ChartDiff, source_session: Session, target_session: Session) -> Merge:
    """Compare both versions of a chart with how it was when staging was copied from production."""
    assert diff.target_chart is not None
    before, edits = load_revisions(source_session, target_session, diff.chart_id)
    before_config = None
    if before is not None:
        layers = load_chart_layers(target_session, [diff.chart_id])[diff.chart_id]
        inherited = [layers.etl.indicator_config] if layers.inheritance_enabled else []
        before_config = merge_layers(*inherited, layers.etl.chart_config, before.config)

    staging = diff.source_chart.config
    known_ids = _extract_variable_ids_from_config([before_config, staging])
    production, missing = _with_staging_ids(diff.target_chart.config, known_ids, source_session, target_session)
    ids = _extract_variable_ids_from_config([before_config, production, staging])
    indicators = _load_indicators(source_session, "id", ids) | missing

    differences = compare_versions(before_config, production, staging, indicators, missing)
    authors = _authors([before, *edits]) if before is not None else {}
    # Revisions don't tell the indicators of a chart apart
    differences = [
        replace(d, author=authors.get(DIMENSIONS if d.path[:1] == DIMENSIONS else d.path)) for d in differences
    ]
    differences += _compare_outside_config(diff, source_session, target_session)
    return Merge(differences, edits, {i: indicator.name for i, indicator in indicators.items()})


def load_revisions(
    source_session: Session, target_session: Session, chart_id: int
) -> tuple[Revision | None, list[Revision]]:
    """The last revision of a chart from before staging was copied from production, and those of production since then."""
    ids = text("select id, createdAt from chart_revisions where chartId = :chart_id")
    source, target = (
        {(row.id, row.createdAt) for row in session.execute(ids, {"chart_id": chart_id})}
        for session in (source_session, target_session)
    )
    if not source & target:
        return None, []
    rows = target_session.execute(
        text("""
        select r.id, r.createdAt, coalesce(u.fullName, 'Someone') as author, r.config
        from chart_revisions r
        left join users u on u.id = r.userId
        where r.chartId = :chart_id and r.id >= :first
        order by r.id
        """),
        {"chart_id": chart_id, "first": max(source & target)[0]},
    )
    before, *edits = [
        Revision(r.id, r.createdAt, r.author, json.loads(r.config) if isinstance(r.config, str) else r.config)
        for r in rows
    ]
    return before, edits


def _with_staging_ids(
    production: Config, known_ids: set[int], source_session: Session, target_session: Session
) -> tuple[Config, dict[int, Indicator]]:
    """Production's config with the ids that its indicators have on staging, and the indicators that staging lacks.

    Those that the chart had before (`known_ids`) have the same id in both databases, as one is a copy of the other.
    Newer ones can have another id on staging, and theirs can belong to something else, so their catalog path counts.
    The ones that staging lacks get their id with a minus sign, which no indicator has.
    """
    ids = _extract_variable_ids_from_config(production)
    new = _load_indicators(target_session, "id", ids - known_ids)
    # Those without a catalog path are older than any staging server
    paths = {i: indicator.catalog_path for i, indicator in new.items() if indicator.catalog_path}
    on_staging = {
        i.catalog_path: i.id for i in _load_indicators(source_session, "catalogPath", paths.values()).values()
    }
    new_ids = {i: on_staging.get(path, -i) for i, path in paths.items()}
    if any(old != new for old, new in new_ids.items()):
        production = _remap_variable_ids(production, {i: new_ids.get(i, i) for i in ids})
    return production, {-i: replace(new[i], id=-i) for i in paths if new_ids[i] == -i}


def _load_indicators(session: Session, column: str, values: Iterable[Any]) -> dict[int, Indicator]:
    values = list(values)
    if not values:
        return {}
    q = text(f"select id, name, catalogPath from variables where {column} in :values")
    rows = session.execute(q.bindparams(bindparam("values", expanding=True)), {"values": values})
    return {row.id: Indicator(row.id, row.name, row.catalogPath) for row in rows}


def _authors(revisions: list[Revision]) -> dict[Path, str]:
    """Who changed each setting last, in a series of revisions."""
    authors = {}
    for older, newer in zip(revisions, revisions[1:]):
        old, new = split_settings(older.config), split_settings(newer.config)
        authors.update({path: newer.author for path in {*old, *new} if old.get(path) != new.get(path)})
    return authors


def merge_layers(*configs: Config) -> Config:
    """Put configs on top of each other as Grapher does: objects are merged, and anything else is replaced."""
    merged: Config = {}
    for config in configs:
        for key, value in config.items():
            are_objects = isinstance(value, dict) and isinstance(merged.get(key), dict)
            merged[key] = merge_layers(merged[key], value) if are_objects else value
    return merged


def split_settings(config: Config, prefix: Path = ()) -> Settings:
    """The settings in a config, by path. Lists stay whole, and empty objects don't count."""
    settings: Settings = {}
    for key, value in config.items():
        settings.update(split_settings(value, (*prefix, key)) if isinstance(value, dict) else {(*prefix, key): value})
    return settings


def compare_versions(
    before: Config | None,
    production: Config,
    staging: Config,
    indicators: dict[int, Indicator] | None = None,
    missing: Iterable[int] = (),
) -> list[Difference]:
    """The settings that production and staging don't have in common, and who changed them. Most visible ones first.

    `before` is None if nothing tells how the chart was. `missing` are the ids of the indicators that staging lacks.
    """
    indicators = indicators or {}
    versions = Versions(before or {}, production, staging)
    values = Versions(*(split_settings(version) for version in versions))
    # Only settings that make a difference to the chart are compared
    visible = Versions(*(_visible_settings(version) for version in versions))
    for of_indicators, *others in zip(_indicator_settings(before, production, staging, indicators), values, visible):
        for settings in others:
            settings.update(of_indicators)

    differences = []
    for path in dict.fromkeys([*visible.staging, *visible.production]):
        theirs, ours = visible.production.get(path), visible.staging.get(path)
        if theirs == ours:
            continue
        is_known = before is not None and path not in OUTSIDE_REVISIONS
        old = visible.before.get(path) if is_known else UNKNOWN
        value = values.production.get(path)
        differences.append(
            Difference(
                path=path,
                label=_label(path, staging, indicators),
                before=values.before.get(path) if is_known else UNKNOWN,
                production=value,
                staging=values.staging.get(path),
                changed_in=PRODUCTION if ours == old else STAGING if theirs == old else None,
                missing_indicators=tuple(
                    indicators[i].name for i in missing if re.search(rf"{i}\b", json.dumps(value))
                ),
            )
        )
    first = [(setting,) for setting in FIRST_SETTINGS]
    return sorted(differences, key=lambda d: first.index(d.path) if d.path in first else len(first))


def _visible_settings(config: Config) -> Settings:
    """The settings that make a difference to a chart, without those of its indicators."""
    shown = resolve_defaults({**config, "dimensions": []}, None)  # ty: ignore
    settings = split_settings({k: v for k, v in shown.items() if k not in (*VIEW_CONFIG_KEYS_IGNORE, *DIMENSIONS)})
    # A chart with an empty footnote looks like one without any
    return {path: value for path, value in settings.items() if (path, value) != (("note",), "")}


def _indicator_settings(
    before: Config | None, production: Config, staging: Config, indicators: dict[int, Indicator]
) -> Versions:
    """The indicators of each version of a chart, and how it shows each one (name, unit, color...), as settings.

    If production has the same indicators as before, what it changed in how they are shown can be merged even if staging
    moved to new versions of them. Otherwise, the indicators with all their settings are a single one.
    """
    versions = Versions(before or {}, production, staging)
    ids = Versions(*([(d["property"], d["variableId"]) for d in v.get("dimensions", [])] for v in versions))
    if before is None or ids.before != ids.production:
        return Versions(*({DIMENSIONS: version.get("dimensions", [])} for version in versions))

    settings = Versions({}, {}, {})
    for pair in pair_indicators(before, staging, indicators, indicators):
        if pair.old is None or pair.new is None:
            continue
        old, new = ids.before.index((pair.property, pair.old.id)), ids.staging.index((pair.property, pair.new.id))
        for shown, version, position in zip(settings, versions, (old, old, new)):
            for path, value in split_settings(version["dimensions"][position]).items():
                if ".".join(map(str, path)) not in INDICATOR_KEYS_IGNORE:
                    shown[(*DIMENSIONS, new, *path)] = value
    for shown, of_version in zip(settings, ids):
        shown[DIMENSIONS] = [{"property": prop, "variableId": i} for prop, i in of_version]
    return settings


def _label(path: Path, staging: Config, indicators: dict[int, Indicator]) -> str:
    if path in LABELS:
        return LABELS[path]
    if path[:1] != DIMENSIONS:
        return path_label(".".join(map(str, path)))
    _, position, *keys = path
    label = f"{describe_label('indicator display')} › {path_label('.'.join(map(str, keys)).removeprefix('display.'))}"
    indicator = indicators.get(staging["dimensions"][position]["variableId"])
    return f"{label} ({indicator.name})" if indicator and len(staging["dimensions"]) > 1 else label


def _compare_outside_config(diff: ChartDiff, source_session: Session, target_session: Session) -> list[Difference]:
    """Whether the chart is published, and its topic tags, if they differ. Approving the chart copies them as well."""
    assert diff.target_chart is not None
    differences = []
    if diff.publication_edited:
        published = [bool(chart.published) for chart in (diff.target_chart, diff.source_chart)]
        differences.append(Difference(PUBLISHED, LABELS[PUBLISHED], UNKNOWN, *published, changed_in=None))
    theirs, ours = diff.target_chart.tags(target_session), diff.source_chart.tags(source_session)
    if not tags_are_equal(theirs, ours):
        # If the tags on staging changed since it was created, production's may have changed too
        is_known = "tags" not in diff.change_types
        before, changed_in = (ours, PRODUCTION) if is_known else (UNKNOWN, None)
        differences.append(Difference(TAGS, LABELS[TAGS], before, theirs, ours, changed_in))
    return differences


def apply_settings(config: Config, values: Settings) -> Config:
    """A copy of a config with other values for some of its settings. Those with None are removed."""
    config = deepcopy(config)
    for path, value in values.items():
        if value is None:
            _remove(config, path)
        else:
            *parents, key = path
            where: Any = config
            for parent in parents:
                where = where.setdefault(parent, {}) if isinstance(where, dict) else where[parent]
            where[key] = value
    return config


def _remove(config: Any, path: Path) -> None:
    """Remove a setting, and the objects that this leaves empty."""
    key, *rest = path
    if isinstance(config, dict) and key not in config:
        return
    if rest:
        _remove(config[key], tuple(rest))
    if not rest or config[key] == {}:
        del config[key]
