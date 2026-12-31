"""Describe what changed in a chart between production and staging, in terms that a reviewer knows.

No Streamlit here. A chart changes in its settings, in its indicators (a new version of one, or another one in its
place), in their data and metadata, in its topic tags, or in whether it's published. `load_changes` lists what the
databases tell about many charts at once. The rest takes downloading the data and metadata of their indicators, which
`comparisons.py` does. `change_tags` sums it all up as tags, and `badges` puts them in as few badges as possible.
"""

import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, NamedTuple

from sqlalchemy.engine.base import Engine

from apps.chart_approval.config_utils import clean_chart_config, resolve_defaults
from apps.chart_approval.target import IndicatorAPI
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff
from apps.wizard.app_pages.chart_diff.data_changes import DataChange
from apps.wizard.app_pages.chart_diff.masked_edits import config_leaves
from apps.wizard.app_pages.chart_diff.mdim_changes import VIEW_CONFIG_KEYS_IGNORE, describe_label, strip_version
from etl.db import read_sql

# Settings that are listed first, because they're what a reader sees first.
FIRST_SETTINGS = ("title", "subtitle", "note")

# Metadata of an indicator that readers see on charts and data pages.
PUBLIC_METADATA = {
    "name": "Name",
    "presentation.titlePublic": "Public title",
    "presentation.titleVariant": "Title variant",
    "descriptionShort": "Short description",
    "descriptionKey": "Key description",
    "descriptionProcessing": "Processing notes",
    "descriptionFromProducer": "Description from producer",
    "unit": "Unit",
    "shortUnit": "Short unit",
    "display.name": "Display name",
    "display.unit": "Display unit",
    "display.shortUnit": "Display short unit",
    "presentation.attribution": "Attribution",
    "presentation.attributionShort": "Short attribution",
}
SOURCE_LABEL = "Source"

# What a change can be about: the chart itself, or the values or the texts of its indicators
CHART, DATA, METADATA = "Chart", "Data", "Metadata"
PART_COLORS = {CHART: "blue", DATA: "orange", METADATA: "yellow"}
# What a badge names of a part of the chart, if more changed in it than fits
MAX_IN_BADGE = 3

# Metadata that differs between two versions of an indicator without anyone having edited it.
METADATA_KEYS_IGNORE = {
    "id",
    "datasetId",
    "createdAt",
    "updatedAt",
    "dataChecksum",
    "metadataChecksum",
    "catalogPath",
    "shortName",
    "columnOrder",
    "datasetName",
    "datasetVersion",
    "timespan",
    "type",
    "schemaVersion",
    "patchConfigIdETL",
    "fullConfigIdETL",
    "dimensions",
}

# Display settings that every new version of some data changes: the day it starts counting from.
DISPLAY_KEYS_IGNORE = ("display.zeroDay",)

# Share of the values in both versions that have to be revised (other than slightly) to say that most of them were.
MOST = 0.5


@dataclass(frozen=True)
class SettingChange:
    """A setting of a chart (or a field of an indicator's metadata) with its value in production and on staging."""

    # Top-level setting, e.g. "Map settings"
    group: str
    # The setting itself, e.g. "Map settings › Color scale › Color scheme"
    label: str
    old: Any
    new: Any
    # Names of the indicators that it's about, for charts with several of them. Empty if it's about the whole chart.
    indicators: tuple[str, ...] = ()
    # Whether nobody changed it in the chart, which takes it from the metadata of its indicators
    from_metadata: bool = False


@dataclass(frozen=True)
class Indicator:
    id: int
    name: str
    catalog_path: str | None = None
    data_checksum: str | None = None
    metadata_checksum: str | None = None

    @property
    def version(self) -> str | None:
        """Version in the catalog path (`grapher/<namespace>/<version>/<dataset>/<table>#<indicator>`)."""
        parts = (self.catalog_path or "").split("/")
        return parts[2] if len(parts) >= 5 else None


@dataclass(frozen=True)
class IndicatorPair:
    """An indicator of the chart in production, and the one that takes its place on staging."""

    # Where the chart uses it: "y", "x", "size", "color" or "table"
    property: str
    old: Indicator | None
    new: Indicator | None
    # Whether both are the same indicator, possibly in different versions
    is_same_indicator: bool = True
    # Whether the data or the metadata changed. None if they have to be compared to know, as with a new version.
    data_changed: bool | None = None
    metadata_changed: bool | None = None

    @property
    def is_unchanged(self) -> bool:
        return self.data_changed is False and self.metadata_changed is False


@dataclass
class IndicatorComparison:
    """How the data and the metadata of an indicator changed."""

    pair: IndicatorPair
    data: DataChange | None = None
    metadata: list[SettingChange] = field(default_factory=list)
    # What charts multiply the values by, in production and on staging, unless they say otherwise
    conversion_factors: tuple[float, float] = (1, 1)


@dataclass
class ChartComparison:
    """What changed in a chart, once its indicators are compared too."""

    # Including the texts and units that the chart takes from its indicators
    settings: list[SettingChange]
    indicators: list[IndicatorComparison]


@dataclass
class ChartChanges:
    """What changed in a chart, as far as the databases tell."""

    settings: list[SettingChange] = field(default_factory=list)
    indicators: list[IndicatorPair] = field(default_factory=list)
    # The rest, once it's known (see `Comparisons.get`)
    comparison: ChartComparison | None = None


class Tag(NamedTuple):
    """Something that changed in a part of the chart or, without a `part`, the state that the chart is in."""

    text: str
    # Each part has its own color, and what needs no attention is gray
    color: str = "gray"
    part: str | None = None


class Badge(NamedTuple):
    text: str
    color: str
    # What didn't fit in the text
    more: tuple[str, ...] = ()


# How a chart shows its indicators: their names, units, colors...
INDICATOR_DISPLAY = describe_label("indicator display")
ENTITY_NOTES_IN_CONFIG = f"{INDICATOR_DISPLAY} › {describe_label('entityAnnotationsMap')}"
ENTITY_NOTES_SHOWN = f"{INDICATOR_DISPLAY} › {describe_label('entityNotes')} › "


NOT_COMPARED_YET = Tag("Comparing…", part=DATA)
NOT_COMPARED = Tag("Not compared", part=DATA)


def load_changes(diffs: Iterable[ChartDiff], source_engine: Engine, target_engine: Engine) -> dict[int, ChartChanges]:
    """What changed in each chart, by chart id. New charts have nothing to compare with, so theirs is empty."""
    diffs = list(diffs)
    modified = [diff for diff in diffs if diff.target_chart is not None]
    new_indicators = _load_indicators(source_engine, [diff.source_chart.config for diff in modified])
    old_indicators = _load_indicators(target_engine, [diff.target_chart.config for diff in modified])  # ty: ignore

    changes = {diff.chart_id: ChartChanges() for diff in diffs}
    for diff in modified:
        assert diff.target_chart is not None
        old_config, new_config = diff.target_chart.config, diff.source_chart.config
        pairs = pair_indicators(old_config, new_config, old_indicators, new_indicators)
        changes[diff.chart_id] = ChartChanges(
            settings=setting_changes(old_config, new_config, pairs) if "config" in diff.change_types else [],
            indicators=[_mark_changed(pair, diff) for pair in pairs],
        )
    return changes


def config_as_shown(config: dict[str, Any], api: IndicatorAPI | None = None) -> dict[str, Any]:
    """A chart config without the fields that make no difference, such as those equal to their default.

    With an `api`, it also has the texts and units that the chart takes from the metadata of its indicators.
    """
    config = {k: v for k, v in clean_chart_config(config).items() if k == "$schema" or k not in VIEW_CONFIG_KEYS_IGNORE}
    if api is not None:
        return resolve_defaults(config, api)
    # Without its dimensions there are no indicators to look up
    return resolve_defaults({**config, "dimensions": []}, api) | {"dimensions": config.get("dimensions", [])}  # ty: ignore


def _load_indicators(engine: Engine, configs: list[dict[str, Any]]) -> dict[int, Indicator]:
    """The indicators of some charts, by id."""
    ids = {dim["variableId"] for config in configs for dim in config.get("dimensions", [])}
    if not ids:
        return {}
    df = read_sql(
        "select id, name, catalogPath, dataChecksum, metadataChecksum from variables where id in %(ids)s",
        engine,
        params={"ids": tuple(ids)},
    )
    return {
        int(r.id): Indicator(int(r.id), r.name, r.catalogPath, r.dataChecksum, r.metadataChecksum)  # ty: ignore
        for r in df.itertuples()
    }


def pair_indicators(
    old_config: dict[str, Any],
    new_config: dict[str, Any],
    old_indicators: dict[int, Indicator],
    new_indicators: dict[int, Indicator],
) -> list[IndicatorPair]:
    """Match the indicators of both versions of a chart, among those used for the same property (y axis, color...).

    The same indicator has the same catalog path except for the version, or at least the same name. The ones left on
    both sides are taken as replacements of each other, in order.
    """

    def _indicators(config: dict[str, Any], indicators: dict[int, Indicator]) -> dict[str, list[Indicator]]:
        by_property: dict[str, list[Indicator]] = {}
        for dim in config.get("dimensions", []):
            indicator = indicators.get(dim["variableId"]) or Indicator(
                dim["variableId"], f"Indicator {dim['variableId']}"
            )
            by_property.setdefault(dim["property"], []).append(indicator)
        return by_property

    def _path(indicator: Indicator) -> str | None:
        return strip_version(indicator.catalog_path) if indicator.catalog_path else None

    old, new = _indicators(old_config, old_indicators), _indicators(new_config, new_indicators)
    pairs = []
    for prop in dict.fromkeys([*new, *old]):
        olds = list(old.get(prop, []))
        matches: dict[int, tuple[Indicator, bool]] = {}
        news = new.get(prop, [])
        for is_same, key in ((True, lambda i: i.id), (True, _path), (True, lambda i: i.name), (False, lambda i: "")):
            for position, indicator in enumerate(news):
                if position in matches or key(indicator) is None:
                    continue
                match = next((o for o in olds if key(o) == key(indicator)), None)
                if match is not None:
                    olds.remove(match)
                    matches[position] = (match, is_same)
        for position, indicator in enumerate(news):
            match, is_same = matches.get(position, (None, False))
            pairs.append(IndicatorPair(prop, match, indicator, is_same))
        pairs += [IndicatorPair(prop, indicator, None, False) for indicator in olds]
    return pairs


def unique_pairs(pairs: Iterable[IndicatorPair]) -> list[IndicatorPair]:
    """The indicators of a chart, each one once even if the chart uses it twice (e.g. for the y axis and the colors)."""
    unique: dict[tuple[Indicator | None, Indicator | None], IndicatorPair] = {}
    for pair in pairs:
        unique.setdefault((pair.old, pair.new), pair)
    return list(unique.values())


def _mark_changed(pair: IndicatorPair, diff: ChartDiff) -> IndicatorPair:
    """Fill in what is already known about the data and the metadata of an indicator, from their checksums."""
    if pair.old is None or pair.new is None:
        return pair
    if (pair.old.catalog_path or pair.old.id) != (pair.new.catalog_path or pair.new.id):
        return pair
    checksums = diff.modified_checksum
    if checksums is None or pair.new.catalog_path not in checksums.index:
        return replace(pair, data_changed=False, metadata_changed=False)
    changed = checksums.loc[[pair.new.catalog_path]].any()
    return replace(pair, data_changed=bool(changed["dataChecksum"]), metadata_changed=bool(changed["metadataChecksum"]))


def setting_changes(
    old_config: dict[str, Any],
    new_config: dict[str, Any],
    pairs: list[IndicatorPair],
    old_api: IndicatorAPI | None = None,
    new_api: IndicatorAPI | None = None,
) -> list[SettingChange]:
    """The settings that differ between two versions of a chart, one by one, with the most visible ones first.

    The indicators themselves aren't settings (see `pair_indicators`), but how the chart displays each one is. With the
    `*_api` of each version, what the chart takes from its indicators counts too (see `config_as_shown`).
    """
    if old_api is None or new_api is None:
        return _setting_changes(config_as_shown(old_config), config_as_shown(new_config), pairs)
    changes = _setting_changes(config_as_shown(old_config, old_api), config_as_shown(new_config, new_api), pairs)
    # What doesn't differ in the configs themselves comes from the indicators
    edited = {key for change in setting_changes(old_config, new_config, pairs) for key in _edit_keys(change)}
    return [replace(change, from_metadata=edited.isdisjoint(_edit_keys(change))) for change in changes]


def _edit_keys(change: SettingChange) -> list[tuple[str, str]]:
    """The setting that changed, for each of the indicators that it's about."""
    label = change.label
    if label.startswith(ENTITY_NOTES_SHOWN):
        # The notes under the names of entities are a single text in the config
        label = ENTITY_NOTES_IN_CONFIG
    return [(label, name) for name in change.indicators or ("",)]


def _setting_changes(
    old_config: dict[str, Any], new_config: dict[str, Any], pairs: list[IndicatorPair]
) -> list[SettingChange]:
    old_names, new_names = {}, {}
    for pair in pairs:
        # The same indicator gets the same name on both sides, whatever its id, so that only real changes are left
        if pair.old is not None:
            old_names[pair.old.id] = pair.new.name if pair.new and pair.is_same_indicator else pair.old.name
        if pair.new is not None:
            new_names[pair.new.id] = pair.new.name

    old, new = (
        _settings({k: _name_indicators(v, names) for k, v in config.items() if k not in VIEW_CONFIG_KEYS_IGNORE})
        for config, names in ((old_config, old_names), (new_config, new_names))
    )
    paths = [p for p in dict.fromkeys([*new, *old]) if p.split(".")[0] != "dimensions" and old.get(p) != new.get(p)]
    paths = sorted(paths, key=lambda p: FIRST_SETTINGS.index(p) if p in FIRST_SETTINGS else len(FIRST_SETTINGS))
    changes = [
        SettingChange(describe_label(path.split(".")[0]), path_label(path), old.get(path), new.get(path))
        for path in paths
    ]
    return changes + _indicator_setting_changes(old_config, new_config, pairs)


def _settings(config: dict[str, Any]) -> dict[str, Any]:
    """The settings in a config, or in a part of it, by path. An object without any of them says nothing."""
    return {path: value for path, value in config_leaves(config).items() if value != {}}


def _indicator_setting_changes(
    old_config: dict[str, Any], new_config: dict[str, Any], pairs: list[IndicatorPair]
) -> list[SettingChange]:
    """Changes in how the chart displays each of its indicators (name, unit, color...)."""

    def _display(config: dict[str, Any], pair: IndicatorPair, indicator: Indicator) -> dict[str, Any]:
        for dim in config.get("dimensions", []):
            if dim["variableId"] == indicator.id and dim["property"] == pair.property:
                settings = _settings({k: v for k, v in dim.items() if k not in ("variableId", "property")})
                return {k: v for k, v in settings.items() if k not in DISPLAY_KEYS_IGNORE}
        return {}

    # The same change in several indicators is listed once
    changes: dict[str, SettingChange] = {}
    names: dict[str, dict[int, str]] = {}
    for pair in pairs:
        if pair.old is None or pair.new is None:
            continue
        old, new = _display(old_config, pair, pair.old), _display(new_config, pair, pair.new)
        for path in dict.fromkeys([*new, *old]):
            if old.get(path) != new.get(path):
                key = json.dumps([path, old.get(path), new.get(path)], default=str)
                label = f"{INDICATOR_DISPLAY} › {path_label(path.removeprefix('display.'))}"
                changes.setdefault(key, SettingChange(INDICATOR_DISPLAY, label, old.get(path), new.get(path)))
                names.setdefault(key, {})[pair.new.id] = pair.new.name
    if len(unique_pairs(pairs)) < 2:
        return list(changes.values())
    return [replace(change, indicators=tuple(names[key].values())) for key, change in changes.items()]


def _name_indicators(value: Any, names: dict[int, str]) -> Any:
    """Replace the indicator ids in some settings, such as `map.columnSlug`, with the names of the indicators."""
    if isinstance(value, dict):
        return {k: _name_indicators(v, names) for k, v in value.items()}
    if isinstance(value, list):
        return [_name_indicators(v, names) for v in value]
    if isinstance(value, str) and value.isdigit():
        return names.get(int(value), value)
    return value


def path_label(path: str) -> str:
    """Readable name of a setting, given the keys that lead to it: "map.colorScale" -> "Map settings › Color scale"."""
    # Parts that aren't the name of a field, such as an entity, stay as they are
    return " › ".join(describe_label(part) if part[:1].islower() else part for part in path.split("."))


def metadata_changes(old: dict[str, Any], new: dict[str, Any], is_new_version: bool) -> list[SettingChange]:
    """The metadata of an indicator that differs, as served by the indicator API, with what readers see first.

    A new version of an indicator has other dates, links and citations in its origins, so of those only the source
    that is shown to readers counts.
    """
    old_leaves, new_leaves = _metadata_leaves(old, is_new_version), _metadata_leaves(new, is_new_version)
    paths = [p for p in dict.fromkeys([*PUBLIC_METADATA, *new_leaves, *old_leaves])]
    changes = []
    for path in paths:
        # No text and an empty one look the same
        old_value, new_value = old_leaves.get(path) or None, new_leaves.get(path) or None
        if old_value != new_value:
            label = PUBLIC_METADATA.get(path) or path_label(path)
            changes.append(SettingChange(label.split(" › ")[0], label, old_value, new_value))
    return changes


def group_metadata_changes(
    comparisons: Iterable[IndicatorComparison],
) -> list[tuple[SettingChange, list[IndicatorPair]]]:
    """The metadata changes of several indicators, with what readers see first. The same change is listed once."""
    changes: dict[str, tuple[SettingChange, list[IndicatorPair]]] = {}
    for comparison in comparisons:
        for change in comparison.metadata:
            key = json.dumps([change.label, change.old, change.new], default=str)
            changes.setdefault(key, (change, []))[1].append(comparison.pair)
    order = [*PUBLIC_METADATA.values(), SOURCE_LABEL]
    return sorted(changes.values(), key=lambda c: order.index(c[0].label) if c[0].label in order else len(order))


def describe_indicators(names: Sequence[str]) -> str:
    """The indicators that a change is about: the name of the only one, or how many there are."""
    return names[0] if len(names) == 1 else f"{len(names)} indicators" if names else ""


def _metadata_leaves(metadata: dict[str, Any], is_new_version: bool) -> dict[str, Any]:
    metadata = {k: v for k, v in metadata.items() if k not in METADATA_KEYS_IGNORE}
    origins = metadata.pop("origins", None) or []
    leaves = config_leaves(metadata)
    leaves = {k: v.strip() if isinstance(v, str) else v for k, v in leaves.items()}
    leaves[SOURCE_LABEL] = "; ".join(dict.fromkeys(_source(origin) for origin in origins))
    if not is_new_version:
        for i, origin in enumerate(origins, start=1):
            number = f" {i}" if len(origins) > 1 else ""
            leaves.update({f"origin{number}.{k}": v for k, v in config_leaves(origin).items() if k != "id"})
    return leaves


def _source(origin: dict[str, Any]) -> str:
    """How a chart cites an origin: its attribution, or its producer and the year it was published."""
    year = str(origin.get("datePublished") or "")[:4]
    return origin.get("attribution") or f"{origin.get('producer', 'Unknown')}{f' ({year})' if year else ''}"


def _tag(part: str, text: str, needs_attention: bool = True) -> Tag:
    return Tag(text, PART_COLORS[part] if needs_attention else "gray", part)


def data_tags(changes: list[DataChange]) -> list[Tag]:
    """Tags for how the data of a chart's indicators changed, all together."""
    if not changes:
        return []
    tags = []
    if any(c.n_revised_notably > MOST * c.n_common for c in changes):
        tags.append(_tag(DATA, "Most values revised"))
    elif any(c.n_revised_notably for c in changes):
        tags.append(_tag(DATA, "Values revised"))
    elif any(c.n_revised for c in changes):
        tags.append(_tag(DATA, "Tiny revisions", needs_attention=False))
    if any(c.n_removed_in_kept_entities for c in changes):
        tags.append(_tag(DATA, "Values removed"))
    if any(c.entities_removed for c in changes):
        tags.append(_tag(DATA, "Entities removed"))
    if any(c.has_new_years for c in changes):
        tags.append(_tag(DATA, "New years" if all(c.time_interval == "year" for c in changes) else "New dates"))
    if any(c.entities_added for c in changes):
        tags.append(_tag(DATA, "New entities"))
    if not tags and any(c.n_added for c in changes):
        tags.append(_tag(DATA, "New values"))
    return tags or [_tag(DATA, "Same values", needs_attention=False)]


def indicator_tags(pairs: list[IndicatorPair]) -> list[Tag]:
    """Tags for the indicators that a chart has now instead of others, that it has now, or that it doesn't anymore."""
    tags = []
    if any(pair.old and pair.new and not pair.is_same_indicator for pair in pairs):
        tags.append(_tag(DATA, "Different indicator"))
    if any(pair.old is None for pair in pairs):
        tags.append(_tag(DATA, "Indicator added"))
    if any(pair.new is None for pair in pairs):
        tags.append(_tag(DATA, "Indicator removed"))
    return tags


def change_tags(
    diff: ChartDiff,
    changes: ChartChanges,
    comparison: ChartComparison | None,
    without_comparison: Tag = NOT_COMPARED_YET,
) -> list[Tag]:
    """Everything that changed in a chart as tags: its state first, then each part of it.

    As long as there's no `comparison` of its indicators, one of the tags says so.
    """
    tags = []
    if diff.is_new:
        tags.append(Tag("New", "green"))
    if diff.is_draft:
        tags.append(Tag("Draft"))
    if diff.error:
        tags.append(Tag("Error", "red"))
    if diff.in_conflict:
        tags.append(Tag("Conflict", "red"))
    if diff.is_new:
        return tags
    n_status_tags = len(tags)

    # The chart
    settings = changes.settings if comparison is None else comparison.settings
    if diff.publication_edited:
        tags.append(_tag(CHART, "Published" if diff.source_chart.published else "Unpublished"))
    is_metadata_shown = [change.group == INDICATOR_DISPLAY and change.from_metadata for change in settings]
    edited = [change.group for change, is_metadata in zip(settings, is_metadata_shown) if not is_metadata]
    tags += [_tag(CHART, group) for group in dict.fromkeys(edited)]
    if "tags" in diff.change_types:
        tags.append(_tag(CHART, "Topic tags"))

    # Its indicators
    tags += indicator_tags(changes.indicators)
    if comparison is None:
        tags.append(without_comparison)
    else:
        tags += data_tags([indicator.data for indicator in comparison.indicators if indicator.data is not None])
    has_public_metadata = comparison is not None and _has_public_metadata_changes(comparison)
    if "metadata" in diff.change_types or has_public_metadata or any(is_metadata_shown):
        tags.append(_tag(METADATA, METADATA))

    if len(tags) == n_status_tags:
        tags.append(Tag("No visible changes"))
    return tags


def _has_public_metadata_changes(comparison: ChartComparison) -> bool:
    return any(change.label in PUBLIC_METADATA.values() for i in comparison.indicators for change in i.metadata)


def _in_a_list(text: str) -> str:
    return text[:1].lower() + text[1:]


def badges(tags: Iterable[Tag]) -> list[Badge]:
    """One badge for each part of the chart that changed, such as "Chart: title, map settings", and for each state."""
    groups: dict[str, list[Tag]] = {}
    for tag in tags:
        groups.setdefault(tag.part or tag.text, []).append(tag)

    result = []
    for name, group in groups.items():
        texts = [_in_a_list(tag.text) for tag in group if tag.text != name]
        n_shown = len(texts) if len(texts) <= MAX_IN_BADGE else MAX_IN_BADGE - 1
        text = f"{name}: {', '.join(texts[:n_shown])}" if texts else name
        color = next((tag.color for tag in group if tag.color != "gray"), "gray")
        result.append(Badge(text, color, tuple(texts[n_shown:])))
    return result


def kinds_of_change(tags: Iterable[Tag]) -> set[str]:
    """What a chart can be found by, in the words of its badges: each thing that changed, and the part that it's in."""
    kinds = set()
    for tag in tags:
        if tag.part is None or tag.text == tag.part:
            kinds.add(tag.text)
        elif tag != NOT_COMPARED_YET:
            kinds |= {tag.part, f"{tag.part}: {_in_a_list(tag.text)}"}
    return kinds


def sort_kinds(counts: dict[str, int]) -> list[str]:
    """Kinds of change in the order of the badges. Those in the same part of the chart follow it, the most common first."""
    parts = list(PART_COLORS)

    def _order(kind: str) -> tuple:
        part = kind.split(":")[0]
        return parts.index(part) if part in parts else -1, kind != part, -counts[kind], kind

    return sorted(counts, key=_order)
