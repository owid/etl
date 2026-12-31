"""Detect what changed in each MDIM view between staging (source) and production (target).

No Streamlit here: `get_mdim_changes` reads both databases in bulk and `compute_mdim_changes`
turns those tables into one `MdimChange` per MDIM, with a `ViewChange` per view. The UI
(`mdim_diff.py`) groups views by their change signature, so a reviewer looks at one example of
each distinct change instead of every view.

A view is matched across environments by its `viewId` (derived from its dimension choices), and
its indicators by their catalog path *without the version*, so a version bump reads as
"indicator version" instead of as unrelated config changes on every view.

What counts as a change of a view:
- its config (the full chart config grapher renders the view from, in `chart_configs`),
  compared after mapping variable ids to versionless catalog paths;
- its entry in the MDIM config (view metadata, indicator display settings);
- its indicators: a different set, a new version, or new data/metadata (checksums).

A staging server lags behind master: production keeps changing after the server is created. As for
charts, config differences (and new or removed views and MDIMs) only count where staging rebuilt the
MDIM or view after its creation, and checksum differences only for datasets the branch rebuilt.
"""

import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd
from sqlalchemy.engine.base import Engine
from sqlalchemy.orm import Session

from apps.wizard.app_pages.chart_diff.chart_diff import (
    CONFIG_KEYS_IGNORE,
    EXCLUDE_METADATA_CHANGES,
    get_changed_dataset_paths,
)
from apps.wizard.utils import get_staging_creation_time
from etl.db import read_sql

# Top-level keys of a view's chart config that don't change what the view shows.
VIEW_CONFIG_KEYS_IGNORE = (*CONFIG_KEYS_IGNORE, "$schema")

# Top-level keys of the MDIM config that are not compared at the MDIM level: views are compared
# one by one, and the rest is bookkeeping (dataset dependencies, environment-specific download
# URLs, schema version).
MDIM_CONFIG_KEYS_IGNORE = ("views", "dependencies", "downloadPackage", "grapherConfigSchema", "catalogPath")

# Keys of a view entry in the MDIM config that are compared elsewhere: `config` through the view's
# chart config, `dimensions` through the viewId, `fullConfigId` is the id of that chart config.
VIEW_ENTRY_KEYS_IGNORE = ("config", "dimensions", "fullConfigId")

# Labels of changes that come from comparing indicators rather than configs.
DATA = "data"
METADATA = "metadata"
INDICATOR_VERSION = "indicator version"
INDICATORS = "indicators"
VIEW_METADATA = "view metadata"
INDICATOR_DISPLAY = "indicator display"
# Any other label is a top-level key of the view's chart config.
NON_CONFIG_LABELS = frozenset({DATA, METADATA, INDICATOR_VERSION, INDICATORS, VIEW_METADATA, INDICATOR_DISPLAY})

STATUS_LABELS = {"new": "new view", "removed": "removed view"}

# Readable names for change labels: the labels above, and the top-level chart config keys seen in
# MDIM views (other keys fall back to their name split into words).
LABEL_NAMES = {
    DATA: "Data",
    METADATA: "Indicator metadata",
    INDICATOR_VERSION: "Indicator version",
    INDICATORS: "Indicators swapped",
    VIEW_METADATA: "View metadata",
    INDICATOR_DISPLAY: "Indicator display",
    "new view": "New view",
    "removed view": "Removed view",
    "addCountryMode": "Entity selection mode",
    "baseColorScheme": "Color scheme",
    "chartTypes": "Chart types",
    "colorScale": "Color scale",
    "comparisonLines": "Comparison lines",
    "dimensions": "Dimensions",
    "entityType": "Entity name",
    "entityTypePlural": "Entity name (plural)",
    "excludedEntityNames": "Excluded entities",
    "hasMapTab": "Map tab",
    "hideAnnotationFieldsInTitle": "Title annotations",
    "includedEntityNames": "Included entities",
    "map": "Map settings",
    "maxTime": "End year",
    "minTime": "Start year",
    "note": "Footnote",
    "numDecimalPlaces": "Decimal places",
    "originUrl": "Origin URL",
    "relatedQuestions": "Related questions",
    "selectedEntityColors": "Entity colors",
    "selectedEntityNames": "Selected entities",
    "selectedFacetStrategy": "Facets",
    "sourceDesc": "Source",
    "tab": "Default tab",
    "timelineMaxTime": "Timeline end",
    "timelineMinTime": "Timeline start",
    "xAxis": "X axis",
    "yAxis": "Y axis",
}


def describe_label(label: str) -> str:
    """Readable name of a change label, e.g. "tab" -> "Default tab", "hideTimeline" -> "Hide timeline"."""
    if label in LABEL_NAMES:
        return LABEL_NAMES[label]
    words = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", label).split(" ")
    text = " ".join(word if len(word) > 1 and word.isupper() else word.lower() for word in words)
    return text[:1].upper() + text[1:]


@dataclass(frozen=True)
class ViewChange:
    view_id: str
    # "new" (only in staging), "removed" (only in production), "changed" or "unchanged".
    status: str
    # What changed, sorted: config keys (e.g. "subtitle") and the labels above.
    changes: tuple[str, ...] = ()
    # Chart config id of the view in each environment (`fullConfigId` in the MDIM config).
    source_config_id: str | None = None
    target_config_id: str | None = None
    # Indicators whose data changed, as (versionless catalog path, staging id, production id).
    data_changes: tuple[tuple[str, int, int], ...] = ()

    @property
    def labels(self) -> list[str]:
        """What to show for this view: its status if new or removed, otherwise what changed."""
        return [STATUS_LABELS[self.status]] if self.status in STATUS_LABELS else list(self.changes)

    @property
    def config_keys(self) -> list[str]:
        """The top-level chart config keys among the changes."""
        return [c for c in self.changes if c not in NON_CONFIG_LABELS]

    @property
    def signature(self) -> tuple[str, ...]:
        """Views with the same signature changed in the same way, so one of them stands for all."""
        return (self.status, *self.changes)


@dataclass
class MdimChange:
    catalog_path: str
    is_new: bool
    # Top-level keys of the MDIM config (outside views) that differ, e.g. "dimensions", "title".
    mdim_changes: tuple[str, ...]
    views: list[ViewChange] = field(default_factory=list)

    @property
    def changed_views(self) -> list[ViewChange]:
        return [v for v in self.views if v.status != "unchanged"]

    @property
    def unchanged_views(self) -> list[ViewChange]:
        return [v for v in self.views if v.status == "unchanged"]

    @property
    def has_changes(self) -> bool:
        return self.is_new or bool(self.mdim_changes) or bool(self.changed_views)

    @property
    def change_labels(self) -> list[str]:
        """Every kind of change in this MDIM, MDIM-level first, without repeats."""
        labels = dict.fromkeys(self.mdim_changes)
        for view in self.changed_views:
            labels.update(dict.fromkeys(view.labels))
        return list(labels)


def group_views(views: list[ViewChange], first_view_id: str | None = None) -> list[list[ViewChange]]:
    """Group views that changed in the same way.

    The group holding `first_view_id` (typically the MDIM's default view) comes first and starts
    with that view; the other groups follow, largest first. Within a group, views keep their order.
    """
    groups: dict[tuple[str, ...], list[ViewChange]] = {}
    for view in views:
        groups.setdefault(view.signature, []).append(view)

    def _first(group: list[ViewChange]) -> list[ViewChange]:
        return sorted(group, key=lambda v: v.view_id != first_view_id)

    ordered = sorted(groups.values(), key=lambda g: (all(v.view_id != first_view_id for v in g), -len(g)))
    return [_first(g) for g in ordered]


def strip_version(catalog_path: str) -> str:
    """Drop the version from an indicator catalog path (`grapher/ns/<version>/ds/tb#col`)."""
    parts = catalog_path.split("/")
    if len(parts) >= 5:
        parts[2] = "*"
    return "/".join(parts)


def normalize(obj: Any, id_to_path: dict[int, str], ignore_keys: tuple[str, ...] = ()) -> Any:
    """Make a config comparable across environments.

    Variable ids differ between environments (and versions), so they are replaced by versionless
    catalog paths wherever they appear: as `variableId`/`id` values and as strings in slug fields
    such as `sortColumnSlug` or `map.columnSlug`. `catalogPath` values lose their version too.
    `ignore_keys` are dropped at the top level only.
    """

    def _walk(o: Any) -> Any:
        if isinstance(o, dict):
            out = {}
            for k, v in o.items():
                if k in ("variableId", "id") and isinstance(v, int):
                    out[k] = id_to_path.get(v, v)
                elif k == "catalogPath" and isinstance(v, str):
                    out[k] = strip_version(v)
                else:
                    out[k] = _walk(v)
            return out
        if isinstance(o, list):
            return [_walk(v) for v in o]
        if isinstance(o, str) and o.isdigit() and int(o) in id_to_path:
            return id_to_path[int(o)]
        return o

    if isinstance(obj, dict):
        obj = {k: v for k, v in obj.items() if k not in ignore_keys}
    return _walk(obj)


def diff_keys(a: dict, b: dict) -> tuple[str, ...]:
    """Top-level keys whose values differ between `a` and `b`, sorted."""
    return tuple(sorted(k for k in a.keys() | b.keys() if a.get(k) != b.get(k)))


def _indicator_changes(
    vars_s: pd.DataFrame,
    vars_t: pd.DataFrame,
    staging_created_at: datetime,
    changed_datasets: set[str] | None,
) -> tuple[dict[tuple[str, str], set[str]], dict[tuple[str, str], list[tuple[str, int, int]]]]:
    """Indicator-related changes per (MDIM catalogPath, viewId), for views present in both environments.

    Returns the labels of each view, and the indicators whose data changed as (versionless catalog
    path, staging id, production id).

    Indicators are paired on (property, versionless catalog path). New versions count only for
    datasets the branch changes (when git can tell), and data and metadata checksums only for those
    also edited after the staging server was created, so differences that merely lag behind
    production don't show up.
    """
    key = ["catalogPath", "viewId"]
    changes: dict[tuple[str, str], set[str]] = {}
    data_changes: dict[tuple[str, str], list[tuple[str, int, int]]] = {}

    # A different set of indicators (one added, removed or swapped for another).
    def _indicator_sets(df: pd.DataFrame) -> dict[tuple, frozenset]:
        return {ix: frozenset(zip(g["property"], g["stripped"])) for ix, g in df.groupby(key)}

    sets_s, sets_t = _indicator_sets(vars_s), _indicator_sets(vars_t)
    for ix in sets_s.keys() | sets_t.keys():
        if sets_s.get(ix, frozenset()) != sets_t.get(ix, frozenset()):
            changes.setdefault(ix, set()).add(INDICATORS)

    pairs = vars_s.merge(vars_t, on=[*key, "property", "stripped"], suffixes=("_s", "_t"))
    if pairs.empty:
        return changes, data_changes

    # Datasets the branch changes (when git can tell). Without this, a version or checksum difference
    # may come from production having moved on.
    dataset_paths = pairs["variableCatalogPath_s"].fillna("").str.split("/").str[:4].str.join("/")
    rebuilt = dataset_paths.isin(changed_datasets) if changed_datasets is not None else True

    # Same indicator, new version.
    new_version = (pairs["variableCatalogPath_s"] != pairs["variableCatalogPath_t"]) & rebuilt
    for ix in pairs.loc[new_version].set_index(key).index:
        changes.setdefault(ix, set()).add(INDICATOR_VERSION)

    # New data or metadata, only for datasets rebuilt on this staging server.
    data_edited = (
        (pairs["dataChecksum_s"].fillna("") != pairs["dataChecksum_t"].fillna(""))
        & (pairs["dataEditedAt_s"] >= staging_created_at)
        & rebuilt
    )
    metadata_edited = (
        (pairs["metadataChecksum_s"].fillna("") != pairs["metadataChecksum_t"].fillna(""))
        & (pairs["metadataEditedAt_s"] >= staging_created_at)
        & rebuilt
    )
    for pattern in EXCLUDE_METADATA_CHANGES:
        metadata_edited &= ~pairs["variableCatalogPath_s"].fillna("").str.contains(pattern)
    for label, mask in ((DATA, data_edited), (METADATA, metadata_edited)):
        for ix in pairs.loc[mask].set_index(key).index:
            changes.setdefault(ix, set()).add(label)
    for row in pairs.loc[data_edited].itertuples(index=False):
        data_changes.setdefault((row.catalogPath, row.viewId), []).append(
            (row.stripped, int(row.variableId_s), int(row.variableId_t))
        )

    return changes, data_changes


def compute_mdim_changes(
    mdims_s: pd.DataFrame,
    mdims_t: pd.DataFrame,
    views_s: pd.DataFrame,
    views_t: pd.DataFrame,
    vars_s: pd.DataFrame,
    vars_t: pd.DataFrame,
    view_configs_s: dict[str, dict],
    view_configs_t: dict[str, dict],
    mdim_configs_s: dict[str, dict],
    mdim_configs_t: dict[str, dict],
    staging_created_at: datetime,
    changed_datasets: set[str] | None,
) -> list[MdimChange]:
    """Compare MDIMs and their views between staging (`_s`) and production (`_t`).

    Expected columns:
    - mdims: catalogPath, configMd5, updatedAt
    - views: catalogPath, viewId, chartConfigId, configMd5, updatedAt (of the view's chart config)
    - vars: catalogPath, viewId, property, variableId, variableCatalogPath, dataChecksum,
      metadataChecksum, dataEditedAt, metadataEditedAt (one row per indicator of a view)

    `view_configs_*` map chart config ids to configs, and `mdim_configs_*` map catalog paths to MDIM
    configs. Both are only needed where the md5s differ; a missing config counts as unchanged. They
    are per environment because a view keeps its chart config id when staging is cloned from production.
    """
    key = ["catalogPath", "viewId"]
    # Indicators are matched across environments on their catalog path without version.
    vars_s, vars_t = (
        df.assign(stripped=df["variableCatalogPath"].fillna(df["variableId"].astype(str)).map(strip_version))
        for df in (vars_s, vars_t)
    )
    indicator_changes, data_changes = _indicator_changes(vars_s, vars_t, staging_created_at, changed_datasets)

    # Variable id -> versionless catalog path, per environment (ids don't collide across them in
    # practice, but keeping them apart costs nothing).
    id_to_path_s = dict(zip(vars_s["variableId"], vars_s["stripped"]))
    id_to_path_t = dict(zip(vars_t["variableId"], vars_t["stripped"]))

    md5_t = dict(zip(mdims_t["catalogPath"], mdims_t["configMd5"]))
    updated_s = dict(zip(mdims_s["catalogPath"], mdims_s["updatedAt"]))
    views = views_s.merge(views_t, on=key, how="outer", suffixes=("_s", "_t"), indicator="side")
    # Swapping an indicator rewrites the view's chart config, so if staging didn't rewrite it, the
    # differences come from production.
    views["view_rebuilt"] = views["updatedAt_s"] >= staging_created_at
    views_by_mdim = dict(tuple(views.groupby("catalogPath")))

    results = []
    for catalog_path, md5 in zip(mdims_s["catalogPath"], mdims_s["configMd5"]):
        is_new = catalog_path not in md5_t
        # Whether staging rebuilt this MDIM. If it didn't, its config differences come from production
        # moving on since the staging server was created.
        rebuilt = updated_s[catalog_path] >= staging_created_at
        if is_new and not rebuilt:
            # Deleted in production after the staging server was created.
            continue

        # MDIM-level changes.
        mdim_changes: tuple[str, ...] = ()
        cfg_s, cfg_t = mdim_configs_s.get(catalog_path), mdim_configs_t.get(catalog_path)
        if rebuilt and not is_new and md5 != md5_t[catalog_path] and cfg_s is not None and cfg_t is not None:
            mdim_changes = diff_keys(
                normalize(cfg_s, id_to_path_s, MDIM_CONFIG_KEYS_IGNORE),
                normalize(cfg_t, id_to_path_t, MDIM_CONFIG_KEYS_IGNORE),
            )
        # View entries of the MDIM config, by chart config id.
        entries_s = {v.get("fullConfigId"): v for v in (cfg_s or {}).get("views", [])}
        entries_t = {v.get("fullConfigId"): v for v in (cfg_t or {}).get("views", [])}

        view_changes = []
        for row in views_by_mdim.get(catalog_path, views.iloc[:0]).itertuples(index=False):
            if row.side != "both" and not rebuilt:
                # Added or removed in production since the staging server was created.
                continue
            if is_new or row.side == "left_only":
                view_changes.append(ViewChange(row.viewId, "new", source_config_id=row.chartConfigId_s))
                continue
            if row.side == "right_only":
                view_changes.append(ViewChange(row.viewId, "removed", target_config_id=row.chartConfigId_t))
                continue

            labels = set(indicator_changes.get((catalog_path, row.viewId), set()))
            view_rebuilt = row.view_rebuilt
            if not view_rebuilt:
                labels.discard(INDICATORS)

            # The chart config grapher renders the view from (it can change without the MDIM config,
            # e.g. a subtitle inherited from the indicator).
            if view_rebuilt and row.configMd5_s != row.configMd5_t:
                conf_s, conf_t = view_configs_s.get(row.chartConfigId_s), view_configs_t.get(row.chartConfigId_t)
                if conf_s is not None and conf_t is not None:
                    labels.update(
                        diff_keys(
                            normalize(conf_s, id_to_path_s, VIEW_CONFIG_KEYS_IGNORE),
                            normalize(conf_t, id_to_path_t, VIEW_CONFIG_KEYS_IGNORE),
                        )
                    )

            # The view's entry in the MDIM config (view-level metadata, indicator display names).
            entry_s, entry_t = entries_s.get(row.chartConfigId_s), entries_t.get(row.chartConfigId_t)
            if rebuilt and entry_s is not None and entry_t is not None:
                for k in diff_keys(
                    normalize(entry_s, id_to_path_s, VIEW_ENTRY_KEYS_IGNORE),
                    normalize(entry_t, id_to_path_t, VIEW_ENTRY_KEYS_IGNORE),
                ):
                    labels.add({"metadata": VIEW_METADATA, "indicators": "dimensions"}.get(k, k))

            # `dimensions` of a chart config (and `indicators` of a view entry) are its indicators and their
            # display settings. A different set of indicators is already labelled from the indicators
            # themselves; what's left is display.
            if "dimensions" in labels:
                labels.discard("dimensions")
                if INDICATORS not in labels:
                    labels.add(INDICATOR_DISPLAY)

            view_changes.append(
                ViewChange(
                    row.viewId,
                    "changed" if labels else "unchanged",
                    tuple(sorted(labels)),
                    source_config_id=row.chartConfigId_s,
                    target_config_id=row.chartConfigId_t,
                    data_changes=tuple(sorted(data_changes.get((catalog_path, row.viewId), []))),
                )
            )

        results.append(MdimChange(catalog_path, is_new, mdim_changes, view_changes))
    return results


########################################################################################
# Database reads
########################################################################################
Q_MDIMS = """
select catalogPath, configMd5, updatedAt
from multi_dim_data_pages
where catalogPath is not null
order by updatedAt desc
"""

Q_VIEWS = """
select md.catalogPath, mx.viewId, mx.chartConfigId, cc.configMd5, cc.updatedAt
from multi_dim_x_chart_configs mx
join multi_dim_data_pages md on md.id = mx.multiDimId
join chart_configs cc on cc.id = mx.chartConfigId
where md.catalogPath is not null
"""

# Indicators of every view, read from the `dimensions` of its chart config.
Q_VIEW_VARIABLES = """
select
    md.catalogPath,
    mx.viewId,
    jt.property,
    v.id as variableId,
    v.catalogPath as variableCatalogPath,
    v.dataChecksum,
    v.metadataChecksum,
    d.dataEditedAt,
    d.metadataEditedAt
from multi_dim_x_chart_configs mx
join multi_dim_data_pages md on md.id = mx.multiDimId
join chart_configs cc on cc.id = mx.chartConfigId
join json_table(
    cc.config, '$.dimensions[*]' columns (property varchar(32) path '$.property', variableId int path '$.variableId')
) as jt
join variables v on v.id = jt.variableId
join datasets d on d.id = v.datasetId
where md.catalogPath is not null
"""


def _read_configs(engine: Engine, query: str, ids: list[str]) -> dict[str, dict]:
    if not ids:
        return {}
    df = read_sql(query, engine, params={"ids": tuple(ids)})
    return {k: json.loads(c) if isinstance(c, str) else c for k, c in zip(df["k"], df["config"])}


def read_chart_configs(engine: Engine, ids: list[str]) -> dict[str, dict]:
    """Chart configs by id."""
    return _read_configs(engine, "select id as k, config from chart_configs where id in %(ids)s", ids)


def get_mdim_changes(source_engine: Engine, target_engine: Engine) -> list[MdimChange]:
    """Compare all MDIMs on this staging server (source) with production (target)."""
    mdims_s, mdims_t = read_sql(Q_MDIMS, source_engine), read_sql(Q_MDIMS, target_engine)
    views_s, views_t = read_sql(Q_VIEWS, source_engine), read_sql(Q_VIEWS, target_engine)
    vars_s, vars_t = read_sql(Q_VIEW_VARIABLES, source_engine), read_sql(Q_VIEW_VARIABLES, target_engine)

    # Full configs are only needed where the md5s differ.
    views = views_s.merge(views_t, on=["catalogPath", "viewId"], suffixes=("_s", "_t"))
    differ = views[views["configMd5_s"] != views["configMd5_t"]]
    view_configs_s = read_chart_configs(source_engine, differ["chartConfigId_s"].tolist())
    view_configs_t = read_chart_configs(target_engine, differ["chartConfigId_t"].tolist())

    mdims = mdims_s.merge(mdims_t, on="catalogPath", suffixes=("_s", "_t"))
    mdims_differ = mdims.loc[mdims["configMd5_s"] != mdims["configMd5_t"], "catalogPath"].tolist()
    q_mdim_configs = "select catalogPath as k, config from multi_dim_data_pages where catalogPath in %(ids)s"
    mdim_configs_s = _read_configs(source_engine, q_mdim_configs, mdims_differ)
    mdim_configs_t = _read_configs(target_engine, q_mdim_configs, mdims_differ)

    with Session(source_engine) as session:
        staging_created_at = get_staging_creation_time(session)

    return compute_mdim_changes(
        mdims_s,
        mdims_t,
        views_s,
        views_t,
        vars_s,
        vars_t,
        view_configs_s,
        view_configs_t,
        mdim_configs_s,
        mdim_configs_t,
        staging_created_at,
        get_changed_dataset_paths(),
    )
