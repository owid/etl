"""ETL edits a chart won't show, because its admin config overrides them.

Grapher renders a chart as merge(parent indicator's ETL config, chart's ETL config, admin patch), and shows the parent
indicator's `description_short` when the chart has no subtitle. The admin patch (`charts.patchConfigId`) wins, so an
ETL edit to a field it also sets never reaches the chart, and chart-diff only shows it as a metadata change with
nothing on the chart to see.
"""

import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from apps.chart_pull.pull import field_overrides

# Indicator metadata Grapher shows in a config field the chart leaves empty (`effectiveSubtitle`),
# so a chart that sets that field itself hides it.
METADATA_FALLBACKS = {"description_short": "subtitle"}


def config_leaves(config: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Flatten a config to `a.b.c` paths. Lists stay whole, as Grapher's config merge treats them."""
    leaves = {}
    for key, value in config.items():
        path = f"{prefix}{key}"
        if isinstance(value, dict) and value:
            leaves.update(config_leaves(value, f"{path}."))
        else:
            leaves[path] = value
    return leaves


def override_leaves(config: dict[str, Any]) -> dict[str, Any]:
    """The fields an authored config layer sets, as `a.b.c` paths, without the identity keys every layer carries."""
    return config_leaves(field_overrides(config))


@dataclass
class EtlLayers:
    """What ETL puts into a chart's config in one environment."""

    indicator_config: dict[str, Any]
    chart_config: dict[str, Any]
    description_short: str | None

    def indicator_leaves(self) -> dict[str, Any]:
        return override_leaves(self.indicator_config)

    def leaves(self) -> dict[str, Any]:
        return {
            **self.indicator_leaves(),
            **override_leaves(self.chart_config),
            "description_short": self.description_short,
        }


@dataclass
class ChartConfigLayers:
    """A chart's admin patch next to what ETL puts into its config."""

    admin_patch: dict[str, Any]
    inheritance_enabled: bool
    etl: EtlLayers


def masked_etl_edits(
    admin_patch: dict[str, Any], etl_before: EtlLayers | None, etl_after: EtlLayers, inheritance_enabled: bool
) -> list[str]:
    """ETL edits that won't show on the chart, one markdown item per field.

    An edit is a field whose ETL value differs between production (`etl_before`) and staging (`etl_after`). The chart
    hides it when its admin patch sets the same field to another value, since that layer wins over ETL, or when
    inheritance is off and the field comes from the indicator's config, which then doesn't apply at all. Inheritance
    only governs the indicator's config: the chart's own ETL layer applies either way, so a field that layer sets on
    staging is shown and isn't reported as lost to inheritance. Fields the admin patch sets but ETL didn't change
    aren't reported: they are old overrides, not something this PR's work is lost to.

    A new chart (`etl_before` None) was never shown, so only its own ETL layer counts as an edit: its indicator's
    config and `description_short` are compared as unchanged, or every new admin chart with its own subtitle would
    be flagged.
    """
    if etl_before is None:
        etl_before = EtlLayers(etl_after.indicator_config, {}, etl_after.description_short)
    before = etl_before.leaves()
    after = etl_after.leaves()
    admin = override_leaves(admin_patch)
    indicator_paths = set(etl_after.indicator_leaves()) | set(etl_before.indicator_leaves())
    # Fields the staging chart's own ETL layer sets: shown whether or not inheritance is on
    chart_paths = set(override_leaves(etl_after.chart_config))

    masked = []
    for path in sorted(before.keys() | after.keys()):
        if before.get(path) == after.get(path):
            continue
        shown_in = METADATA_FALLBACKS.get(path, path)
        if shown_in in admin:
            # An admin value equal to the new ETL one (the same edit made in both places) hides nothing
            if admin[shown_in] != after.get(path):
                masked.append(
                    f"`{path}` (set in the admin)"
                    if shown_in == path
                    else f"`{path}` (the chart sets its own `{shown_in}` in the admin)"
                )
        elif not inheritance_enabled and path in indicator_paths and path not in chart_paths:
            masked.append(f"`{path}` (inheritance is off for this chart)")
    return masked


def load_chart_layers(session: Session, chart_ids: list[int]) -> dict[int, ChartConfigLayers]:
    """Admin patch and ETL layers of the given charts, in one query.

    The parent indicator comes from grapher's `charts_x_parents` view: the chart's single y-indicator, if it has one.
    """
    if not chart_ids:
        return {}
    q = text("""
    select
        c.id as chartId,
        c.isInheritanceEnabled,
        cc_patch.config as adminPatch,
        cc_etl.config as chartEtlConfig,
        cc_var.config as indicatorEtlConfig,
        v.descriptionShort
    from charts as c
    join chart_configs as cc_patch on cc_patch.id = c.patchConfigId
    left join chart_configs as cc_etl on cc_etl.id = c.patchConfigIdETL
    left join charts_x_parents as cxp on cxp.chartId = c.id
    left join variables as v on v.id = cxp.variableId
    left join chart_configs as cc_var on cc_var.id = v.patchConfigIdETL
    where c.id in :chart_ids
    """).bindparams(bindparam("chart_ids", expanding=True))
    rows = session.execute(q, {"chart_ids": list(chart_ids)}).mappings()

    def _config(value: str | dict | None) -> dict[str, Any]:
        return json.loads(value) if isinstance(value, str) else (value or {})

    return {
        row["chartId"]: ChartConfigLayers(
            admin_patch=_config(row["adminPatch"]),
            inheritance_enabled=bool(row["isInheritanceEnabled"]),
            etl=EtlLayers(
                indicator_config=_config(row["indicatorEtlConfig"]),
                chart_config=_config(row["chartEtlConfig"]),
                description_short=row["descriptionShort"],
            ),
        )
        for row in rows
    }
