"""The configs behind the reference sweep's rows, for the audits that read them (`check-empty-entities`,
`check-hardcoded-years`).

Every config-bearing row of `find_references.py --json` (charts, MDim views, explorer views, narrative charts)
carries a `config_id`, so one `chart_configs` query fetches them all. Narrative charts are read through their merged
config (`AdminAPI.get_narrative_chart(id)["configFull"]`): the bare patch lacks every inherited field. When the admin
API can't be reached, the stored full config is used and a caveat says so (it lags an edit to the parent).
"""

from __future__ import annotations

import json

CONFIG_SURFACES = {"chart", "mdim view", "explorer view"}
# Every surface the sweep emits for an article or data-insight reference (raw-URL links and fragment links included).
ARTICLE_SURFACES = {"gdoc", "gdoc (url link)", "gdoc fragment", "gdoc (narrative chart)", "data insight"}


def load_configs(env, refs: list[dict], caveats: list[str]) -> dict:
    """{(surface, surface_id): (config, name)}: a chart is named by its slug, an MDim or explorer view by the sweep's
    `<slug>:<view>`, a narrative chart by its name in the sweep."""
    rows = {
        r["config_id"]: r for r in refs if r.get("config_id") and r["surface"] in CONFIG_SURFACES | {"narrative chart"}
    }
    if not rows:
        caveats.append("no config-bearing references in the sweep")
        return {}
    stored = env.read_sql("SELECT id, slug, config FROM chart_configs WHERE id IN %(ids)s", params={"ids": tuple(rows)})
    by_id = {
        r.id: (json.loads(r.config) if isinstance(r.config, str) else r.config, r.slug) for r in stored.itertuples()
    }
    configs, admin = {}, None
    for config_id, ref in rows.items():
        if config_id not in by_id:
            caveats.append(f"{ref['surface']} {ref.get('where')}: config {config_id} not found (unchecked)")
            continue
        cfg, slug = by_id[config_id]
        if ref["surface"] == "narrative chart":
            try:
                if admin is None:
                    from apps.chart_sync.admin_api import AdminAPI

                    admin = AdminAPI(env)
                cfg = admin.get_narrative_chart(int(ref["surface_id"]))["configFull"]
            except Exception as e:
                caveats.append(
                    f"narrative chart {ref['surface_id']}: merged config unavailable ({type(e).__name__}); used the stored one"
                )
        name = (slug or ref.get("where")) if ref["surface"] == "chart" else ref.get("where") or slug
        # An explorer view's surface_id is its explorer's slug, shared by every view: key views by their config.
        key = config_id if ref["surface"] == "explorer view" else ref.get("surface_id") or config_id
        configs[(ref["surface"], key)] = (cfg, name)
    return configs


def y_ids(cfg: dict) -> list[int]:
    return [
        int(d["variableId"]) for d in cfg.get("dimensions") or [] if d.get("property") == "y" and d.get("variableId")
    ]


def map_ids(cfg: dict) -> list[int]:
    """The map's own indicator when `map.columnSlug` sets one (stored as a string)."""
    slug = (cfg.get("map") or {}).get("columnSlug")
    return [int(slug)] if str(slug or "").isdigit() else []


def subject_variables(refs: list[dict], configs: dict) -> dict[tuple[str, str], list[int]]:
    """The variables behind each article reference's subject: an indicator is itself; a chart or an MDim is the
    y-variables of its configs in the sweep."""
    by_name: dict[str, set[int]] = {}
    by_chart_id: dict[str, set[int]] = {}
    for (surface, key), (cfg, name) in configs.items():
        if surface in CONFIG_SURFACES and name:
            by_name.setdefault(str(name).split(":")[0], set()).update(y_ids(cfg))
        if surface == "chart":
            by_chart_id.setdefault(str(key), set()).update(y_ids(cfg))
    found = {}
    for ref in refs:
        if ref["surface"] not in ARTICLE_SURFACES:
            continue
        key = (ref["subject_type"], str(ref["subject"]))
        if ref["subject_type"] == "indicator" and str(ref.get("subject_id", "")).isdigit():
            found[key] = [int(ref["subject_id"])]
        elif ref["subject_type"] == "chart" and str(ref.get("subject_id", "")) in by_chart_id:
            # An article on an old slug keeps it as `subject`; the chart id is stable.
            found[key] = sorted(by_chart_id[str(ref["subject_id"])])
        else:
            found[key] = sorted(by_name.get(str(ref["subject"]), set()))
    return found
