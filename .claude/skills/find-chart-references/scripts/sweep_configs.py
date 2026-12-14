"""The configs behind the reference sweep's rows, for the audits that read them (`check-empty-entities`,
`check-hardcoded-years`).

Every config-bearing row of `find_references.py --json` (charts, MDim views, explorer views, narrative charts)
carries a `config_id`, so one `chart_configs` query fetches them all. Narrative charts are read through their merged
config (`AdminAPI.get_narrative_chart(id)["configFull"]`): the bare patch lacks every inherited field. When the admin
API can't be reached, the stored full config is used and a caveat says so (it lags an edit to the parent).
"""

from __future__ import annotations

import json
from urllib.parse import parse_qs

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


def ref_key(ref: dict) -> tuple[str, str, str]:
    """An article reference's subject and the view it selects (an MDim view is chosen by its query string)."""
    return (ref["subject_type"], str(ref["subject"]), ref.get("query_string") or "")


def load_mdim_views(env, refs: list[dict]) -> dict[str, dict]:
    """For each MDim an article references: its dimensions' choices, its default view's choices (which a link that
    leaves a dimension out takes), and the y-variables of each view, keyed by the view's choices."""
    slugs = sorted(
        {str(r["subject"]) for r in refs if r["surface"] in ARTICLE_SURFACES and r["subject_type"] == "mdim"}
    )
    if not slugs:
        return {}
    pages = env.read_sql(
        "SELECT slug, config FROM multi_dim_data_pages WHERE slug IN %(s)s", params={"s": tuple(slugs)}
    )
    found, config_ids = {}, {}
    for row in pages.itertuples():
        config = json.loads(row.config) if isinstance(row.config, str) else (row.config or {})
        choices = {d["slug"]: [c["slug"] for c in d.get("choices") or []] for d in config.get("dimensions") or []}
        views = config.get("views") or []
        # The default view is stored first (`Chart.sort_views_with_default_first`); the choices keep their order.
        default = (views[0].get("dimensions") or {}) if views else {}
        found[row.slug] = {"choices": choices, "views": {}, "default": default}
        for view in config.get("views") or []:
            if view.get("fullConfigId"):
                config_ids[view["fullConfigId"]] = (row.slug, frozenset((view.get("dimensions") or {}).items()))
    if config_ids:
        stored = env.read_sql("SELECT id, config FROM chart_configs WHERE id IN %(i)s", params={"i": tuple(config_ids)})
        for row in stored.itertuples():
            slug, choice = config_ids[row.id]
            config = json.loads(row.config) if isinstance(row.config, str) else (row.config or {})
            found[slug]["views"][choice] = y_ids(config)
    return found


def mdim_view_variables(mdim: dict, query_string: str) -> tuple[list[int], bool]:
    """The y-variables of the MDim view a link selects, and whether the view was pinned down: the link's choices,
    with a dimension it leaves out at the default view's choice. When that view doesn't exist, the views matching the link's
    own choices are pooled (resolved only if there is one)."""
    params = parse_qs(query_string.lstrip("?"))
    chosen = {d: params[d][0] for d in mdim["choices"] if d in params}
    stored = mdim.get("default") or {}
    default = {
        d: chosen.get(d, stored.get(d, options[0] if options else None)) for d, options in mdim["choices"].items()
    }
    if (exact := mdim["views"].get(frozenset(default.items()))) is not None:
        return sorted(exact), True
    candidates = [ids for view, ids in mdim["views"].items() if set(chosen.items()) <= set(view)]
    return sorted({v for ids in candidates for v in ids}), len(candidates) == 1


def subject_variables(
    refs: list[dict], configs: dict, mdims: dict | None = None, caveats: list[str] | None = None
) -> dict:
    """The variables behind each article reference, keyed by `ref_key`: an indicator is itself; a chart is its
    config's y-variables, found by the stable chart id (an article can use an old slug); an MDim is the view the link
    selects. Other containers (explorers), or an MDim view that can't be resolved, get the union of their views'
    variables, with a caveat."""
    by_name: dict[str, set[int]] = {}
    by_chart_id: dict[str, set[int]] = {}
    for (surface, key), (cfg, name) in configs.items():
        if surface in CONFIG_SURFACES and name:
            by_name.setdefault(str(name).split(":")[0], set()).update(y_ids(cfg))
        if surface in ("chart", "narrative chart"):
            by_chart_id.setdefault(f"{surface}:{key}", set()).update(y_ids(cfg))
    found = {}
    for ref in refs:
        if ref["surface"] not in ARTICLE_SURFACES:
            continue
        key = ref_key(ref)
        subject_type, subject = ref["subject_type"], str(ref["subject"])
        if subject_type == "indicator" and str(ref.get("subject_id", "")).isdigit():
            found[key] = [int(ref["subject_id"])]
        elif subject_type in ("chart", "narrative chart") and f"{subject_type}:{ref.get('subject_id')}" in by_chart_id:
            # By the stable id: an article can use a chart's old slug; a narrative chart has no slug of its own.
            found[key] = sorted(by_chart_id[f"{subject_type}:{ref['subject_id']}"])
        elif subject_type == "mdim" and mdims and subject in mdims:
            found[key], resolved = mdim_view_variables(mdims[subject], key[2])
            if not resolved and caveats is not None:
                caveats.append(
                    f"{ref.get('where', subject)}: the {subject} view this link opens wasn't pinned down; checked against "
                    "the views matching its choices"
                )
        else:
            found[key] = sorted(by_name.get(subject, set()))
            if subject_type in ("mdim", "explorer") and caveats is not None:
                caveats.append(
                    f"{ref.get('where', subject)}: the {subject_type} view this link selects wasn't resolved; checked "
                    "against all its views"
                )
    return found
