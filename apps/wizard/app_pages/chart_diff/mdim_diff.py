"""MDIM diff: compare multi-dimensional data pages (MDIMs) between staging and production.

This is rendered as a section of the chart-diff app. Unlike charts, MDIM configs are fully
defined in ETL (viz steps), so there is no approval workflow: merging the PR redeploys
them. This section exists to *review* the changes, not to approve them.

Each changed MDIM is a collapsed expander that renders only when opened. Inside, views that
changed in the same way (see `mdim_changes.py`) form one group, shown as a single live
production/staging pair of one of its views, the default view first. All views of a group and the
unchanged views are one toggle away.
"""

import difflib
import urllib.parse

import requests
import streamlit as st
from sqlalchemy.engine.base import Engine
from sqlalchemy.orm import Session
from structlog import get_logger

from apps.chart_approval.config_utils import get_variable_data_with_entities
from apps.wizard.app_pages.chart_diff.data_changes import DataChange, summarize_data_change
from apps.wizard.app_pages.chart_diff.mdim_changes import (
    DATA,
    INDICATOR_DISPLAY,
    INDICATOR_VERSION,
    INDICATORS,
    METADATA,
    VIEW_METADATA,
    MdimChange,
    ViewChange,
    describe_label,
    get_mdim_changes,
    group_views,
    read_chart_configs,
)
from apps.wizard.app_pages.chart_diff.utils import (
    SOURCE,
    TARGET,
    _display_view_options,
    _fill_missing_dimensions,
    prettify_date,
    st_display_option,
    truncate_lines,
)
from apps.wizard.utils.components import Pagination, mdim_chart, url_persist
from etl.files import yaml_dump
from etl.grapher import model as gm

log = get_logger()

# Maximum number of lines shown in config diffs
MAX_DIFF_LINES = 100

# What a change label means, shown when hovering its badge. Other labels are top-level keys of
# the view's chart config.
LABEL_HELP = {
    DATA: "The data of the view's indicators changed.",
    METADATA: (
        "The metadata of the view's indicators changed (shown on the data page and in the chart's sources). "
        "It includes the year range, so new years change it too."
    ),
    INDICATOR_VERSION: "The view uses a newer version of the same indicators.",
    INDICATORS: "The view shows different indicators than in production.",
    VIEW_METADATA: "The view's own metadata (data page text) in the MDIM config changed.",
    INDICATOR_DISPLAY: "How the view's indicators are displayed (name, color, unit…) changed.",
    "new view": "This view exists only in staging.",
    "removed view": "This view exists only in production.",
}

# MDIMs per page, and groups (or views) per page inside an MDIM. Each group is a pair of live charts.
MDIMS_PER_PAGE = 10
PAIRS_PER_PAGE = 5


def _fetch_mdims(
    source_engine: Engine, target_engine: Engine, catalog_path: str
) -> tuple[gm.MultiDimDataPage, gm.MultiDimDataPage | None]:
    """Fetch an MDIM from both environments (target may not have it)."""

    def _load(engine: Engine) -> gm.MultiDimDataPage | None:
        with Session(engine) as session:
            return gm.MultiDimDataPage.load_mdim(session, catalogPath=catalog_path)

    source_mdim = _load(source_engine)
    target_mdim = _load(target_engine)

    assert source_mdim is not None, f"MDIM {catalog_path} not found in staging."
    if source_mdim.slug is None:
        source_mdim.slug = catalog_path.split("/")[-1]

    return source_mdim, target_mdim


def _badges(labels: list[str] | tuple[str, ...], color: str = "orange", where: str = "the view's chart config") -> None:
    """One badge per change label, with what it means on hover. Call inside a horizontal container."""
    for label in labels:
        help_text = LABEL_HELP.get(label) or f"`{label}` in {where} changed."
        st.badge(describe_label(label), color=color, help=help_text)  # ty: ignore


def _yaml_diff(old: dict, new: dict) -> str:
    """Compact unified diff of two dicts as YAML: no file headers, and "..." between hunks."""
    lines = difflib.unified_diff(
        yaml_dump(old, width=100_000).splitlines(),  # ty: ignore
        yaml_dump(new, width=100_000).splitlines(),  # ty: ignore
        n=1,
        lineterm="",
    )
    lines = ["..." if line.startswith("@@") else line for line in lines if not line.startswith(("---", "+++"))]
    return "\n".join(lines[1:])


def _view_diff(view: ViewChange, views: "_MdimViews", configs_s: dict, configs_t: dict) -> str:
    """What changed in a view's chart config and MDIM config entry, limited to the changed keys."""
    conf_s, conf_t = configs_s.get(view.source_config_id) or {}, configs_t.get(view.target_config_id) or {}
    entry_s = views.entries_s.get(view.source_config_id) or {}
    entry_t = views.entries_t.get(view.target_config_id) or {}
    # Labels other than these are top-level chart config keys.
    keys = [k for k in view.changes if k not in LABEL_HELP]
    if INDICATOR_DISPLAY in view.changes:
        keys.append("dimensions")
    old = {k: conf_t.get(k) for k in keys}
    new = {k: conf_s.get(k) for k in keys}
    # Entry keys get a prefix, so they can't be mistaken for chart config keys.
    entry_keys = {VIEW_METADATA: "metadata", INDICATOR_DISPLAY: "indicators"}
    for label, key in entry_keys.items():
        if label in view.changes:
            old[f"view entry {key}"] = entry_t.get(key)
            new[f"view entry {key}"] = entry_s.get(key)
    return _yaml_diff(old, new) if old != new else ""


def _summary(change: MdimChange) -> str:
    """One-line summary of an MDIM's changes, used as its expander label."""
    # Views on staging (removed ones are listed among the changes).
    n_views = sum(v.status != "removed" for v in change.views)
    views_text = f"{n_views} view{'s' if n_views != 1 else ''}"
    if change.is_new:
        return f"**{change.catalog_path}** · new MDIM · {views_text}"
    parts = [f"**{change.catalog_path}**", views_text]
    if change.changed_views:
        parts.append(f"{len(change.changed_views)} changed")
    if change.change_labels:
        parts.append(", ".join(describe_label(label) for label in change.change_labels))
    elif not change.has_changes:
        parts.append("no changes")
    return " · ".join(parts)


class _MdimViews:
    """Look up the dimension choices and display name of each view of an MDIM."""

    def __init__(self, source_mdim: gm.MultiDimDataPage, target_mdim: gm.MultiDimDataPage | None):
        self.source_config = source_mdim.config
        self.target_config = target_mdim.config if target_mdim else {}
        # View entries of each MDIM config, by chart config id.
        self.entries_s = {v.get("fullConfigId"): v for v in self.source_config.get("views", [])}
        self.entries_t = {v.get("fullConfigId"): v for v in self.target_config.get("views", [])}
        # Choice names, by dimension slug and choice slug (removed views may use production's).
        self._names: dict[str, tuple[str, dict[str, str]]] = {}
        for config in (self.target_config, self.source_config):
            for dim in config.get("dimensions", []):
                self._names[dim["slug"]] = (
                    dim.get("name", dim["slug"]),
                    {c["slug"]: c.get("name", c["slug"]) for c in dim.get("choices", [])},
                )

    def dimensions(self, view: ViewChange) -> dict:
        if view.status == "removed":
            return self.entries_t.get(view.target_config_id, {}).get("dimensions", {})
        return self.entries_s.get(view.source_config_id, {}).get("dimensions", {})

    def _format(self, dimensions: dict) -> str:
        parts = []
        for slug, choice in dimensions.items():
            name, choices = self._names.get(slug, (slug, {}))
            parts.append(f"{name}: **{choices.get(choice, choice)}**")
        return " · ".join(parts)

    def label(self, view: ViewChange) -> str:
        return self._format(self.dimensions(view)) or view.view_id

    def scope(self, group: list[ViewChange]) -> str:
        """Dimension choices shared by every view of a group, e.g. "Fuel: **Gas**"."""
        first, *rest = [self.dimensions(v) for v in group]
        return self._format({k: c for k, c in first.items() if all(d.get(k) == c for d in rest)})

    def default_view_id(self, views: list[ViewChange]) -> str | None:
        """The view the MDIM opens on: its first view (ETL puts the default view first)."""
        first = next(iter(self.source_config.get("views", [])), {}).get("fullConfigId")
        return next((v.view_id for v in views if v.status != "removed" and v.source_config_id == first), None)


@st.cache_data(max_entries=256, ttl=600, show_spinner=False)
def _data_change(variable_id_s: int, variable_id_t: int) -> DataChange:
    """How an indicator's data changed, from the indicator data API of both environments."""
    new, new_entities = get_variable_data_with_entities(variable_id_s, SOURCE)
    old, old_entities = get_variable_data_with_entities(variable_id_t, TARGET)
    return summarize_data_change(old, old_entities, new, new_entities)


def _display_data_changes(view: ViewChange) -> None:
    """One line per indicator of the view whose data changed: years, entities and revised values."""
    for catalog_path, variable_id_s, variable_id_t in view.data_changes:
        name = catalog_path.split("#")[-1]
        try:
            with st.spinner(f"Comparing the data of `{name}`…"):
                summary = _data_change(variable_id_s, variable_id_t).describe()
        except requests.RequestException as e:
            summary = f":red[Could not load the data: {e}]"
        st.markdown(f":material/database: `{name}` · {summary}")


def _display_view_pair(
    view: ViewChange,
    dims: dict,
    source_mdim: gm.MultiDimDataPage,
    target_mdim: gm.MultiDimDataPage | None,
    catalog_path: str,
) -> None:
    """Live production and staging previews of one view, side by side."""
    kwargs = {"view": dims, "default_display": st.session_state.get("default_display")}
    col1, col2 = st.columns(2)
    with col1:
        if target_mdim is None:
            st.markdown("**Production**")
            st.info("This MDIM does not exist in production yet.")
        elif view.status == "new":
            st.markdown("**Production**")
            st.info("This view does not exist in production yet.")
        elif target_mdim.published:
            st.markdown(f"**Production** :material/event: {prettify_date(target_mdim)}")
            mdim_chart(f"{TARGET.site}/grapher/{target_mdim.slug}", **kwargs)
            if (target_mdim.config.get("presentation") or {}).get("pageType") == "data-explorer":
                st.caption(
                    ":material/info: Grapher adds the *Explore data on …* header to data explorers embedded from "
                    "another site, so it shows only on the production chart."
                )
        else:
            # Unpublished in production: use the admin preview (requires being logged in to the prod admin).
            st.markdown("**Production** :gray[:small[(unpublished — admin preview, requires login)]]")
            mdim_chart(f"{TARGET.admin_site}/grapher/{urllib.parse.quote(catalog_path, safe='')}", **kwargs)

    with col2:
        st.markdown(f":green[**Staging** :material/today: {prettify_date(source_mdim)}]")
        if view.status == "removed":
            st.info("This view was removed in staging.")
        else:
            # Use the admin preview: it always reflects the current DB config, even if the MDIM
            # has not been published or baked yet.
            mdim_chart(f"{SOURCE.admin_site}/grapher/{urllib.parse.quote(catalog_path, safe='')}", **kwargs)


def _display_group(
    group: list[ViewChange],
    views: _MdimViews,
    source_mdim: gm.MultiDimDataPage,
    target_mdim: gm.MultiDimDataPage | None,
    catalog_path: str,
    configs: tuple[dict, dict],
    key: str,
) -> None:
    """One group of identically changed views: what changed, one example pair, and a toggle for the rest."""
    first, n = group[0], len(group)
    with st.container(border=True):
        with st.container(horizontal=True, vertical_alignment="center"):
            _badges(first.labels)
            if n == 1:
                header = "**Only in this view**"
            else:
                scope = views.scope(group)
                header = f"**Same change in {n} views**" + (f" · all with {scope}" if scope else "")
            st.markdown(header, width="content")
        if diff := _view_diff(first, views, *configs):
            st.code(diff, language="diff", wrap_lines=True)
        st.caption(f"{'Example: ' if n > 1 else ''}{views.label(first)}")
        _display_data_changes(first)
        _display_view_pair(first, views.dimensions(first), source_mdim, target_mdim, catalog_path)
        if n > 1 and st.toggle(f"Show the other {n - 1} views with this change", key=f"{key}-all"):
            pagination = Pagination(group[1:], items_per_page=PAIRS_PER_PAGE, pagination_key=f"{key}-page")
            pagination.show_controls()
            for view in pagination.get_page_items():
                st.markdown(views.label(view))
                _display_data_changes(view)
                _display_view_pair(view, views.dimensions(view), source_mdim, target_mdim, catalog_path)


def _display_unchanged(
    unchanged: list[ViewChange],
    views: _MdimViews,
    source_mdim: gm.MultiDimDataPage,
    target_mdim: gm.MultiDimDataPage | None,
    catalog_path: str,
) -> None:
    """Browse unchanged views one at a time, with the view selectors."""
    if not unchanged or not st.toggle(f"Browse the {len(unchanged)} unchanged views", key=f"{catalog_path}-unchanged"):
        return
    dims = _fill_missing_dimensions([dict(views.dimensions(v)) for v in unchanged])
    assert source_mdim.slug
    selected = _display_view_options(source_mdim.slug, dims)
    view = unchanged[dims.index(selected)]
    _display_view_pair(view, views.dimensions(view), source_mdim, target_mdim, catalog_path)


@st.fragment
def _display_mdim(change: MdimChange, source_engine: Engine, target_engine: Engine) -> None:
    """An MDIM as a collapsed expander; its content renders only when it is open.

    A fragment, so opening an MDIM (or flipping a toggle inside it) reruns only this MDIM.
    """
    catalog_path = change.catalog_path
    expander = st.expander(
        _summary(change), key=f"mdim-open-{catalog_path}", on_change="rerun", icon=":material/dashboard:"
    )
    if not expander.open:
        return

    with expander:
        source_mdim, target_mdim = _fetch_mdims(source_engine, target_engine, catalog_path)
        views = _MdimViews(source_mdim, target_mdim)

        if change.mdim_changes:
            with st.container(horizontal=True, vertical_alignment="center"):
                st.markdown("MDIM-level changes:", width="content")
                _badges(change.mdim_changes, "violet", where="the MDIM config")
        if st.toggle("Show config", key=f"{catalog_path}-config"):
            _display_config(source_mdim.config, target_mdim.config if target_mdim else None)

        groups = group_views(change.changed_views, views.default_view_id(change.views))
        if not groups:
            st.success(
                "No view changed."
                if not change.mdim_changes
                else "No view changed beyond the MDIM-level changes above."
            )
        pagination = Pagination(groups, items_per_page=PAIRS_PER_PAGE, pagination_key=f"{catalog_path}-groups")
        pagination.show_controls()
        page = pagination.get_page_items()
        # Chart configs of the example view of each group on this page, to show what changed.
        configs = (
            read_chart_configs(source_engine, [g[0].source_config_id for g in page if g[0].source_config_id]),
            read_chart_configs(target_engine, [g[0].target_config_id for g in page if g[0].target_config_id]),
        )
        for group in page:
            _display_group(
                group,
                views,
                source_mdim,
                target_mdim,
                catalog_path,
                configs,
                key=f"{catalog_path}-group-{group[0].view_id}",
            )

        _display_unchanged(change.unchanged_views, views, source_mdim, target_mdim, catalog_path)


def _display_config(config_source: dict, config_target: dict | None) -> None:
    """Display MDIM config: the diff, plus each section side by side."""
    # Import here to avoid a hard dependency at module import time (chart_diff_show pulls in heavier deps).
    from apps.wizard.app_pages.chart_diff.chart_diff_show import compare_strings, st_show_diff

    container = st.container(border=True)
    with container:
        st.markdown("##### :material/data_object: Config")

        tab_diff, tab_base, tab_dimensions, tab_views = st.tabs(["Diff", "Base config", "Dimensions", "Views"])

    with tab_diff:
        # Download URLs and file sizes differ between environments by construction.
        def strip(config: dict) -> dict:
            return {k: v for k, v in config.items() if k != "downloadPackage"}

        diff_str = compare_strings(
            yaml_dump(strip(config_target)) if config_target else "",  # ty: ignore
            yaml_dump(strip(config_source)),  # ty: ignore
            fromfile="production",
            tofile="staging",
        )
        if diff_str == "":
            st.success("No differences found.")
        else:
            st_show_diff(truncate_lines(diff_str, MAX_DIFF_LINES))

    def display_section(tab, section_key: str | None = None):
        with tab:
            col1, col2 = st.columns(2)

            # Prepare content based on section_key
            if section_key is None:
                # Base config (excluding dimensions and views)
                content_source = {k: v for k, v in config_source.items() if k not in ("dimensions", "views")}
                content_target = (
                    {k: v for k, v in config_target.items() if k not in ("dimensions", "views")}
                    if config_target
                    else {}
                )
            else:
                # Specific section (dimensions or views)
                content_source = {section_key: config_source.get(section_key, [])}
                content_target = {section_key: config_target.get(section_key, [])} if config_target else {}

            with col1:
                st.markdown("**Production**")
                st.code(
                    truncate_lines(yaml_dump(content_target), MAX_DIFF_LINES),  # ty: ignore
                    line_numbers=True,
                    language="yaml",
                )
            with col2:
                st.markdown("**Staging**")
                st.code(
                    truncate_lines(yaml_dump(content_source), MAX_DIFF_LINES),  # ty: ignore
                    line_numbers=True,
                    language="yaml",
                )

    display_section(tab_base)
    display_section(tab_dimensions, "dimensions")
    display_section(tab_views, "views")


def st_show_mdim_diffs(source_engine: Engine, target_engine: Engine) -> None:
    """Render the MDIM diff section of the chart-diff app."""
    # Computed once per session, like the chart diffs (reload the page to recompute).
    if "mdim_changes" not in st.session_state:
        with st.spinner("Comparing MDIMs with production..."):
            st.session_state["mdim_changes"] = get_mdim_changes(source_engine, target_engine)
    changes: list[MdimChange] = st.session_state["mdim_changes"]
    if not changes:
        st.warning("No MDIMs found in the staging environment.")
        return

    # Top row: options
    col_show, col_tab = st.columns([3, 1], vertical_alignment="bottom")
    with col_show:
        show_unchanged = url_persist(st.toggle)(
            "Show unchanged",
            key="show_unchanged_mdims",
            value=False,
            help="Also list MDIMs that are identical in staging and production.",
        )
    with col_tab:
        st_display_option()

    changed = [c for c in changes if c.has_changes]
    listed = changed + ([c for c in changes if not c.has_changes] if show_unchanged else [])
    st.caption(
        f"{len(changed)} of {len(changes)} MDIMs on this staging server differ from production."
        + ("" if show_unchanged else " Only the changed ones are listed."),
        help="MDIM configs are fully defined in ETL, so there is nothing to approve here — merging your PR "
        "redeploys them. Open an MDIM to see one example of each distinct change across its views.",
    )
    if not listed:
        st.info('No MDIMs with changes. Turn on "Show unchanged" to browse all of them.')
        return

    pagination = Pagination(listed, items_per_page=MDIMS_PER_PAGE, pagination_key="mdims-page")
    pagination.show_controls()
    for change in pagination.get_page_items():
        _display_mdim(change, source_engine, target_engine)
