"""MDIM diff: compare multi-dimensional data pages (MDIMs) between staging and production.

This is rendered as a section of the chart-diff app. Unlike charts, MDIM configs are fully
defined in ETL (viz steps), so there is no approval workflow: merging the PR redeploys
them. This section exists to *review* the changes, not to approve them.

Each changed MDIM is a collapsed expander that renders only when opened. Inside, views that
changed in the same way (see `mdim_changes.py`) form one group, shown as a single live
production/staging pair of one of its views, the default view first. All views of a group and the
unchanged views are one toggle away.
"""

import urllib.parse

import streamlit as st
from sqlalchemy.engine.base import Engine
from sqlalchemy.orm import Session
from structlog import get_logger

from apps.wizard.app_pages.chart_diff.mdim_changes import (
    MdimChange,
    ViewChange,
    get_mdim_changes,
    group_views,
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


def _badges(labels: list[str] | tuple[str, ...], color: str = "orange") -> str:
    return " ".join(f":{color}-badge[{label}]" for label in labels)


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
        parts.append(", ".join(change.change_labels))
    elif not change.has_changes:
        parts.append("no changes")
    return " · ".join(parts)


class _MdimViews:
    """Look up the dimension choices and display name of each view of an MDIM."""

    def __init__(self, source_mdim: gm.MultiDimDataPage, target_mdim: gm.MultiDimDataPage | None):
        self.source_config = source_mdim.config
        self.target_config = target_mdim.config if target_mdim else {}
        self._dims_s = {v.get("fullConfigId"): v.get("dimensions", {}) for v in self.source_config.get("views", [])}
        self._dims_t = {v.get("fullConfigId"): v.get("dimensions", {}) for v in self.target_config.get("views", [])}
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
            return self._dims_t.get(view.target_config_id, {})
        return self._dims_s.get(view.source_config_id, {})

    def label(self, view: ViewChange) -> str:
        parts = []
        for slug, choice in self.dimensions(view).items():
            name, choices = self._names.get(slug, (slug, {}))
            parts.append(f"{name}: **{choices.get(choice, choice)}**")
        return " · ".join(parts) or view.view_id

    def default_view_id(self, views: list[ViewChange]) -> str | None:
        """The view the MDIM opens on: its first view (ETL puts the default view first)."""
        first = next(iter(self.source_config.get("views", [])), {}).get("fullConfigId")
        return next((v.view_id for v in views if v.status != "removed" and v.source_config_id == first), None)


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
    key: str,
) -> None:
    """One group of identically changed views: its changes, one example pair, and a toggle for the rest."""
    first = group[0]
    labels = first.labels
    with st.container(border=True):
        n = len(group)
        st.markdown(f"{_badges(labels)} · {n} view{'s' if n != 1 else ''} · {views.label(first)}")
        _display_view_pair(first, views.dimensions(first), source_mdim, target_mdim, catalog_path)
        if n > 1 and st.toggle(f"Show the other {n - 1} views with this change", key=f"{key}-all"):
            pagination = Pagination(group[1:], items_per_page=PAIRS_PER_PAGE, pagination_key=f"{key}-page")
            pagination.show_controls()
            for view in pagination.get_page_items():
                st.markdown(views.label(view))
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
            st.markdown(f"MDIM-level changes: {_badges(change.mdim_changes, 'violet')}")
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
        for group in pagination.get_page_items():
            _display_group(
                group, views, source_mdim, target_mdim, catalog_path, key=f"{catalog_path}-group-{group[0].view_id}"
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
