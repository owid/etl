"""MDIM diff: compare multi-dimensional data pages (MDIMs) between staging and production.

This is rendered as a section of the chart-diff app. Unlike charts, MDIM configs are fully
defined in ETL (viz steps), so there is no approval workflow: merging the PR redeploys
them. This section exists to *review* the changes, not to approve them.

Each changed MDIM is a collapsed expander that renders only when opened. Inside are two tabs:
- Browse (opens first): the MDIM's dropdowns over all its views, driving one live production/staging
  pair, with what changed in the selected view. It opens on the default view if that changed,
  otherwise on the first changed view.
- Views by change: every view of the MDIM, in groups of views that changed in exactly the same way
  (see `mdim_changes.py`), plus one group of unchanged views. Each group is a row whose header names
  the changes and the dimension choices its views share; opening it loads all its views (config
  diff, data changes, live production/staging pair).
Only the open tab and open groups render.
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
    prettify_date,
    st_display_option,
    truncate_lines,
)
from apps.wizard.utils.components import Pagination, mdim_chart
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

# MDIMs per page, and views per page in an open group (each view is a pair of live charts).
MDIMS_PER_PAGE = 10
VIEWS_PER_PAGE = 10
# A config diff longer than this many lines scrolls inside a box of fixed height (px), so it doesn't push the charts down.
DIFF_SCROLL_LINES = 15
DIFF_MAX_HEIGHT = 360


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


def _view_diff(view: ViewChange, views: "_MdimViews", configs_s: dict, configs_t: dict) -> dict[str, str]:
    """What changed in a view's chart config and MDIM config entry, as a diff per changed key.

    One diff per key keeps each key's lines together, and lets a group show a key once when it changed
    the same way in all its views.
    """
    conf_s, conf_t = configs_s.get(view.source_config_id) or {}, configs_t.get(view.target_config_id) or {}
    entry_s = views.entries_s.get(view.source_config_id) or {}
    entry_t = views.entries_t.get(view.target_config_id) or {}
    keys = view.config_keys
    if INDICATOR_DISPLAY in view.changes:
        keys.append("dimensions")
    old = {k: conf_t.get(k) for k in keys}
    new = {k: conf_s.get(k) for k in keys}
    # Entry keys get a prefix, so they can't be mistaken for chart config keys. The entry's `indicators`
    # name swapped indicators by catalog path, where the chart config's `dimensions` only has their ids.
    entry_keys = {VIEW_METADATA: "metadata", INDICATOR_DISPLAY: "indicators", INDICATORS: "indicators"}
    for label, key in entry_keys.items():
        if label in view.changes:
            old[f"view entry {key}"] = entry_t.get(key)
            new[f"view entry {key}"] = entry_s.get(key)
    if INDICATORS in view.changes and old.get("view entry indicators") == new.get("view entry indicators"):
        old["dimensions"], new["dimensions"] = conf_t.get("dimensions"), conf_s.get("dimensions")
    return {k: _yaml_diff({k: old[k]}, {k: new[k]}) for k in old if old[k] != new[k]}


def _needs_config(view: ViewChange) -> bool:
    """Whether the view's diff reads its chart configs (other changes don't show in them)."""
    return bool(view.config_keys) or INDICATOR_DISPLAY in view.changes or INDICATORS in view.changes


def _summary(change: MdimChange) -> str:
    """One-line summary of an MDIM's changes, used as its expander label."""
    # Views on staging (removed ones are listed among the changes).
    n_views = sum(v.status != "removed" for v in change.views)
    views_text = f"{n_views} view{'s' if n_views != 1 else ''}"
    if change.is_new:
        return f"**{change.catalog_path}** · new MDIM · {views_text}"
    parts = [f"**{change.catalog_path}**", views_text]
    # Removed views are counted apart, since they aren't among the views on staging.
    n_removed = len(change.views) - n_views
    if n_changed := len(change.changed_views) - n_removed:
        parts.append(f"{n_changed} changed")
    if n_removed:
        parts.append(f"{n_removed} removed")
    if change.change_labels:
        parts.append(", ".join(describe_label(label) for label in change.change_labels))
    return " · ".join(parts)


def _escape(text: str) -> str:
    """Text safe inside a markdown directive such as a badge, whose content ends at the first `]`."""
    return text.replace("[", "(").replace("]", ")")


def _badge_text(text: str, color: str = "blue") -> str:
    """A markdown badge, blue by default (as for a dimension choice)."""
    return f":{color}-badge[{_escape(text)}]"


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
        for config in (self.source_config, self.target_config):
            for dim in config.get("dimensions", []):
                if dim["slug"] in self._names:
                    continue
                self._names[dim["slug"]] = (
                    dim.get("name", dim["slug"]),
                    {c["slug"]: c.get("name", c["slug"]) for c in dim.get("choices", [])},
                )

    def dimensions(self, view: ViewChange) -> dict:
        if view.status == "removed":
            return self.entries_t.get(view.target_config_id, {}).get("dimensions", {})
        return self.entries_s.get(view.source_config_id, {}).get("dimensions", {})

    def slugs(self, views: list[ViewChange]) -> list[str]:
        """Dimension slugs of the given views, in the MDIM's order."""
        present = {slug for v in views for slug in self.dimensions(v)}
        return [slug for slug in self._names if slug in present]

    def choices(self, slug: str, views: list[ViewChange]) -> list:
        """Choices of a dimension among the given views, in the MDIM's order (None if a view lacks it)."""
        present = {self.dimensions(v).get(slug) for v in views}
        ordered = [c for c in self._names.get(slug, (slug, {}))[1] if c in present]
        return ordered + sorted((c for c in present if c not in ordered), key=str)

    def dimension_name(self, slug: str) -> str:
        return self._names.get(slug, (slug, {}))[0]

    def choice_name(self, slug: str, choice: str | None) -> str:
        if choice is None:
            return "—"
        # Stripped, since a name with surrounding spaces (or none at all) breaks the bold markdown of its badge.
        return self._names.get(slug, (slug, {}))[1].get(choice, choice).strip() or "—"

    def badges(self, dimensions: dict) -> str:
        """Dimension choices as markdown badges, the dimension name in gray and the choice in bold blue."""
        return " ".join(
            f":blue-badge[:gray[{_escape(self.dimension_name(slug))}:] **{_escape(self.choice_name(slug, choice))}**]"
            for slug, choice in dimensions.items()
        )

    def shared_dimensions(self, group: list[ViewChange]) -> dict:
        """Dimension choices every view of a group has in common."""
        first, *rest = [self.dimensions(v) for v in group]
        return {k: c for k, c in first.items() if all(d.get(k) == c for d in rest)}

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


def _view_diffs(
    group: list[ViewChange], views: _MdimViews, source_engine: Engine, target_engine: Engine
) -> dict[str, dict[str, str]]:
    """Config diffs of each view per key, by view id (configs read in one query per environment)."""
    readers = [v for v in group if _needs_config(v)]
    configs = (
        read_chart_configs(source_engine, [v.source_config_id for v in readers if v.source_config_id]),
        read_chart_configs(target_engine, [v.target_config_id for v in readers if v.target_config_id]),
    )
    return {v.view_id: _view_diff(v, views, *configs) for v in group}


def _display_diff(diff: str) -> None:
    height = DIFF_MAX_HEIGHT if diff.count("\n") >= DIFF_SCROLL_LINES else "content"
    st.code(diff, language="diff", wrap_lines=True, height=height)


def _display_view_details(view: ViewChange, diff: str, badges: bool = True) -> None:
    """What changed in one view: its badges (unless its group shows them), its config diff and data changes."""
    if badges:
        with st.container(horizontal=True, vertical_alignment="center"):
            if view.status == "unchanged":
                st.badge("Unchanged", color="gray", icon=":material/check:")
            else:
                _badges(view.labels)
    if diff:
        _display_diff(diff)
    _display_data_changes(view)


def _display_browser(
    change: MdimChange,
    views: _MdimViews,
    source_mdim: gm.MultiDimDataPage,
    target_mdim: gm.MultiDimDataPage | None,
    source_engine: Engine,
    target_engine: Engine,
) -> None:
    """The MDIM's dropdowns over all its views, driving one production/staging pair."""
    prefix = change.catalog_path
    selection = st.session_state[_selection_key(prefix)]
    remaining = change.views
    slugs = views.slugs(remaining)
    cols = st.columns(len(slugs)) if slugs else []
    for col, slug in zip(cols, slugs):
        options = views.choices(slug, remaining)
        # A choice the dimensions to the left rule out falls back to the first one left.
        if selection.get(slug) not in options:
            selection[slug] = options[0]
        key = f"{prefix}-dim-{slug}"
        st.session_state[key] = selection[slug]
        changed = {views.dimensions(v).get(slug) for v in remaining if v.status != "unchanged"}
        choice = col.selectbox(
            views.dimension_name(slug),
            options,
            key=key,
            on_change=_remember_choice,
            args=(prefix, slug, key),
            format_func=lambda c, slug=slug, changed=changed: (
                views.choice_name(slug, c) + (" ●" if c in changed else "")
            ),
            help="● marks choices with changed views.",
        )
        remaining = [v for v in remaining if views.dimensions(v).get(slug) == choice]
    view = remaining[0]
    diff = _view_diffs([view], views, source_engine, target_engine)[view.view_id]
    _display_view_details(view, "\n".join(diff.values()))
    _display_view_pair(view, views.dimensions(view), source_mdim, target_mdim, change.catalog_path)


def _remember_choice(prefix: str, slug: str, key: str) -> None:
    """Keep a dropdown's choice where it survives the dropdown not being rendered (another tab open)."""
    st.session_state[_selection_key(prefix)][slug] = st.session_state[key]


def _display_group(
    group: list[ViewChange],
    catalog_path: str,
    views: _MdimViews,
    source_mdim: gm.MultiDimDataPage,
    target_mdim: gm.MultiDimDataPage | None,
    source_engine: Engine,
    target_engine: Engine,
    expanded: bool = False,
) -> None:
    """A group of views that changed in the same way, as a row that loads all its views when opened."""
    first, n = group[0], len(group)
    shared = views.shared_dimensions(group)
    if first.status == "unchanged":
        what = ":gray-badge[Unchanged]"
    else:
        what = " ".join(_badge_text(describe_label(label), "orange") for label in first.labels)
    header = f"{what} **{n} view{'s' if n != 1 else ''}**"
    if shared:
        header += (" · all with " if n > 1 else " · ") + views.badges(shared)
    key = f"{catalog_path}-group-{first.view_id}"
    expander = st.expander(header, expanded=expanded, key=key, on_change="rerun")
    if not expander.open:
        return
    with expander:
        # A key's diff that several views share is shown once, above the views; one only a single view has
        # stays with that view.
        diffs = _view_diffs(group, views, source_engine, target_engine)
        holders: dict[tuple[str, str], list[ViewChange]] = {}
        for view in group:
            for k, d in diffs[view.view_id].items():
                holders.setdefault((k, d), []).append(view)
        shared_diffs = {kd: vs for kd, vs in holders.items() if len(vs) > 1}
        in_all = [d for (_, d), vs in shared_diffs.items() if len(vs) == n]
        if in_all:
            _display_diff("\n".join(in_all))
            st.caption(f"The same in all {n} views.")
        for (_, d), vs in sorted(shared_diffs.items(), key=lambda item: -len(item[1])):
            if len(vs) == n:
                continue
            _display_diff(d)
            where = views.badges({k: c for k, c in views.shared_dimensions(vs).items() if k not in shared})
            st.caption(f"In {len(vs)} of the {n} views" + (f", all with {where}" if where else "") + ".")
        pagination = Pagination(group, items_per_page=VIEWS_PER_PAGE, pagination_key=f"{key}-page")
        pagination.show_controls()
        for i, view in enumerate(pagination.get_page_items()):
            if i:
                st.divider()
            # The view's dimension choices, leaving out those every view of the group shares.
            dims = views.dimensions(view)
            if n > 1:
                st.markdown(views.badges({k: c for k, c in dims.items() if k not in shared}) or f"`{view.view_id}`")
            own = "\n".join(d for k, d in diffs[view.view_id].items() if (k, d) not in shared_diffs)
            _display_view_details(view, own, badges=False)
            _display_view_pair(view, dims, source_mdim, target_mdim, catalog_path)


def _display_changes(
    change: MdimChange,
    views: _MdimViews,
    source_mdim: gm.MultiDimDataPage,
    target_mdim: gm.MultiDimDataPage | None,
    source_engine: Engine,
    target_engine: Engine,
) -> None:
    """All views of the MDIM, in groups of views that changed in exactly the same way."""
    groups = group_views(change.changed_views, views.default_view_id(change.views))
    if not groups:
        st.success("No view changed." if not change.mdim_changes else "No view changed beyond the MDIM-level changes.")
    else:
        st.caption(
            "A group holds the views with exactly the same changes, named by its orange badges. Open a group to load "
            "all its views, click its header again to close it."
        )
    # Few changed views (no more than a page) open straight away; more would take long to load.
    expanded = len(change.changed_views) <= VIEWS_PER_PAGE
    for group in groups:
        _display_group(
            group, change.catalog_path, views, source_mdim, target_mdim, source_engine, target_engine, expanded
        )
    if change.unchanged_views:
        _display_group(
            change.unchanged_views, change.catalog_path, views, source_mdim, target_mdim, source_engine, target_engine
        )


def _selection_key(prefix: str) -> str:
    """Session state key of the view selected in the browser tab, as {dimension slug: choice slug}."""
    return f"{prefix}-selection"


def _initial_view(change: MdimChange, views: _MdimViews) -> ViewChange:
    """The view the browser opens on: the default view if it changed, else the first changed one."""
    groups = group_views(change.changed_views, views.default_view_id(change.views))
    if groups:
        return groups[0][0]
    default = views.default_view_id(change.views)
    return next((v for v in change.views if v.view_id == default), change.views[0])


@st.fragment
def _display_mdim(change: MdimChange, source_engine: Engine, target_engine: Engine) -> None:
    """An MDIM as a collapsed expander; its content renders only when it is open.

    A fragment, so opening an MDIM (or using a control inside it) reruns only this MDIM.
    """
    catalog_path = change.catalog_path
    expander = st.expander(
        _summary(change), key=f"mdim-open-{catalog_path}", on_change="rerun", icon=":material/dashboard:"
    )
    if not expander.open or not change.views:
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

        # Open the browser on the most relevant view the first time.
        if _selection_key(catalog_path) not in st.session_state:
            st.session_state[_selection_key(catalog_path)] = dict(views.dimensions(_initial_view(change, views)))

        tab_browse, tab_changes = st.tabs(["Browse", "Views by change"], key=f"{catalog_path}-tab", on_change="rerun")
        if tab_browse.open:
            with tab_browse:
                _display_browser(change, views, source_mdim, target_mdim, source_engine, target_engine)
        if tab_changes.open:
            with tab_changes:
                _display_changes(change, views, source_mdim, target_mdim, source_engine, target_engine)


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

    changed = [c for c in changes if c.has_changes]
    col_caption, col_tab = st.columns([3, 1], vertical_alignment="bottom")
    with col_caption:
        st.caption(
            f"{len(changed)} of {len(changes)} MDIMs on this staging server differ from production.",
            help="MDIM configs are fully defined in ETL, so there is nothing to approve here: merging your PR "
            "redeploys them. Open an MDIM to browse its views or see them grouped by what changed.",
        )
    with col_tab:
        st_display_option()
    if not changed:
        st.success("No MDIM differs from production.")
        return

    pagination = Pagination(changed, items_per_page=MDIMS_PER_PAGE, pagination_key="mdims-page")
    pagination.show_controls()
    for change in pagination.get_page_items():
        _display_mdim(change, source_engine, target_engine)
