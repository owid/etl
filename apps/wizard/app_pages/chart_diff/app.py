"""Chart Diff: review changes to charts and MDIMs between production and this staging server.

The app has two sections (selectable at the top, persisted in the URL as `diff-type`):
- Charts: list of chart diffs with an approval workflow (approvals gate `etl chart-sync` on merge).
- MDIMs: review-only diffs of multi-dimensional data pages (their config is deployed via ETL).
"""

import re
import time

import streamlit as st
from sqlalchemy.engine.base import Engine
from sqlalchemy.orm import Session
from structlog import get_logger

from apps.wizard.app_pages.chart_diff.chart_changes import (
    CHART,
    DATA,
    METADATA,
    PART_COLORS,
    ChartChanges,
    load_changes,
)
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff, get_chart_diffs_from_grapher
from apps.wizard.app_pages.chart_diff.chart_diff_show import MAX_WAIT, get_comparisons, st_show
from apps.wizard.app_pages.chart_diff.mdim_diff import st_show_mdim_diffs
from apps.wizard.app_pages.chart_diff.utils import WARN_MSG, get_engines, indicators_in_charts
from apps.wizard.utils.components import (
    Pagination,
    url_persist,
)
from etl.config import FORCE_DATASETTE, OWID_ENV
from etl.grapher import model as gm

log = get_logger()

# Config
st.set_page_config(
    page_title="Wizard: Chart Diff",
    layout="wide",
    page_icon="🪄",
    initial_sidebar_state="collapsed",
    menu_items={
        "Report a bug": "https://github.com/owid/etl/issues/new?assignees=marigold%2Clucasrodes&labels=wizard&projects=&template=wizard-issue---.md&title=wizard%3A+meaningful+title+for+the+issue",
    },
)

if FORCE_DATASETTE:
    st.warning(
        "Metabase credentials not found (using Datasette as fallback). To stop seeing this warning, set Metabase credentials in your .env file."
    )

# DB access
# Create connections to DB
SOURCE_ENGINE, TARGET_ENGINE = get_engines()


# Sorting options
class SortMethods:
    relevance: str = "relevance"
    chart_views_most_to_least: str = "chart_views_most_to_least"
    chart_views_least_to_most: str = "chart_views_least_to_most"
    articles_most_to_least: str = "articles_most_to_least"
    articles_least_to_most: str = "articles_least_to_most"
    anomalies_most_to_least: str = "anomalies_most_to_least"
    anomalies_least_to_most: str = "anomalies_least_to_most"
    last_updated: str = "last_updated"


SORTING_METHODS = {
    SortMethods.relevance: "Relevance",
    SortMethods.chart_views_most_to_least: "Chart views (last 30-day): Most to least",
    SortMethods.chart_views_least_to_most: "Chart views (last 30-day): Least to most",
    SortMethods.articles_most_to_least: "Articles (last 30-day): Most to least",
    SortMethods.articles_least_to_most: "Articles (last 30-day): Least to most",
    SortMethods.anomalies_most_to_least: "Anomalies: Most to least",
    SortMethods.anomalies_least_to_most: "Anomalies: Least to most",
    SortMethods.last_updated: "Last updated",
}

SORTING_QUERY_PARAM = "chart-diff-sort-by-results"

# Sorting key (and direction) per sorting method
SORTING_KEYS = {
    SortMethods.relevance: (lambda diff: diff.scores.relevance or 0, True),
    SortMethods.chart_views_most_to_least: (lambda diff: diff.scores.chart_views or 0, True),
    SortMethods.chart_views_least_to_most: (lambda diff: diff.scores.chart_views or 0, False),
    SortMethods.articles_most_to_least: (lambda diff: diff.scores.num_articles or 0, True),
    SortMethods.articles_least_to_most: (lambda diff: diff.scores.num_articles or 0, False),
    SortMethods.anomalies_most_to_least: (lambda diff: diff.scores.anomaly or 0, True),
    SortMethods.anomalies_least_to_most: (lambda diff: diff.scores.anomaly or 0, False),
    SortMethods.last_updated: (lambda diff: diff.latest_update, True),
}

# Change types shown by default. Data/metadata-only changes come from ETL and can't be
# rejected here, so they are hidden by default (this matches what gates CI: config changes
# and new charts).
DEFAULT_CHANGE_TYPES = ["new", "config", "tags"]
# Their names, using the words that the labels of the charts have
CHANGE_TYPES = {
    "new": "New charts",
    "config": f"{CHART} settings changed",
    "tags": "Topic tags changed",
    "data": f"{DATA} changed",
    "metadata": f"{METADATA} changed",
}

# What the labels next to the name of a chart say, by the part of the chart that they are about
LABELS = {
    CHART: "edited in the chart itself",
    DATA: "values of its indicators",
    METADATA: "texts and units of its indicators",
}
LABELS_HELP = f"""
**{CHART}**: a setting (title, map settings, timeline start…), how the chart shows an indicator (its name, color, unit…), its topic tags, or whether it's published.

**{DATA}**: all the values of its indicators are compared.
- *Values revised*: some changed by more than 1% of the highest value that the country (or other entity) ever had. *Most values revised*: more than half did. *Tiny revisions*: all changes are smaller.
- *Values removed*: a country lost some of its values. *Entities removed*: a country lost all of them.
- *New years*, *new entities*, *new values*: there is more data.
- *Same values*: a new version of an indicator, with the same data.
- *Different indicator*, *indicator added*, *indicator removed*: the chart uses others than in production.

**{METADATA}**: a text or unit of its indicators that readers see, on the chart or on its data page.

**Conflict**: someone also edited the chart in production. **Error**: something is wrong with the chart, and it says what when you open it.

Labels in gray need no attention. Point at "+2" to see what else changed.
"""

########################################
# SESSION STATE
########################################
st.session_state.setdefault("chart_diffs", None)  # None until loaded: a PR without chart changes has none to show
st.session_state.setdefault("chart_changes", {})  # What changed in each of them, by chart id

if WARN_MSG:
    st.warning("- " + "\n\n- ".join(WARN_MSG))

########################################
# FUNCTIONS
########################################


def load_chart_diffs() -> None:
    """Get the chart diffs, and what changed in each one, from both databases."""
    chart_diffs = get_chart_diffs_from_grapher(SOURCE_ENGINE, TARGET_ENGINE)
    st.session_state.chart_changes = load_changes(chart_diffs.values(), SOURCE_ENGINE, TARGET_ENGINE)
    st.session_state.chart_diffs = chart_diffs
    # Those that are compared already aren't again, unless that failed
    st.session_state.retry_comparisons = True


def get_chart_diffs():
    """Get chart diffs."""
    # Get actual charts
    if st.session_state.chart_diffs is None:
        with st.spinner("Getting charts from database...", show_time=True):
            load_chart_diffs()

    # Sort charts
    st.session_state.chart_diffs = dict(
        sorted(
            st.session_state.chart_diffs.items(),
            # put errors first
            key=lambda item: (item[1].error is not None, item[1].latest_update),
            reverse=True,
        )
    )

    # Get indicators used in charts
    st.session_state.indicators_in_charts = indicators_in_charts(
        SOURCE_ENGINE, list(st.session_state.chart_diffs.keys())
    )

    # Init, can be changed by the toggle
    st.session_state.chart_diffs_filtered = st.session_state.chart_diffs


def filter_chart_diffs():
    """Filter chart diffs to display.

    This is based on the query parameters.
    """

    def _slugs_match(chart_slug_1, chart_slug_2):
        pattern = r"[,\s\-]+"
        chart_slug_1 = set(re.split(pattern, chart_slug_1.lower()))
        chart_slug_2 = set(re.split(pattern, chart_slug_2.lower()))
        if chart_slug_1.intersection(chart_slug_2):
            return True
        return False

    # Show all charts regardless of query params
    if "show_all" in st.query_params:
        st.session_state.chart_diffs_filtered = {k: v for k, v in st.session_state.chart_diffs_filtered.items()}
    else:
        # Filter based on query params
        if "chart_id" in st.query_params:
            chart_ids = list(map(int, st.query_params.get_all("chart_id")))
            st.session_state.chart_diffs_filtered = {
                k: v for k, v in st.session_state.chart_diffs_filtered.items() if v.chart_id in chart_ids
            }
        if "indicator_id" in st.query_params:
            indicator_ids = list(map(int, st.query_params.get_all("indicator_id")))

            # Get all charts containing any of the selected indicators
            with Session(SOURCE_ENGINE) as session:
                chart_ids = gm.ChartDimensions.chart_ids_with_indicators(session, indicator_ids)

            st.session_state.chart_diffs_filtered = {
                k: v for k, v in st.session_state.chart_diffs_filtered.items() if v.chart_id in chart_ids
            }
        if "chart_slug" in st.query_params:
            chart_slug = st.query_params.get("chart_slug", "")

            st.session_state.chart_diffs_filtered = {
                k: v for k, v in st.session_state.chart_diffs_filtered.items() if _slugs_match(chart_slug, v.slug)
            }
        if "show_reviewed" not in st.query_params:
            st.session_state.chart_diffs_filtered = {
                k: v for k, v in st.session_state.chart_diffs_filtered.items() if not v.is_reviewed
            }
        if "modified_or_new" in st.query_params:
            modified_or_new = st.query_params.get_all("modified_or_new")
            st.session_state.chart_diffs_filtered = {
                k: v
                for k, v in st.session_state.chart_diffs_filtered.items()
                if (v.is_modified and "modified" in modified_or_new) or (v.is_new and "new" in modified_or_new)
            }
        if "change_type" in st.query_params:
            # keep chart diffs with at least one of the selected change types
            change_types = st.query_params.get_all("change_type")
        else:
            # filter to new charts and changed config or tags by default
            change_types = DEFAULT_CHANGE_TYPES
        # with the default change types, also show charts that hide an ETL edit: an ETL-only edit is a metadata change.
        # Compare the selection, not the query param: submitting the filter form writes the defaults to the URL.
        show_masked = set(change_types) == set(DEFAULT_CHANGE_TYPES)

        st.session_state.chart_diffs_filtered = {
            k: v
            for k, v in st.session_state.chart_diffs_filtered.items()
            if (set(v.change_types) & set(change_types))
            or ("new" in change_types and v.is_new)
            or (show_masked and v.masked_etl_edits)
        }

    # SORT chart diffs
    sort_chart_diffs()


def sort_chart_diffs():
    """Sort chart diffs."""
    sort_by = st.query_params.get(SORTING_QUERY_PARAM, SortMethods.relevance)
    if sort_by not in SORTING_KEYS:
        raise ValueError(f"Unknown sorting method: {sort_by}!")
    key, reverse = SORTING_KEYS[sort_by]
    st.session_state.chart_diffs_filtered = dict(
        sorted(
            st.session_state.chart_diffs_filtered.items(),
            key=lambda item: key(item[1]),
            reverse=reverse,
        )
    )


@st.dialog(title="Set all charts to Pending")
def set_chart_diffs_to_pending(engine: Engine) -> None:
    """Set approval status of all chart diffs to pending."""
    st.markdown("**Do you want to set all charts-diffs to pending?** this will lose all your progress on reviews.")
    if st.button("Yes", type="primary"):
        with st.spinner("Setting charts to pending...", show_time=True):
            with Session(engine) as session:
                for chart_diff in st.session_state.chart_diffs.values():
                    chart_diff.unreview(session)
        st.rerun()


def _pending_split() -> tuple[list[ChartDiff], int]:
    """Pending charts without a conflict, and the number of pending charts with one."""
    pending = [chart for chart in st.session_state.chart_diffs.values() if chart.is_pending]
    to_approve = [chart for chart in pending if not chart.in_conflict]
    return to_approve, len(pending) - len(to_approve)


def approve_all_pending(engine: Engine) -> None:
    """Approve every pending chart diff without a conflict (button callback, so the page reruns with the new statuses).

    The list is built at click time: reviews made since the last full rerun (inside a chart's fragment) aren't in the
    button's render-time state, and a chart rejected there must not be approved.
    """
    to_approve, num_conflicted = _pending_split()
    with Session(engine) as session:
        for chart_diff in to_approve:
            chart_diff.approve(session)
    message = f"Approved {len(to_approve)} charts"
    if num_conflicted:
        message += f". Skipped {num_conflicted} with conflicts: resolve them first"
    st.toast(message, icon="✅")


def _show_approve_all_button() -> None:
    """One-click approval of every pending chart without a conflict, including ones hidden by filters or paging."""
    to_approve, _ = _pending_split()
    st.button(
        f"Approve all ({len(to_approve)})",
        key="approve-all-pending-charts",
        icon=":material/done_all:",
        width="stretch",
        disabled=not to_approve,
        on_click=approve_all_pending,  # ty: ignore
        args=(SOURCE_ENGINE,),
        help="Approve all pending charts for sync to production, including those hidden by filters or on other pages. "
        "Charts with conflicts are skipped. 'Set all charts to Pending' in ⚙️ Options undoes it, but also resets "
        "the charts you reviewed one by one.",
    )


@st.dialog(title="Resolve all conflicts (Accept staging changes)")
def resolve_all_conflicts_accept_staging(engine: Engine) -> None:
    """Resolve all conflicts by accepting staging changes and approve charts."""
    conflict_count = len([chart for chart in st.session_state.chart_diffs.values() if chart.in_conflict])
    st.markdown(
        f"**Do you want to resolve all {conflict_count} conflicts by accepting staging changes?** This will override any changes made in production when merging this to production."
    )
    if st.button("Yes, accept staging changes", type="primary"):
        with st.spinner("Resolving conflicts...", show_time=True):
            with Session(engine) as session:
                for chart_diff in st.session_state.chart_diffs.values():
                    if chart_diff.in_conflict:
                        chart_diff.set_conflict_to_resolved(session)
                        chart_diff.approve(session)
        st.rerun()


def _show_options_filters():
    def show_reviewed():
        if st.session_state["show-reviewed-charts"]:
            st.query_params.update({"show_reviewed": ""})  # ty: ignore
        else:
            st.query_params.pop("show_reviewed", None)

    def show_all():
        if st.session_state["show-all-charts"]:
            st.query_params.update({"show_all": ""})  # ty: ignore
        else:
            st.query_params.pop("show_all", None)

    def apply_search_filters():
        """Apply filters.

        Get filter parameters from session state."""

        def _apply_search_filters(session_key, query_key):
            if st.session_state[session_key]:
                st.query_params.update({query_key: st.session_state[session_key]})
            else:
                st.query_params.pop(query_key, None)

        # Chart ID filter
        _apply_search_filters("chart-diff-filter-id", "chart_id")
        # Indicator filter
        _apply_search_filters("chart-diff-filter-indicator", "indicator_id")
        # Slug filter
        _apply_search_filters("chart-diff-filter-slug", "chart_slug")
        # Change type filter
        _apply_search_filters("chart-diff-change-type", "change_type")

    st.markdown("#### Search filters")
    st.toggle(
        "**Show** reviewed charts",
        key="show-reviewed-charts",
        value="show_reviewed" in st.query_params,
        on_change=show_reviewed,  # ty: ignore
        help="Show only chart diffs that are pending approval (or rejection).",
    )
    st.toggle(
        "**Show all charts** (ignores all filters)",
        key="show-all-charts",
        value="show_all" in st.query_params,
        on_change=show_all,  # ty: ignore
        help="Show all charts. This option ignores all the filters.\n\nIf you want to apply any filter, uncheck this option.",
    )
    url_persist(st.toggle)(
        "**Show** narrative charts",
        key="show-narrative-charts",
        value=False,
        help="Show the narrative-chart preview panel nested under a parent chart's diff. Does not affect which charts appear in the list.",
    )
    url_persist(st.toggle)(
        "Show **article citations**",
        key="show-article-citations",
        value=True,
        help="Show which articles cite each chart with links to the citation location.",
    )
    with st.form("chart-diff-filters"):
        default = [change for change in st.query_params.get_all("change_type")]
        if not default:
            default = DEFAULT_CHANGE_TYPES
        st.multiselect(
            label="Charts to list",
            options=list(CHANGE_TYPES),  # ty: ignore
            format_func=lambda x: CHANGE_TYPES[x],
            default=default,  # ty: ignore
            key="chart-diff-change-type",
            help="By default, new charts and those that someone edited. Charts where only the data or the metadata changed are hidden, because there is nothing to approve: those changes come from ETL, and get to production when the PR is merged.",
            placeholder="New charts and edited ones",
        )
        st.multiselect(
            label="Chart IDs",
            options=[c.chart_id for c in st.session_state.chart_diffs.values()],
            default=[int(n) for n in st.query_params.get_all("chart_id")],  # ty: ignore
            key="chart-diff-filter-id",
            help="Filter chart diffs with charts with given IDs.",
            placeholder="Select chart IDs",
        )
        st.multiselect(
            label="Indicator IDs",
            options=sorted(st.session_state.indicators_in_charts.keys()),
            format_func=lambda s: f"[{s}] {st.session_state.indicators_in_charts[s]}",
            default=[int(n) for n in st.query_params.get_all("indicator_id")],  # ty: ignore
            key="chart-diff-filter-indicator",
            help="Filter chart diffs to charts containing any of the selected indicators.",
            placeholder="Select indicator IDs",
        )
        st.text_input(
            label="Chart slug",
            value=st.query_params.get("chart_slug", ""),  # ty: ignore
            placeholder="Search for a slug",
            key="chart-diff-filter-slug",
            help="Filter chart diffs with charts with slugs containing any of the given words (fuzzy match).",
        )

        st.form_submit_button(
            "Apply filters",
            on_click=apply_search_filters,  # ty: ignore
        )


def _show_options_display():
    # Display options
    st.markdown("#### Results page")

    col1, col2, col3 = st.columns(3, vertical_alignment="bottom")
    ## Sorting
    with col1:
        url_persist(st.selectbox)(
            label="Sort by",
            options=SORTING_METHODS.keys(),
            format_func=lambda x: SORTING_METHODS[x],
            key=SORTING_QUERY_PARAM,
            help="Sort chart diffs by relevance, user chart views, anomaly score, last updated, etc.",
            index=0,
        )

    ## Display options
    with col2:
        url_persist(st.selectbox)(
            "Number of charts per page",
            options=[5, 10, 20, 50, 100],
            key="charts-per-page",
            help="Select the number of charts to display per page.",
            value=20,
        )

    with col3:
        st.toggle(
            "Use **vertical arrangement** for chart diffs",
            key="arrange-charts-vertically",
        )


def _show_options_misc():
    """Show other options."""
    st.button(
        "🔄 Refresh all charts",
        key="refresh-btn-general",
        on_click=load_chart_diffs,
        help="Get the latest chart versions, both from the staging and production servers.",
    )
    with st.container(border=True):
        st.markdown("Danger zone ⚠️")
        if st.button(
            "Resolve all conflicts **(Accept staging changes)**",
            key="resolve-all-conflicts",
            help="This will accept all staging changes for charts with conflicts. Use with caution!",
        ):
            resolve_all_conflicts_accept_staging(SOURCE_ENGINE)

        if st.button(
            "Set all charts to **Pending**",
            key="unapprove-all-charts",
            help="This sets the status of all chart diffs to 'Pending'. This means that you will need to review them again.",
        ):
            set_chart_diffs_to_pending(SOURCE_ENGINE)


def _show_options():
    """Show options pane."""
    with st.popover("⚙️ Options", width="stretch"):
        _show_options_filters()
        _show_options_display()
        st.divider()
        _show_options_misc()


def _show_summary_top(chart_diffs: list[ChartDiff]) -> int:
    """One-line summary of the review state. Returns the number of pending charts."""
    # Review status
    num_charts_total = len(st.session_state.chart_diffs)
    num_charts_listed = len(chart_diffs)
    num_charts_approved = len([chart for chart in st.session_state.chart_diffs.values() if chart.is_approved])
    num_charts_rejected = len([chart for chart in st.session_state.chart_diffs.values() if chart.is_rejected])
    num_charts_reviewed = num_charts_approved + num_charts_rejected
    num_charts_pending = num_charts_total - num_charts_reviewed
    text = f"ℹ️ {num_charts_reviewed}/{num_charts_total} charts reviewed :small[:gray[(:material/thumb_up: {num_charts_approved} :material/thumb_down: {num_charts_rejected})]]"

    # Signal filtering (if any)
    if num_charts_listed != num_charts_total:
        text_warning = f"{num_charts_total - num_charts_listed} hidden (reviewed or filtered)"
        text += f" :orange-badge[:small[{text_warning}]]"
        st.markdown(
            text,
            help="**Notes**\n\n- By default, only charts that haven't been reviewed are shown. You can change this behavior in the ⚙️ Options menu.\n- The displayed information on the number of charts reviewed or hidden is not updated dynamically, but only when the page is refreshed.",
        )
    else:
        st.markdown(text, help="The number of reviewed charts is only updated when the page is loaded.")

    return num_charts_pending


def _show_legend() -> None:
    """What the labels next to the name of a chart mean, with the details in a tooltip."""
    parts = [f":{PART_COLORS[part]}-badge[{part}] :gray[{meaning}]" for part, meaning in LABELS.items()]
    st.markdown(f":small[{' &ensp; '.join(parts)}]", help=LABELS_HELP)


def render_app():
    """Render app.

    This involves: displaying the chart diffs according to filters applied by user.
    """
    if len(st.session_state.chart_diffs) == 0:
        st.warning("No chart modifications found in the staging environment.")
        return

    # Filter based on query params
    filter_chart_diffs()

    chart_diffs_filtered = list(st.session_state.chart_diffs_filtered.values())

    # Top row: summary | pagination | approve all | options
    col_summary, col_pagination, col_approve, col_options = st.columns([2.4, 1.8, 1, 1], vertical_alignment="center")
    with col_approve:
        _show_approve_all_button()
    # NOTE: options render first so that the charts-per-page widget state exists for Pagination
    with col_options:
        _show_options()
    pagination = Pagination(
        chart_diffs_filtered,
        items_per_page=st.session_state["charts-per-page"],
        pagination_key="pagination",
    )
    with col_summary:
        num_charts_pending = _show_summary_top(chart_diffs_filtered)
    with col_pagination:
        pagination.show_controls()

    # Show CLI tip if there are many pending charts
    if num_charts_pending > 50:
        st.info(
            f"💡 **Tip:** You have {num_charts_pending} charts pending review. "
            "You can use the CLI command `etl approve --dry-run` to automatically approve charts with identical configs & data."
        )

    # Show diffs
    if chart_diffs_filtered:
        _show_legend()
        show_chart_diffs(pagination)
    else:
        st.warning("No charts to be shown. Try changing the filters in the Options menu.")


def show_chart_diffs(pagination: Pagination) -> None:
    """Display chart diffs (current page only)."""
    changes = st.session_state.chart_changes
    page_items = pagination.get_page_items()
    in_page = [changes[chart_diff.chart_id] for chart_diff in page_items]

    # Compare the indicators of the charts in this page first. The others follow, to be ready when the reviewer is.
    comparisons = get_comparisons()
    retry = st.session_state.pop("retry_comparisons", False)
    comparisons.start([*in_page, *(changes[id_] for id_ in st.session_state.chart_diffs_filtered)], retry)

    # Has its place even when empty, so that the charts below stay where they are
    progress = st.container()

    wait_until = time.time() + MAX_WAIT
    for chart_diff in page_items:
        st_show(chart_diff, changes[chart_diff.chart_id], SOURCE_ENGINE, TARGET_ENGINE, wait_until=wait_until)

    if comparisons.start(in_page):
        with progress:
            _wait_for_comparisons(in_page)

    # Repeat pagination controls at the bottom, so long lists don't require scrolling back up
    pagination.show_controls(position="bottom")


@st.fragment(run_every=1)
def _wait_for_comparisons(changes: list[ChartChanges]) -> None:
    """Show that some charts are still being compared, and then the page again with what changed in them."""
    if get_comparisons().start(changes):
        st.caption(":material/hourglass_top: Comparing the data of some charts with production…")
    else:
        st.rerun()


def st_docs():
    # Chart sync documentation
    # TODO: keep this in sync with `etl chart-sync` CLI docs
    with st.popover("📋 What gets synced on merge?", width="stretch"):
        st.markdown("""
        When you merge your PR to master, the **chart-sync** process automatically runs and syncs approved charts from your staging environment to production. Here's what happens:

        **Charts that get synced:**
        - ✅ **Approved charts** (new or modified) are synced to production
        - ✅ **New charts** include their tags when synced
        - ⚠️ **Pending charts** are NOT synced (and will cause a Slack notification)
        - ❌ **Rejected charts** are skipped entirely

        **What gets synced for each chart:**
        - **Chart configuration** (title, subtitle, axis labels, chart type, etc.)
        - **Variable mappings** (automatically migrated from staging to production IDs)
        - **Tags** (tags for charts that are not in chart-diff won't be synced)
        - **Chart metadata** (description, notes, etc.)

        **Additional items synced:**
        - **DoDs (Data on Demand)** that were created or modified since staging server creation

        **Important considerations:**
        - The underlying **dataset and indicators** must already exist in production (via ETL pipeline)
        - Charts modified in production after staging creation will cause **conflicts** and require manual resolution
        - **Deleted charts** are NOT synced (deletions must be done manually in production)
        - Charts with **slug conflicts** (new chart with existing slug) will be skipped with an error
        """)


########################################
# MAIN
########################################
def main():
    # Title and links
    st.title(
        ":material/difference: Chart Diff",
        help=f"""
**Chart diff** is a living page that compares all ongoing charts and MDIMs between [`production`](http://owid.cloud) and your [`{OWID_ENV.name}`]({OWID_ENV.admin_site}) environment.

It lists all those charts (and MDIMs) that have been modified in the `{OWID_ENV.name}` environment.

If you want any of the modified charts in `{OWID_ENV.name}` to be migrated to `production`, you can approve them by clicking on the toggle button.
""",
    )

    # Top row: section switcher (charts vs MDIMs) + chart-sync docs
    col_switcher, col_docs = st.columns([3, 1], vertical_alignment="center")
    with col_switcher:
        section = url_persist(st.segmented_control)(
            label="Section",
            options=["charts", "mdims"],
            format_func=lambda x: {
                "charts": ":material/show_chart: Charts",
                "mdims": ":material/dashboard: MDIMs",
            }[x],
            key="diff-type",
            value="charts",
            label_visibility="collapsed",
        )
    with col_docs:
        # Docs concern the chart approval/sync workflow only
        if section != "mdims":
            st_docs()

    if section == "mdims":
        st_show_mdim_diffs(SOURCE_ENGINE, TARGET_ENGINE)
    else:
        # Get actual charts
        get_chart_diffs()

        # Render app
        render_app()


main()
