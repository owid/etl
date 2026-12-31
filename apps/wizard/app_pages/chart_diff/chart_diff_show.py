"""This module contains a main class `ChartDiffShow`, which handles all the visualisation aspect of chart diffs.


If you want to learn more about it, start from its `show` method.
"""

import difflib
import json
import time
from collections.abc import Generator
from contextlib import contextmanager
from functools import cached_property
from typing import Any, Literal, cast
from uuid import uuid4

import pandas as pd
import streamlit as st
from sqlalchemy.engine.base import Engine
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import Session
from structlog import get_logger

import etl.grapher.model as gm
from apps.backport.datasync.data_metadata import (
    filter_out_fields_in_metadata_for_checksum,
)
from apps.chart_sync.admin_api import AdminAPI
from apps.wizard.app_pages.chart_diff.chart_changes import (
    Badge,
    ChartChanges,
    ChartComparison,
    IndicatorComparison,
    SettingChange,
    badges,
    load_changes,
    unique_pairs,
)
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff, ChartDiffsLoader
from apps.wizard.app_pages.chart_diff.citations import st_show_citations
from apps.wizard.app_pages.chart_diff.comparisons import Comparisons
from apps.wizard.app_pages.chart_diff.conflict_resolver import (
    PRODUCTION,
    STAGING,
    ChartDiffConflictResolver,
)
from apps.wizard.app_pages.chart_diff.suggested_views import SuggestedView, suggested_views
from apps.wizard.app_pages.chart_diff.utils import ANALYTICS_NUM_DAYS, SOURCE, TARGET, prettify_date
from apps.wizard.app_pages.chart_diff.what_changed import st_show_what_changed
from apps.wizard.utils.components import grapher_chart
from etl.config import OWID_ENV, OWIDEnv
from etl.grapher.io import variable_metadata_df_from_s3

log = get_logger()

# Model for the AI summary of metadata changes
MODEL_DEFAULT = "claude-sonnet-5-5"

# How to display the various chart review statuses
DISPLAY_STATE_OPTIONS = {
    gm.ChartStatus.APPROVED.value: {
        "label": "Approve",
        "color": "green",
        "material_icon": ":material/thumb_up:",
        "icon": "✅",
    },
    gm.ChartStatus.PENDING.value: {
        "label": "Pending",
        "color": "gray",
        "material_icon": "",
        "icon": "⏳",
    },
    gm.ChartStatus.REJECTED.value: {
        "label": "Reject",
        "color": "red",
        "material_icon": ":material/thumb_down:",
        "icon": "❌",
    },
}
# Charts whose only changes come from ETL can't be rejected
DISPLAY_STATE_OPTIONS_BINARY = {
    gm.ChartStatus.APPROVED.value: {**DISPLAY_STATE_OPTIONS[gm.ChartStatus.APPROVED.value], "label": "Reviewed"},
    gm.ChartStatus.PENDING.value: {**DISPLAY_STATE_OPTIONS[gm.ChartStatus.PENDING.value], "label": "Not reviewed"},
}
# Keys in the session state: the chart that was reviewed last, all those reviewed since the page was loaded, and the
# rows that the reviewer (or a review) opened (True) or closed (False). All by chart id.
LAST_REVIEWED = "chart-diff-last-reviewed"
REVIEWED_HERE = "chart-diff-reviewed-here"
OPENED_OR_CLOSED = "chart-diff-opened-or-closed"
# The "+2" in a badge is a link only to have a tooltip, so it doesn't look like one. On wide screens, the suggested views
# are next to the names of the tabs, so that the charts start as high as possible.
CSS = """
<style>
.stMarkdownBadge a { color: inherit; }
@media (min-width: 900px) {
    div[class*="st-key-chart-diff-suggested-views-"] { margin: -3.75rem 0 0 auto; width: min(34rem, 55%); }
    div:has(> [class*="st-key-chart-diff-suggested-views-"]) { margin-bottom: -1rem; }
}
</style>
"""
# Seconds that an open chart diff waits for the comparison of its indicators.
MAX_WAIT = 20
# Help message if there is a conflict between production and staging (i.e. someone edited chart in production while we did on staging)
CONFLICT_HELP_MESSAGE = "The chart in production was modified after creating the staging server. Please resolve the conflict by integrating the latest changes from production into staging."


@st.cache_resource(show_spinner=False)
def get_comparisons() -> Comparisons:
    """The comparisons of indicators between both environments, shared by everyone who has the page open."""
    return Comparisons(SOURCE, TARGET)


def next_to_review(diffs: list[ChartDiff], last_reviewed: int | None) -> ChartDiff | None:
    """The first pending chart after the one reviewed last. Without any after it, or none reviewed yet, the first one."""
    position = next((i for i, diff in enumerate(diffs) if diff.chart_id == last_reviewed), 0)
    return next((diff for diff in diffs[position:] + diffs[:position] if diff.is_pending), None)


class ChartDiffShow:
    """Handle a chart-diff and show it.

    Showing a chart-diff involves showing various parts: the visualisation of the chart, the diff of the chart config, the history of approvals, and various controls.

    Only what is open gets rendered: a closed diff is just its label.
    """

    # Open while the diff renders or one of its callbacks runs (see `_sessions`).
    source_session: Session
    target_session: Session

    def __init__(
        self,
        diff: ChartDiff,
        changes: ChartChanges,
        source_engine: Engine,
        target_engine: Engine,
        expander: bool = True,
        show_link: bool = True,
        open_by_default: bool = True,
        wait_until: float = 0,
    ):
        self.diff = diff
        self.changes = changes
        self.source_engine = source_engine
        self.target_engine = target_engine
        self.expander = expander
        self.show_link = show_link
        self.open_by_default = open_by_default
        # What the comparison of the chart's indicators found, or why there's none
        self.comparison: ChartComparison | None = None
        self.comparison_error: str | None = None
        # If the diff is open, wait for that comparison until then (as in `time.time`). Its charts would reload if the
        # label changed later.
        self.wait_until = wait_until

    @contextmanager
    def _sessions(self) -> Generator[None, None, None]:
        """Open the database sessions for a single run, so that no connection stays taken while the page is idle."""
        with Session(self.source_engine) as self.source_session, Session(self.target_engine) as self.target_session:
            yield

    @property
    def _expander_key(self) -> str:
        return f"chart-diff-expander-{self.diff.chart_id}"

    @property
    def _opened_or_closed(self) -> dict[int, bool]:
        return st.session_state.setdefault(OPENED_OR_CLOSED, {})

    @property
    def is_open(self) -> bool:
        """Whether the expander is open: as the reviewer left it, or else as the page asks for."""
        return self._opened_or_closed.get(self.diff.chart_id, self.open_by_default)

    def _remember_open(self) -> None:
        """Keep what the reviewer did with the expander.

        Streamlit forgets it as soon as the label or the icon changes, which happens with every new status.
        """
        self._opened_or_closed[self.diff.chart_id] = st.session_state[self._expander_key]
        self.wait_until = time.time() + MAX_WAIT

    @property
    def box_icon(self) -> str:
        """Icon of the expander box."""
        if self.diff.error:
            return "⚠️"
        return DISPLAY_STATE_OPTIONS[cast(str, self.diff.approval_status)]["icon"]

    @property
    def box_label(self) -> str:
        """Label of the expander box: the slug of the chart, its state, what changed, and its relevance, as badges."""
        if self.diff.is_modified and not self.diff.change_types:
            return f"{self.diff.slug}  :rainbow-badge[**UNKNOWN -- REPORT THIS**]"
        shown = badges(get_comparisons().tags(self.diff, self.changes))
        if self.diff.scores.relevance is not None:
            shown.append(Badge(f":material/auto_awesome: {self.diff.scores.relevance_pretty}%", "violet"))
        return f"{self.diff.slug}  " + " ".join(_badge_markdown(badge) for badge in shown)

    def _compare(self) -> None:
        """Get the comparison of the chart's indicators. Only an open diff waits for it."""
        self.comparison, self.comparison_error = None, None
        if self.diff.target_chart is None:
            return
        is_open = self.is_open or not self.expander
        timeout = max(0, self.wait_until - time.time()) if is_open else 0
        try:
            self.comparison = get_comparisons().get(self.diff, self.changes, timeout)
        except Exception as e:
            log.warning("chart_diff.comparison_failed", chart_id=self.diff.chart_id, error=str(e))
            self.comparison_error = str(e)

    @cached_property
    def approval_history(self) -> pd.DataFrame:
        """History of approvals of this chart diff, freshly loaded from the DB."""
        approvals = self.diff.get_all_approvals(self.source_session)
        return pd.DataFrame([{"updatedAt": a.updatedAt, "status": a.status} for a in approvals])

    @cached_property
    def last_approved_revision(self) -> gm.ChartRevisions | None:
        """Chart revision on staging at the time of the last approval (if any).

        Lets the reviewer compare the current staging chart against the version they last approved,
        instead of against production.
        """
        if self.diff.is_approved:
            return None
        df = self.approval_history
        if df.empty:
            return None
        approved = df[df["status"] == gm.ChartStatus.APPROVED.value]
        if approved.empty:
            return None
        try:
            return self.diff.get_last_chart_revision(self.source_session, approved["updatedAt"].max())
        except NoResultFound:
            # Chart has no revisions on staging (e.g. it was never edited via the admin).
            return None

    def _invalidate_history_cache(self) -> None:
        """Drop cached approval history so the next render reloads it from the DB."""
        self.__dict__.pop("approval_history", None)
        self.__dict__.pop("last_approved_revision", None)

    def _push_status(self) -> None:
        """Change state of the ChartDiff based on session state."""
        status = st.session_state[f"status-ctrl-{self.diff.chart_id}"]
        # Deselecting the current option in the segmented control yields None; treat it as "pending".
        if status is None:
            status = gm.ChartStatus.PENDING.value
        with self._sessions():
            self.diff.set_status(session=self.source_session, status=status)
        self.diff._clean_cache()
        self._invalidate_history_cache()
        # Reviewed charts close, and the page opens the next one (see `LAST_REVIEWED`)
        is_reviewed = status != gm.ChartStatus.PENDING.value
        self._opened_or_closed[self.diff.chart_id] = not is_reviewed
        if is_reviewed:
            st.session_state[LAST_REVIEWED] = self.diff.chart_id
            st.session_state.setdefault(REVIEWED_HERE, set()).add(self.diff.chart_id)
        # Store toast message in session state to display after the page reruns
        # (displaying elements in fragment callbacks causes duplication bugs)
        st.session_state[f"toast-{self.diff.chart_id}"] = status
        # The whole page, because it shows how many charts are left
        st.rerun()

    def _refresh_chart_diff(self):
        """Get latest chart version from database."""
        diffs = ChartDiffsLoader(
            self.source_engine,
            self.target_engine,
            chart_ids=[self.diff.chart_id],
        ).get_diffs(config=True, data=True, metadata=True, tags=True)
        self._invalidate_history_cache()
        if diffs:
            diff_new = diffs[0]
            st.session_state.chart_diffs[self.diff.chart_id] = diff_new
            self.diff = diff_new
            self.changes = load_changes([diff_new], self.source_engine, self.target_engine)[diff_new.chart_id]
            st.session_state.chart_changes[self.diff.chart_id] = self.changes
            get_comparisons().start([self.changes], retry=True)
            self.wait_until = time.time() + MAX_WAIT
        else:
            # The chart no longer differs between environments (e.g. the change was reverted).
            st.session_state.chart_diffs.pop(self.diff.chart_id, None)
            st.session_state[f"chart-diff-gone-{self.diff.chart_id}"] = True

    @property
    def _header_production_chart(self):
        """Header for the production chart."""
        # Everything is fine
        if not self.diff.in_conflict:
            text_production = f"**Production** :material/event: {prettify_date(self.diff.target_chart)}"
        # Conflict with live
        else:
            text_production = f":red[**Production** :material/event: {prettify_date(self.diff.target_chart)}] ⚠️"

        return text_production

    @property
    def _header_production_chart_plain(self):
        """Header for the production chart."""
        # Everything is fine
        if not self.diff.in_conflict:
            text_production = f"Production ({prettify_date(self.diff.target_chart)})"
        # Conflict with live
        else:
            text_production = f"Production ({prettify_date(self.diff.target_chart)}) -- CONFLICT ⚠️"

        return text_production

    @property
    def _header_staging_chart(self):
        """Header for staging chart."""
        # Everything is fine
        if not self.diff.in_conflict:
            text_staging = f":green[**New version** :material/today: {prettify_date(self.diff.source_chart)}]"
        # Conflict with live
        else:
            text_staging = f"**New version** :material/today: {prettify_date(self.diff.source_chart)}"

        return text_staging

    def _show_conflict_resolver(self) -> None:
        """Resolve conflicts between charts in target and source.

        Sometimes, someone might edit a chart in production while we work on it on staging.
        """

        def _mark_as_resolved():
            with self._sessions():
                self.diff.set_conflict_to_resolved(self.source_session)
            self._refresh_chart_diff()

        def _resolve_conflicts(resolver):
            resolver.resolve_conflicts(rerun=False)
            resolver.session.close()
            self._refresh_chart_diff()

        resolver = ChartDiffConflictResolver(self.diff, self.source_session, self.target_session)

        # If things to compare...
        if resolver.config_compare:
            # What production actually did, before asking which side to keep.
            resolver.show_production_edits()
            st.markdown(
                "Find below the chart config fields that do not match. Choose the value you want to keep for each of the fields (or introduce a new one)."
            )

            # Shortcuts to decide every field at once (nothing is preselected otherwise)
            col1, col2 = st.columns(2)
            col1.button(
                "Use staging for all",
                help="Choose the staging value for every field below. You can still change individual fields afterwards.",
                key=f"conflict-all-staging-{self.diff.chart_id}",
                on_click=resolver.choose_env_for_all,
                args=(STAGING,),
                width="stretch",
            )
            col2.button(
                "Use production for all",
                help="Choose the production value for every field below. You can still change individual fields afterwards.",
                key=f"conflict-all-production-{self.diff.chart_id}",
                on_click=resolver.choose_env_for_all,
                args=(PRODUCTION,),
                width="stretch",
            )

            # Show conflict resolver per field
            ## Provide tools to merge the content of each field
            for field in resolver.config_compare:
                resolver.show_field_resolver(field)

            # Button to resolve all conflicts. Undecided fields block it: writing an unconfirmed
            # default is exactly how staging edits used to get silently reverted.
            undecided = resolver.fields_undecided
            st.button(
                "Resolve conflicts",
                help="Click to resolve the conflicts and update the chart config.",
                key=f"resolve-conflicts-btn-{self.diff.chart_id}",
                type="primary",
                disabled=bool(undecided),
                on_click=lambda r=resolver: _resolve_conflicts(r),
            )
            if undecided:
                st.caption("Choose an environment for: " + ", ".join(f"`{field}`" for field in undecided) + ".")

            # Why the last attempt wrote nothing, if it wrote nothing.
            resolver.show_error()

            # Recovery path for a failed write: the error message points at this button.
            if st.session_state.get(f"conflict-write-failed-{self.diff.chart_id}"):
                st.button(
                    "Mark as resolved",
                    key=f"resolve-conflicts-{self.diff.chart_id}",
                    help="Clear the conflict without writing anything, for when you have already integrated the changes by hand.",
                    on_click=_mark_as_resolved,
                )

            st.caption(
                "This is under development. A field marked *Not present* is missing from that "
                "environment's config; charts inherit those fields from the indicator's metadata, so "
                "choosing that side removes the field rather than blanking it."
            )
        else:
            st.info(
                "Production was edited after this staging server was created, but no config field "
                "differs between the two. Mark the conflict as resolved to carry on."
            )
            st.button(
                "Mark as resolved",
                key=f"resolve-conflicts-{self.diff.chart_id}",
                type="primary",
                help="Clear the conflict. Neither chart is changed.",
                on_click=_mark_as_resolved,
            )

    def _show_chart_diff_header(self):
        """One line with the review status, the scores, and a menu with everything else."""
        with st.container(horizontal=True, vertical_alignment="center"):
            is_from_etl = (
                self.diff.is_modified
                and "config" not in self.diff.change_types
                and ("data" in self.diff.change_types or "metadata" in self.diff.change_types)
            )
            options = DISPLAY_STATE_OPTIONS_BINARY if is_from_etl else DISPLAY_STATE_OPTIONS

            def _format_status(status: str) -> str:
                option = options[status]
                icon = f":{option['color']}[{option['material_icon']}] " if option["material_icon"] else ""
                return f"{icon}{option['label']}"

            st.segmented_control(
                label="Approve or reject chart",
                key=f"status-ctrl-{self.diff.chart_id}",
                options=list(options),
                format_func=_format_status,
                default=self.diff.approval_status if self.diff.approval_status in options else None,  # ty: ignore
                on_change=self._push_status,
                disabled=self.diff.in_conflict and not is_from_etl,
                label_visibility="collapsed",
            )
            st.markdown(
                self.diff.scores.to_md(), help=f"{self._help_status(is_from_etl)}\n\n---\n\n{self._help_scores()}"
            )
            with st.popover("", icon=":material/more_horiz:", type="tertiary", help="Refresh, link…"):
                self._show_menu()

    def _help_status(self, is_from_etl: bool) -> str:
        """Explain the review status."""
        if self.diff.in_conflict:
            return "**Resolve the conflict before you approve or reject this chart.**"
        if is_from_etl:
            return (
                "**Did you review the chart?** Its changes come from ETL (data or metadata), so there is no way to "
                "reject them here. If you are not happy with them, look at the ETL steps involved."
            )
        return (
            "- **Approve**: after merging your PR, the chart in production is updated with your edits.\n"
            "- **Reject**: your edits are discarded, and the chart in production stays as it is.\n"
            "- **Pending**: you can come back later. The checks of your PR fail as long as a chart is pending."
        )

    def _help_scores(self) -> str:
        """Explain the scores (analytics, anomalies, etc.)."""
        articles = ""
        if self.diff.article_refs:
            rows = [f"| [{art.title}]({art.url}) | {art.views_daily_pretty} |" for art in self.diff.article_refs]
            articles = "\n\n" + "\n".join(["| Article | Daily views |", "| --- | --- |", *rows])
        return (
            f":violet-badge[:material/auto_awesome: **Relevance**]: An attempt to measure the relative-importance of a specific chart diff. The more 'relevant' it is, the more time should be allocated to carefully review the chart changes. It is estimated by factoring in chart views, article views and anomaly scores. Draft charts have 0% relevance.\n\n"
            f":primary-badge[:material/remove_red_eye:] **Average number of daily chart views** in the last {ANALYTICS_NUM_DAYS} days.\n\n"
            f":primary-badge[:material/article:] **Number of articles** that use this chart.{articles}\n\n"
            ":primary-badge[:material/scatter_plot:] **Anomaly score of the chart**, as estimated by Anomalist. It is based on noticeable anomalies due to updating indicators in the chart. A score of 0% means that the chart doesn't have noticeable outliers (relative to the previous indicators), while a score closer to 100% means that there is an indicator with a substantial outlier."
        )

    def _show_menu(self) -> None:
        """Actions that aren't needed for every chart."""
        st.button(
            label="Refresh",
            icon=":material/refresh:",
            key=f"refresh-btn-{self.diff.chart_id}",
            help="Get the latest version of the chart from the staging and production servers.",
            on_click=self._refresh_chart_diff,
            width="stretch",
        )
        if "metadata" in self.diff.change_types:
            # NOTE: opens a dialog (rather than a tab) so the S3 metadata is only fetched on demand
            if st.button(
                "Metadata diff",
                icon=":material/manage_search:",
                key=f"btn-meta-diff-{self.diff.chart_id}",
                help="Inspect the metadata changes of the indicators used in this chart.",
                width="stretch",
            ):
                self._show_metadata_diff_modal()
        if self.show_link:
            query_params = f"chart_id={self.diff.chart_id}&show_reviewed="
            st.caption("Link to this chart diff")
            st.code(f"{OWID_ENV.wizard_url_remote}/chart-diff?{query_params}", language=None)

    @st.dialog("Metadata differences", width="large")  # ty: ignore
    def _show_metadata_diff_modal(self) -> None:
        """Show metadata diff in a modal page."""
        # Sanity checks
        assert self.diff.is_modified, (
            "Metadata diff should only be shown for modified charts! Please report this issue."
        )
        assert self.diff.target_chart is not None, "Chart detected as modified but target_chart is None!"

        # Get indicator IDs from source & target
        source_ids = [x["variableId"] for x in self.diff.source_chart.config["dimensions"]]
        target_ids = [x["variableId"] for x in self.diff.target_chart.config["dimensions"]]

        # Only continue if IDs in prod and staging match!
        if set(source_ids) != set(target_ids):
            st.warning(
                f"List of indicators in source and target differs. Can't render this section.\n\nSOURCE: {source_ids}\n\nTARGET: {target_ids}"
            )
            return
        if not source_ids:
            return

        # Get metadata from S3 (results are aligned with source_ids)
        with st.spinner("Getting metadata from S3..."):
            metadata_source = variable_metadata_df_from_s3(source_ids, workers=10, env=SOURCE)
            metadata_target = variable_metadata_df_from_s3(source_ids, workers=10, env=TARGET)

        # Generate diffs
        meta_diffs = {}
        catalog_paths = {}
        for source, target, indicator_id in zip(metadata_source, metadata_target, source_ids):
            catalog_paths[indicator_id] = source.get("catalogPath", "")

            # Filter fields not relevant for comparison
            source = filter_out_fields_in_metadata_for_checksum(source)
            target = filter_out_fields_in_metadata_for_checksum(target)

            # PROD is the base; STAGING is what the user is proposing to merge — pass
            # `target` (prod) first so the diff reads as `production → staging` and
            # the staging branch shows up as additions/modifications.
            meta_diff = compare_dictionaries(target, source, fromfile="production", tofile="staging")
            if meta_diff:
                meta_diffs[indicator_id] = meta_diff

        if not meta_diffs:
            st.success("No differences found in the metadata fields relevant for comparison.")
            return

        # Placeholder for the AI summary (filled after the diffs render, so the user isn't blocked on the LLM)
        container = st.container()

        # Show diffs
        with st.expander("See complete diff", expanded=True):
            for indicator_id, meta_diff in meta_diffs.items():
                st.markdown(f"**Indicator ID: {indicator_id}**")
                if catalog_paths[indicator_id]:
                    st.caption(catalog_paths[indicator_id])
                st_show_diff(meta_diff)

        with container:
            self._show_metadata_diff_ai_summary(meta_diffs)

    def _show_metadata_diff_ai_summary(self, meta_diffs: dict[int, str]) -> None:
        """Summarise differences in metadata with an LLM."""
        # Imported here: the client takes about a second to load, and only this needs it.
        from apps.utils.llms import claude

        if not claude.has_api_key():
            st.info("Set `ANTHROPIC_API_KEY` in your `.env` to get an AI summary of the metadata changes.")
            return

        # Cache the summary in session state, keyed by the diff content, so re-opening the dialog
        # doesn't re-query the API but a changed diff does.
        # NOTE: Don't use `st.cache_data` here — caching a function that *renders* UI (and returns
        # None) makes the summary render once and then vanish on subsequent calls.
        cache_key = f"ai-metadata-summary-{self.diff.chart_id}-{hash(tuple(sorted(meta_diffs.items())))}"
        cached = st.session_state.get(cache_key)

        with st.chat_message("assistant"):
            if cached is not None:
                response, cost_msg = cached
                st.markdown(response)
            else:
                system = (
                    "You will be presented with the metadata diffs of various indicators, as a dictionary "
                    "mapping indicator ID to a unified diff (production → staging). Summarise the main "
                    "changes at a high level, in a few short bullet points. Group similar changes across "
                    "indicators, and ignore trivial ones (e.g. version bumps or ID changes)."
                )
                stream = claude.TextStream(MODEL_DEFAULT, system, str(meta_diffs), effort="low")
                try:
                    response = cast(str, st.write_stream(stream))
                except claude.APIError as e:
                    st.error(f"AI summary failed: {e}")
                    return

                if not response:
                    st.warning("The model returned an empty summary.")
                    return

                cost_msg = stream.summary
                st.session_state[cache_key] = (response, cost_msg)
        st.caption(cost_msg)

    def _chart_header_row(self, height: int | Literal["content"] = "content"):
        """Row for a chart's header: title on the left, admin link pushed to the right.

        A fixed `height` keeps both columns' headers the same size when one of them
        shows the taller revision selectbox.
        """
        return st.container(
            border=False,
            height=height,
            horizontal=True,
            horizontal_alignment="distribute",
            vertical_alignment="center",
        )

    def _show_edit_link(self, owid_env: OWIDEnv, chart_id: int | None) -> None:
        """Link to a chart's edit page in the admin of the given environment.

        `chart_id` must be the id the chart has *in that environment*: a chart created on
        staging gets a fresh numeric id when it is synced to production, so the production
        twin's id and `diff.chart_id` (always the source chart's) can differ.

        Grapher's own "Edit" entry in the share menu never shows up here: we mount the
        chart with the npm package inside a srcdoc iframe, where none of the signals it
        uses to detect an internal user (admin cookie, host name) can apply.
        """
        if not chart_id:
            return
        st.markdown(f"[:material/edit: Edit]({owid_env.admin_site}/charts/{chart_id}/edit)")

    @property
    def _chart_sync_key(self) -> str | None:
        """Key that makes the two compared charts follow each other, or None if syncing is off."""
        if not st.session_state.get(f"sync-charts-{self.diff.chart_id}", True):
            return None
        # Unique to the session: other browser tabs showing the same chart diff must not react.
        session_id = st.session_state.setdefault("chart-diff-sync-id", uuid4().hex)
        return f"chart-diff-{session_id}-{self.diff.chart_id}"

    def _choose_view(self) -> SuggestedView | None:
        """Let the reviewer open both charts in a view that shows what changed. None is as the chart is published."""
        if self.comparison is None:
            return None
        assert self.diff.target_chart is not None
        views = suggested_views(self.diff.target_chart.config, self.diff.source_chart.config, self.comparison)
        if not views:
            return None
        by_name = {view.name: view for view in views}
        # At the end of the line with the names of the tabs (see `CSS`)
        with st.container(key=f"chart-diff-suggested-views-{self.diff.chart_id}"):
            name = st.selectbox(
                "Suggested views",
                options=list(by_name),
                index=None,
                placeholder=f"Suggested views ({len(views)})",
                key=f"chart-diff-view-{self.diff.chart_id}",
                label_visibility="collapsed",
            )
        return by_name.get(name) if name else None

    def _show_chart_comparison(self) -> tuple[Any, bool]:
        """Show charts (horizontally or vertically)."""
        sync_key = self._chart_sync_key
        view = self._choose_view() if self.diff.target_chart is not None else None

        def _show_chart(config: dict[str, Any], owid_env: OWIDEnv) -> None:
            grapher_chart(chart_config=view.apply(config) if view else config, owid_env=owid_env, sync_key=sync_key)

        def _show_chart_old():
            last_approved_revision = self.last_approved_revision
            if (last_approved_revision is not None) and (not self.diff.in_conflict):
                with self._chart_header_row(height=40):
                    options = {
                        "prod": self._header_production_chart_plain,
                        "last": f"Last approved on staging ({prettify_date(last_approved_revision)} - REV {last_approved_revision.id})",
                    }
                    option = st.selectbox(
                        "Chart revision",
                        options=options.keys(),
                        format_func=lambda x: options[x],
                        key=f"prod-review-{self.diff.chart_id}",
                        label_visibility="collapsed",
                    )
                    if option == "prod":
                        assert self.diff.target_chart is not None
                        self._show_edit_link(TARGET, self.diff.target_chart.id)
                    else:
                        self._show_edit_link(SOURCE, self.diff.chart_id)

                if option == "prod":
                    assert self.diff.target_chart is not None
                    _show_chart(self.diff.target_chart.config, TARGET)
                elif option == "last":
                    _show_chart(last_approved_revision.config, SOURCE)
                    return last_approved_revision.config, False
            else:
                with self._chart_header_row():
                    if self.diff.in_conflict:
                        st.markdown(self._header_production_chart, help=CONFLICT_HELP_MESSAGE)
                    else:
                        st.markdown(self._header_production_chart)
                    assert self.diff.target_chart is not None
                    self._show_edit_link(TARGET, self.diff.target_chart.id)

                _show_chart(self.diff.target_chart.config, TARGET)

            assert self.diff.target_chart is not None
            return self.diff.target_chart.config, True

        def _show_chart_new():
            # Match the production column's fixed header height when it shows the
            # revision selectbox, so both charts start at the same offset.
            height = "content" if self.last_approved_revision is None else 40
            with self._chart_header_row(height=height):
                st.markdown(self._header_staging_chart)
                self._show_edit_link(SOURCE, self.diff.chart_id)

            _show_chart(self.diff.source_chart.config, SOURCE)

        def _show_charts_comparison_v() -> tuple[Any, bool]:
            """Show charts on top of each other."""
            # Chart production
            config_ref, is_prod = _show_chart_old()

            # Chart staging
            _show_chart_new()

            return config_ref, is_prod

        def _show_charts_comparison_h() -> tuple[Any, bool]:
            """Show charts next to each other."""
            # Create two columns for the iframes
            col1, col2 = st.columns(2)

            with col1:
                config_ref, is_prod = _show_chart_old()
            with col2:
                _show_chart_new()
            return config_ref, is_prod

        # Only one chart: new chart
        is_prod = True
        if self.diff.target_chart is None:
            with self._chart_header_row():
                st.markdown(f"New version ┃ _{prettify_date(self.diff.source_chart)}_")
                self._show_edit_link(SOURCE, self.diff.chart_id)
            grapher_chart(chart_config=self.diff.source_chart.config, owid_env=SOURCE)
            config_ref = self.diff.source_chart.config
        # Two charts, actual diff
        else:
            # Detect arrangement type
            arrange_vertical = st.session_state.get(
                f"arrange-charts-vertically-{self.diff.chart_id}", False
            ) | st.session_state.get("arrange-charts-vertically", False)

            # Show charts
            if arrange_vertical:
                config_ref, is_prod = _show_charts_comparison_v()
            else:
                config_ref, is_prod = _show_charts_comparison_h()

            with st.container(horizontal=True):
                # Enable/disable vertical arrangement
                st.toggle(
                    "Arrange charts vertically",
                    key=f"arrange-charts-vertically-{self.diff.chart_id}",
                )
                # Enable/disable syncing
                st.toggle(
                    "Sync charts",
                    value=True,
                    key=f"sync-charts-{self.diff.chart_id}",
                    help="Changes you make in one chart (tab, time, countries...) are also applied to the other one. Turning this on or off reloads both charts.",
                )

        return config_ref, is_prod

    def _show_what_changed(self, is_prod: bool) -> None:
        """Show what changed in the chart since production: its data, settings and texts."""
        if not is_prod:
            st.caption("Compared with production, not with the version you approved last.")
        comparison = self.comparison
        if comparison is None:
            st.warning(
                "The data and metadata of the indicators are missing here: "
                + (f"comparing them failed ({self.comparison_error})." if self.comparison_error else "it takes long.")
                + " Refresh this chart to try again."
            )
            indicators = [IndicatorComparison(pair) for pair in unique_pairs(self.changes.indicators)]
            comparison = ChartComparison(self.changes.settings, indicators)
        st_show_what_changed(comparison, self._changes_outside_config())

    def _changes_outside_config(self) -> list[SettingChange]:
        """Whether the chart is published, and its topic tags, if they changed."""
        old, new = self.diff.target_chart, self.diff.source_chart
        assert old is not None
        changes = []
        if self.diff.publication_edited:
            changes.append(("Publication", *("Published" if chart.published else "Draft" for chart in (old, new))))
        if "tags" in self.diff.change_types:
            tags = (old.tags(self.target_session), new.tags(self.source_session))
            changes.append(("Topic tags", *([tag["name"] for tag in chart_tags] for chart_tags in tags)))
        return [SettingChange(name, name, before, after) for name, before, after in changes]

    def _show_config_diff(self, config_ref, fromfile: str = "production") -> None:
        assert self.diff.target_chart is not None, (
            "We detected this diff to be a chart modification, but couldn't find target chart!"
        )

        # Publication state lives in `charts.published`, not in the config, so the diff below doesn't show it.
        if self.diff.publication_edited:
            st.info(
                f"**Publication:** {'published' if self.diff.target_chart.published else 'draft'} on production, "
                f"{'published' if self.diff.source_chart.published else 'draft'} here. Approving syncs this.",
                icon=":material/public:",
            )

        # config_1 = self.diff.target_chart.config
        config_2 = self.diff.source_chart.config

        _show_dict_diff(config_ref, config_2, fromfile=fromfile)

    def _show_approval_history(self):
        """Show history of approvals of a chart-diff."""
        df = self.approval_history
        if df.empty:
            st.markdown("No approval history found!")
            return

        df = df.sort_values("updatedAt", ascending=False)
        df["status"] = df["status"].apply(lambda x: f"{DISPLAY_STATE_OPTIONS[str(x)]['icon']} {x}")
        st.dataframe(
            df,
            column_order=["updatedAt", "status"],
            column_config={
                "updatedAt": st.column_config.DatetimeColumn(
                    "Updated",
                    format="D MMM YYYY, hh:mm:ss",
                    step=60,
                ),
                "status": st.column_config.Column(
                    "Status",
                ),
            },
            hide_index=True,
        )

    def _show_narrative_charts(self) -> None:
        """Show narrative charts that use this chart as parent, with side-by-side comparison."""
        if not self.diff.chart_id:
            return

        # Respect the sidebar toggle. The list-side filter in app.py only runs when
        # `show_all` is off; without this gate the block would still render here when
        # the user toggles narrative-charts off but also has "Show all charts" enabled.
        # Mirrors the same pattern in `_show_citations`.
        if not st.session_state.get("show-narrative-charts", False):
            return

        # Load narrative charts for this parent chart
        narrative_charts = gm.NarrativeChart.load_narrative_charts_by_parent_chart_ids(
            self.source_session, {self.diff.chart_id}
        )

        if not narrative_charts:
            return

        st.markdown("##### 📖 Narrative Charts")

        # Get narrative chart configs from both environments
        source_api = AdminAPI(SOURCE)
        target_api = AdminAPI(TARGET)

        for nc in narrative_charts:
            with st.container(border=True):
                source_admin_url = f"{SOURCE.admin_site}/narrative-charts/{nc.id}/edit"
                target_admin_url = f"{TARGET.admin_site}/narrative-charts/{nc.id}/edit"

                # Get full configs from both environments via API
                try:
                    source_nc = source_api.get_narrative_chart(nc.id)
                    source_config = source_nc.get("configFull", {})
                except Exception as e:
                    log.warning(f"_show_narrative_charts: source failed nc.id={nc.id}: {e}")
                    source_config = None

                try:
                    target_nc = target_api.get_narrative_chart(nc.id)
                    target_config = target_nc.get("configFull", {})
                except Exception as e:
                    log.warning(f"_show_narrative_charts: target failed nc.id={nc.id}: {e}")
                    target_config = None

                # Show side-by-side comparison
                col1, col2 = st.columns(2)

                with col1:
                    st.markdown(f"[Production]({target_admin_url})")
                    if target_config:
                        grapher_chart(chart_config=target_config, owid_env=TARGET)
                    else:
                        st.info("Not available in production")

                with col2:
                    st.markdown(f"[Staging]({source_admin_url})")
                    if source_config:
                        grapher_chart(chart_config=source_config, owid_env=SOURCE)
                    else:
                        st.info("Not available in staging")

    def _show_citations(self) -> None:
        """Show articles that cite this chart with scroll-to-text fragment URLs."""
        if not st.session_state.get("show-article-citations", True):
            return
        st_show_citations(
            self.diff.slug,
            self.source_session,
            self.target_session,
            SOURCE,
            TARGET,
        )

    def _tabs(self, names: list[str]):
        """Tabs that rerun the diff when switched, so that a tab can render only when it's the open one."""
        return st.tabs(names, key=f"chart-diff-tabs-{self.diff.chart_id}", on_change="rerun")

    def _show(self) -> None:
        """Show chart diff.

        The diff consists of multiple views, depending on whether the chart is a modification or is new.

        Some views include: chart side-to-side, config diff, approval history.

        If a conflict is detected (i.e. edits in production), a conflict resolver is shown.
        """
        if self.diff.in_conflict:
            # A popover rather than a dialog on purpose: its content is rendered eagerly, so a
            # half-made decision survives an accidental click outside, and interacting with a widget
            # cannot close it. `st.dialog` needs a session-state flag to survive widget interaction at
            # all, and, with no dismissal callback in Streamlit, a dismissed dialog would reopen on the
            # next fragment rerun. `width="stretch"` gives the panel the width the side-by-side value
            # comparison needs, which was the one real advantage a modal had.
            with st.popover("⚠️ Resolve conflict", width="stretch"):
                self._show_conflict_resolver()

        if self.diff.error:
            st.error(f"⚠️ Error: {self.diff.error}")

        if self.diff.masked_etl_edits:
            st.warning(
                "**This chart won't show some ETL edits:** "
                + ", ".join(self.diff.masked_etl_edits)
                + f". To show the ETL value, fix it in the [chart editor]({SOURCE.chart_admin_site(self.diff.chart_id)}).",
                icon=":material/visibility_off:",
            )

        # Show header: approval/reject controls, scores, menu
        self._show_chart_diff_header()

        # SHOW MODIFIED CHART
        if self.diff.is_modified:
            tab_charts, tab_changes, tab_config, tab_log = self._tabs(
                ["Charts", "What changed :gray-badge[beta]", "Config diff", "Status log"]
            )
            # The charts stay on the page when switching tabs, because loading them again takes seconds
            with tab_charts:
                config_ref, is_prod = self._show_chart_comparison()
            if tab_changes.open:
                with tab_changes:
                    self._show_what_changed(is_prod)
            if tab_config.open:
                with tab_config:
                    self._show_config_diff(config_ref, "production" if is_prod else "last revision")
            if tab_log.open:
                with tab_log:
                    self._show_approval_history()

        # SHOW NEW CHART
        elif self.diff.is_new:
            tab1, tab2 = self._tabs(["Chart", "Status log"])
            with tab1:
                _ = self._show_chart_comparison()
            if tab2.open:
                with tab2:
                    self._show_approval_history()

        # SHOW NARRATIVE CHARTS
        self._show_narrative_charts()

        # SHOW ARTICLE CITATIONS
        self._show_citations()

    def _show_deferred_toast(self) -> None:
        """Show toast message if one was queued by a status change callback."""
        toast_key = f"toast-{self.diff.chart_id}"
        if toast_key in st.session_state:
            status = st.session_state.pop(toast_key)
            match status:
                case gm.ChartStatus.APPROVED.value:
                    st.toast(f":green[**{self.diff.slug}** approved]", icon="✅")
                case gm.ChartStatus.REJECTED.value:
                    st.toast(f":red[**{self.diff.slug}** rejected]", icon="❌")
                case gm.ChartStatus.PENDING.value:
                    st.toast(f"**{self.diff.slug}** is pending again", icon="⏳")

    def _show_conflict_resolver_toast(self) -> None:
        """Show the outcome of a conflict resolution.

        As a toast: it floats, so it pushes no content down, and the outcome of a resolve is not
        something to keep on screen. `resolve_conflicts` runs as a callback, and the popover it lives
        in is gone by the time the conflict is resolved, so the message is deferred to session state
        and drawn here instead (drawing it from the callback duplicates it).
        """
        message = st.session_state.pop(f"conflict-toast-{self.diff.chart_id}", None)
        if message is not None:
            st.toast(message, icon=":material/merge:")

    @st.fragment
    def show(self):
        """Show chart diff."""
        # Outcome of a conflict resolution (shown even if the diff itself is gone afterwards)
        self._show_conflict_resolver_toast()

        # Chart diff no longer exists (e.g. after a refresh found no differences)
        if st.session_state.pop(f"chart-diff-gone-{self.diff.chart_id}", False):
            st.info(
                f"Chart {self.diff.chart_id} no longer differs between staging and production. "
                "Reload the page to update the list."
            )
            return

        # Show deferred toast from previous status change (must be outside callback to avoid duplication bug)
        self._show_deferred_toast()

        self._compare()

        # Show in expander or not
        if self.expander:
            st.session_state[self._expander_key] = self.is_open
            container = st.expander(
                label=self.box_label,
                icon=self.box_icon,
                key=self._expander_key,
                on_change=self._remember_open,
            )
            if not self.is_open:
                return
        else:
            container = st.container()

        with container, self._sessions():
            self._show()


def compare_strings(s1: str, s2: str, fromfile: str, tofile: str = "staging"):
    """Get diff of two multi-line strings.

    Useful for chart config diffs, indicator metadata diffs, etc.
    """
    diff = difflib.unified_diff(
        s1.strip().splitlines(keepends=True),
        s2.strip().splitlines(keepends=True),
        fromfile=fromfile,
        tofile=tofile,
    )

    diff_string = "".join(diff)

    return diff_string


def compare_dictionaries(dix_1: dict[str, Any], dix_2: dict[str, Any], fromfile: str, tofile: str = "staging"):
    """Get diff of two dictionaries.

    Useful for chart config diffs, indicator metadata diffs, etc.
    """
    return compare_strings(json.dumps(dix_1, indent=4), json.dumps(dix_2, indent=4), fromfile=fromfile, tofile=tofile)


def _badge_markdown(badge: Badge) -> str:
    # A link is the only part of a label that can have a tooltip. This one leads nowhere.
    more = f' [+{len(badge.more)}](# "Also: {", ".join(badge.more)}")' if badge.more else ""
    return f":{badge.color}-badge[{badge.text}{more}]"


def st_show_diff(diff_str, **kwargs):
    """Display diff."""
    st.code(diff_str, line_numbers=True, language="diff", **kwargs)


def _show_dict_diff(dix_1: dict[str, Any], dix_2: dict[str, Any], fromfile: str):
    """Show diff of two dictionaries.

    Used to show chart config diffs, indicator metadata diffs, etc.
    """
    diff_str = compare_dictionaries(dix_1, dix_2, fromfile=fromfile)
    st_show_diff(diff_str)


def st_show(
    diff: ChartDiff,
    changes: ChartChanges,
    source_engine: Engine,
    target_engine: Engine,
    expander: bool = True,
    show_link: bool = True,
    open_by_default: bool = True,
    wait_until: float = 0,
) -> None:
    """Show the chart diff in Streamlit."""
    handle = ChartDiffShow(
        diff=diff,
        changes=changes,
        source_engine=source_engine,
        target_engine=target_engine,
        expander=expander,
        show_link=show_link,
        open_by_default=open_by_default,
        wait_until=wait_until,
    )
    handle.show()
