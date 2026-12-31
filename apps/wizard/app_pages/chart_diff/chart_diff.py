import datetime as dt
import difflib
import json
import pprint
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import git
import pandas as pd
from sqlalchemy import bindparam, select, text
from sqlalchemy.engine.base import Engine
from sqlalchemy.exc import MultipleResultsFound, NoResultFound
from sqlalchemy.orm import Session
from structlog import get_logger

from apps.wizard.app_pages.chart_diff.masked_edits import load_chart_layers, masked_etl_edits
from apps.wizard.app_pages.chart_diff.utils import ANALYTICS_NUM_DAYS
from apps.wizard.utils import get_staging_creation_time
from apps.wizard.utils.components import st_cache_data
from etl.analytics.data import get_chart_views_last_n_days, get_post_views_last_n_days
from etl.config import OWID_ENV, OWIDEnv, variable_metadata_url
from etl.db import read_sql
from etl.git_helpers import get_changed_files
from etl.grapher import model as gm
from etl.grapher.entity_selection import (
    chart_variable_ids,
    dead_selected_entities,
    fetch_entities_with_data,
    format_dead_entities,
    renders_selection,
)
from etl.io import get_all_changed_catalog_paths

log = get_logger()


# Some datasets like COVID or certain AI datasets use {TODAY} in their metadata, making the metadata dependent
# on the creation date. Merging a day later results in many metadata changes. The current workaround is to
# exclude these datasets from comparison, similar to what we do for data-diff.
EXCLUDE_METADATA_CHANGES = [
    "grapher/covid/latest",
    "grapher/climate/.*/surface_temperature_annual_average",
    "grapher/artificial_intelligence/.*/epoch",
]

# Config fields that are environment- or bookkeeping-specific, so a difference in them is not a
# difference in the chart. Used both when comparing configs and when resolving conflicts, so that
# the conflict resolver does not ask users to "resolve" e.g. a version number.
CONFIG_KEYS_IGNORE = (
    "id",
    "isPublished",
    "bakedGrapherURL",
    "adminBaseUrl",
    "dataApiUrl",
    "version",
)


@dataclass
class ChartDiffScores:
    chart_views: float | None  # Last 30 day average
    anomaly: float | None
    num_articles: int | None

    # Internal scale factor to regularize score for chart views
    _relevance: float | None = None

    @property
    def anomaly_pretty(self) -> str:
        """Get anomaly score as string ready to show."""
        if self.anomaly is not None:
            return f"{int(self.anomaly * 100)}"
        else:
            return "N/A"

    @property
    def chart_views_pretty(self) -> str:
        """Get chart views as string ready to show."""
        return "N/A" if self.chart_views is None else _pretty_number(self.chart_views)

    @property
    def relevance(self) -> float | None:
        return self._relevance

    def estimate_relevance(self, reg_chart_views: float, reg_num_articles: float, reg_anomaly: float) -> None:
        """Get relevance score as a combination of chart views and anomaly."""
        # Weights for relevance operation
        weights = [
            5.0,
            3.0,
            1.0,
        ]
        regularization = [
            reg_chart_views,
            reg_num_articles,
            reg_anomaly,
        ]
        params = [
            self.chart_views,
            self.num_articles,
            self.anomaly,
        ]

        relevance = 0
        for w, r, p in zip(weights, regularization, params):
            if p is None or pd.isna(p):
                continue
            assert p >= 0, f"p={p} should be >= 0"
            relevance += w * p / r

        relevance /= sum(weights)
        self._relevance = relevance

    @property
    def relevance_pretty(self) -> str:
        """Get relevance score as string."""
        if self.relevance is not None:
            return str(int(self.relevance * 100))
        else:
            return "N/A"

    def to_md(self) -> str:
        text = (
            f":violet-badge[:material/auto_awesome: **{self.relevance_pretty}**% relevance]",
            f" :primary-badge[:material/remove_red_eye: **{self.chart_views_pretty}** daily views]",
            f" :primary-badge[:material/article: **{self.num_articles}** ref{'' if self.num_articles == 1 else 's'}]",
            f" :primary-badge[:material/scatter_plot: **{self.anomaly_pretty}**% anomaly]" if self.anomaly else "",
        )
        return "".join(text)


def set_relevance(chart_diffs: list["ChartDiff"]) -> None:
    """Estimate the relevance of charts. It is relative to the others in the list, so it takes all of them at once."""
    reg_chart_views = 1
    reg_num_articles = 1
    reg_anomaly = 1

    for chart_diff in chart_diffs:
        reg_chart_views = max(reg_chart_views, chart_diff.scores.chart_views or 1)
        reg_num_articles = max(reg_num_articles, chart_diff.scores.num_articles or 1)
        reg_anomaly = max(reg_anomaly, chart_diff.scores.anomaly or 1)
    for chart_diff in chart_diffs:
        if chart_diff.is_draft:
            chart_diff.scores._relevance = 0
        else:
            chart_diff.scores.estimate_relevance(
                reg_chart_views=reg_chart_views,
                reg_num_articles=reg_num_articles,
                reg_anomaly=reg_anomaly,
            )


def _pretty_number(number: float) -> str:
    """A number of views as short as it can be, e.g. 2,549 or 0.3."""
    return f"{number:,.0f}" if number >= 10 else f"{number:.1f}"


@dataclass
class ArticleRef:
    url: str
    title: str
    # num_views: int
    views_daily: float

    @property
    def views_daily_pretty(self) -> str:
        """Get views daily as string."""
        return _pretty_number(self.views_daily or 0)


def same_config_uuid(a: str | None, b: str | None) -> bool:
    """Compare two config UUIDs (`charts.configId`) case-insensitively.

    UUIDs are case-insensitive identifiers, and the grapher admin accepts a
    caller-supplied one in any case, so DB values may differ in case across
    environments while naming the same chart.
    """
    return bool(a) and bool(b) and a.lower() == b.lower()  # type: ignore[union-attr]


def _same_chart_across_envs(source_chart: gm.Chart, target_chart: gm.Chart) -> bool:
    """Return true when source and target refer to the same logical chart."""
    # The config UUID (charts.configId) is the chart's stable identity: rows
    # copied from production keep it, and chart-sync carries it along when
    # creating a chart on production. It's the strongest signal we have.
    if same_config_uuid(source_chart.configId, target_chart.configId):
        return True
    if source_chart.etlConfigCatalogPath and source_chart.etlConfigCatalogPath == target_chart.etlConfigCatalogPath:
        return True
    # Legacy fallback for charts synced before config UUIDs were carried
    # across environments: same numeric id and same creation time.
    return source_chart.id == target_chart.id and source_chart.createdAt == target_chart.createdAt


def _is_cross_env_twin(source_chart: gm.Chart, target_chart: gm.Chart | None) -> bool:
    """True when production minted its own row (with a different numeric id) for
    a staging chart — matched by config UUID or catalogPath instead."""
    if target_chart is None or source_chart.id == target_chart.id:
        return False
    if same_config_uuid(source_chart.configId, target_chart.configId):
        return True
    return bool(
        source_chart.etlConfigCatalogPath and source_chart.etlConfigCatalogPath == target_chart.etlConfigCatalogPath
    )


def _target_version_for_review(
    source_chart: gm.Chart, target_chart: gm.Chart | None, edited_at: dt.datetime | None = None
) -> gm.TargetVersion | None:
    """Target version that approvals/conflicts are checked against (see `gm.review_still_holds`).

    Cross-environment twins did not exist in production when the staging chart
    was reviewed, so their approvals were recorded with targetUpdatedAt=NULL.

    `edited_at` overrides the target's `lastEditedAt` when its own ETL wrote to it in a way that doesn't
    count as an edit (see `ChartDiff._get_target_edited_at`).
    """
    if target_chart is None or _is_cross_env_twin(source_chart, target_chart):
        return None
    return gm.TargetVersion(updated_at=target_chart.updatedAt, edited_at=edited_at or target_chart.lastEditedAt)


class ChartDiff:
    # Chart in source environment
    source_chart: gm.Chart
    # Chart in target environment (if new in source environment, there won't be one)
    target_chart: gm.Chart | None
    # DataFrame for all variables with columns dataChecksum and metadataChecksum
    # If True, then the checksum has changed
    modified_checksum: pd.DataFrame | None
    # Whether the chart has been edited in staging
    edited_in_staging: bool | None
    # Error preventing the chart from being synced
    error: str | None

    def __init__(
        self,
        source_chart: gm.Chart,
        target_chart: gm.Chart | None,
        approval: gm.ChartDiffApprovals | None,
        conflict: gm.ChartDiffConflicts | None,
        modified_checksum: pd.DataFrame | None = None,
        edited_in_staging: bool | None = None,
        tags_edited: bool | None = None,
        error: str | None = None,
        chart_views: float | None = None,
        score_indicators_anomalies: float | None = None,
        article_refs: list[ArticleRef] | None = None,
        staging_created_at: dt.datetime | None = None,
        masked_etl_edits: list[str] | None = None,
        target_edited_at: dt.datetime | None = None,
    ):
        """Constructor of ChartDiff.

        In most cases, ChartDiff objects are created by calling class method from_charts_df, which optimizes array loading.
        """
        self.source_chart = source_chart
        self.target_chart = target_chart
        self.approval = approval
        self.conflict = conflict
        self.error = error
        if target_chart:
            assert _same_chart_across_envs(source_chart, target_chart), (
                "Mismatch between source and target chart identities!"
            )
        self.chart_id = source_chart.id
        self.modified_checksum = modified_checksum
        self.edited_in_staging = edited_in_staging
        self.tags_edited = tags_edited
        # ETL edits this chart won't show, because its admin config overrides them (see `masked_etl_edits`)
        self.masked_etl_edits = masked_etl_edits or []
        # Creation time of the staging server (used to detect edits in production)
        self._staging_created_at = staging_created_at
        # When the target was last edited, if not its `lastEditedAt` (see `ChartDiff._get_target_edited_at`)
        self._target_edited_at = target_edited_at

        # Analytics, anomalies and other scores
        self.article_refs = article_refs if article_refs else []
        self.scores = ChartDiffScores(
            chart_views=chart_views,
            anomaly=score_indicators_anomalies if score_indicators_anomalies is not None else 0,
            num_articles=len(self.article_refs),
        )

        # Cached
        self._in_conflict = None
        self._change_types = None
        self._approval_status: gm.CHART_DIFF_STATUS | str | None = None

    def _clean_cache(self):
        self._in_conflict = None
        self._change_types = None
        self._approval_status = None

    @property
    def approval_status(self) -> gm.CHART_DIFF_STATUS | str:
        if self._approval_status is None:
            if self.approval is None:
                self._approval_status = gm.ChartStatus.PENDING.value
            else:
                self._approval_status = self.approval.status
        return self._approval_status

    @property
    def is_reviewed(self) -> bool:
        """Check if chart has been reviewed (approved or rejected)."""
        return self.is_approved or self.is_rejected

    @property
    def is_approved(self) -> bool:
        """Check if chart has been approved."""
        return self.approval_status == gm.ChartStatus.APPROVED.value

    @property
    def is_rejected(self) -> bool:
        """Check if the chart has been rejected."""
        return self.approval_status == gm.ChartStatus.REJECTED.value

    @property
    def is_pending(self) -> bool:
        """Check if the chart has status pending."""
        return self.approval_status == gm.ChartStatus.PENDING.value

    @property
    def is_modified(self) -> bool:
        """Check if the chart is a modification from an existing one in target."""
        return self.target_chart is not None

    @property
    def is_new(self) -> bool:
        """Check if the chart in source is new (compared to target)."""
        if self.edited_in_staging is not None:
            return (not self.is_modified) and self.edited_in_staging
        else:
            log.error(
                "self.edited_in_staging is not set. Therefore, a True value here might reflect a chart that exists in staging and was deleted in production."
            )
            return not self.is_modified

    @property
    def is_deleted_in_target(self) -> bool:
        """Check if the chart is deleted in target."""
        if self.edited_in_staging is not None:
            return (not self.is_modified) and (not self.edited_in_staging)
        else:
            raise ValueError("This method is only implemented if self.edited_in_staging is defined.")

    @property
    def publication_edited(self) -> bool:
        """Whether the chart is published in one environment and a draft in the other."""
        return self.target_chart is not None and bool(self.source_chart.published) != bool(self.target_chart.published)

    @property
    def is_draft(self) -> bool:
        """Check if the chart is a draft."""
        return not self.source_chart.published

    @property
    def latest_update(self) -> dt.datetime:
        """Get latest time of change (either be staging or live)."""
        if self.target_chart is None:
            return self.source_chart.updatedAt
        else:
            return max([self.source_chart.updatedAt, self.target_chart.updatedAt])

    @property
    def slug(self) -> str:
        """Get slug of the chart.

        If slug of the chart miss-matches between target and source sessions, an error is displayed.
        """
        if self.target_chart:
            # Only published charts have slugs
            if self.target_chart.publishedAt is not None:
                if self.source_chart.slug != self.target_chart.slug:
                    # This happens only when someone renames a slug in the target environment
                    log.error(
                        "Slug mismatch!",
                        source_chart_slug=self.source_chart.slug,
                        target_chart_slug=self.target_chart.slug,
                        chart_id=self.chart_id,
                    )
        return self.source_chart.slug or "no-slug"

    @property
    def in_conflict(self) -> bool:
        """Check if the chart in target is newer than the source."""
        if self._in_conflict is None:
            if self.target_chart is None:
                return False

            # Check if chart has been edited in production
            if self._staging_created_at is not None:
                staging_created_at = self._staging_created_at
            else:
                # Fallback for ChartDiff objects created outside of `from_charts_df`.
                with Session(OWID_ENV.engine) as session:
                    staging_created_at = get_staging_creation_time(session)
            # `lastEditedAt`, not `updatedAt`: rebuilding the config from its indicators isn't an edit.
            # Cross-environment twins have no target version and so are never edited in production.
            target = _target_version_for_review(self.source_chart, self.target_chart, self._target_edited_at)
            chart_edited_in_prod = target is not None and target.edited_at > staging_created_at

            # If edited, check if conflict was resolved
            if chart_edited_in_prod:
                resolved = False
                if self.conflict is not None:
                    resolved = self.conflict.conflict == "resolved"
                self._in_conflict = chart_edited_in_prod & (not resolved)
            else:
                self._in_conflict = False
        return self._in_conflict

    @property
    def change_types(self) -> list[str]:
        """Return list of chart changes.

        This only applies if is_modified is True (i.e. is_new is False).

        Possible change types are:
            - data: changes in data
            - metadata: changes in metadata
            - config: changes in chart config
            - tags: changes in chart tags

        If the chartdiff concerns a new chart, this returns an empty list.
        """
        if self._change_types is None:
            # Get change types
            self._change_types = []
            if not self.is_new:
                if self.modified_checksum is not None:
                    if self.modified_checksum["dataChecksum"].any():
                        self._change_types.append("data")
                    if self.modified_checksum["metadataChecksum"].any():
                        self._change_types.append("metadata")
                # NOTE: configs might differ and edited_in_staging is False if the chart had just
                #   data / metadata changes
                if (
                    self.edited_in_staging
                    and self.target_chart
                    and (not self.configs_are_equal() or self.publication_edited)
                ):
                    self._change_types.append("config")
                # Check for tag changes
                if self.tags_edited:
                    self._change_types.append("tags")

        return self._change_types

    @property
    def needs_no_approval(self) -> bool:
        """Whether only the data or metadata of its indicators changed. ETL updates those in production by itself."""
        return bool(self.change_types) and not {"config", "tags"} & set(self.change_types)

    @classmethod
    def from_charts_df(
        cls,
        df_charts: pd.DataFrame,
        source_session: Session,
        target_session: Session,
        estimate_relevance: bool = True,
        ignore_conflicts: bool = False,
        skip_analytics: bool = False,
        source_env: OWIDEnv | None = None,
        review_checks: bool = True,
    ) -> list["ChartDiff"]:
        """Get chart diffs from chart ids.

        source_env: Environment of `source_session`, used to fetch its indicators' entities. Defaults to this
            process's own environment.
        review_checks: Run the checks that only a reviewer reads: pinned entities with no data (`error`) and ETL
            edits hidden by admin overrides (`masked_etl_edits`). Chart-sync skips them and the queries they take.
        """

        # Return empty list if no chart difference is found
        if df_charts.empty:
            return []

        chart_ids = list(set(df_charts.index))

        # Start fetching the chart views, anomalies and articles: they take as long as all the queries below together
        scores = None if skip_analytics else _ScoresFetcher(chart_ids)

        # Staging server creation time (computed once, reused by all diffs to detect conflicts)
        staging_created_at = get_staging_creation_time(source_session)

        # Get charts from SOURCE db and save them in memory as dictionaries: chart_id -> chart
        source_charts = gm.Chart.load_charts(source_session, chart_ids=chart_ids)
        source_charts = {chart.id: chart for chart in source_charts}
        assert len(source_charts) == len(chart_ids), "Length of lists should match!"

        # Get charts from TARGET db
        target_charts = cls._get_target_charts(target_session, source_charts)

        # Get the target versions that reviews are checked against
        target_edited_at = cls._get_target_edited_at(
            source_session, target_session, source_charts, target_charts, staging_created_at
        )
        target_versions = [
            _target_version_for_review(source_charts[i], target_charts.get(i), target_edited_at.get(i))
            for i in chart_ids
        ]

        # Get approval status
        approvals = cls._get_approvals(source_session, chart_ids, source_charts, target_versions, ignore_conflicts)

        # Get conflicts
        conflicts = cls._get_conflicts(source_session, chart_ids, target_versions)

        # Get checksums
        checksums_diff = cls._get_checksums(source_session, target_session, chart_ids)

        # Get all slugs from target
        slugs_in_target = cls._get_chart_slugs(target_session, slugs={c.slug for c in source_charts.values()})  # ty: ignore

        # Get pinned entities with no data
        dead_entities = (
            cls._get_dead_selected_entities(df_charts, source_charts, target_charts, source_env)
            if review_checks
            else {}
        )

        # Get ETL edits hidden by admin overrides
        masked_edits = (
            cls._get_masked_etl_edits(source_session, target_session, source_charts, target_charts)
            if review_checks
            else {}
        )

        # Get chart views, anomalies, and articles (skip if not needed for performance)
        chart_views_all, chart_anomalies_all, article_refs_all = scores.results() if scores else ({}, {}, {})

        # Build chart diffs
        chart_diffs = []
        for chart_id, source_chart in source_charts.items():
            # Get target chart (if exists)
            target_chart = target_charts.get(chart_id)

            ## Checks
            if target_chart:
                assert _same_chart_across_envs(source_chart, target_chart), "Chart identity mismatch!"

            # Approval
            assert chart_id in approvals, f"Approval not found for chart {chart_id}"
            approval = approvals[chart_id]

            # Conflict
            assert chart_id in conflicts, f"Conflict not found for chart {chart_id}"
            conflict = conflicts[chart_id]

            # Checksums
            modified_checksum = checksums_diff.loc[chart_id] if target_chart else None

            # Was the chart edited in Staging?
            if chart_id in df_charts.index:
                edited_in_staging = df_charts.loc[chart_id, "chartEditedInStaging"]
                tags_edited = df_charts.loc[chart_id, "tagsEdited"] if "tagsEdited" in df_charts.columns else None
            else:
                edited_in_staging = None
                tags_edited = None

            # Are there any errors?
            # Creating new chart, but slug already exists in target
            if not target_chart and source_chart.slug in slugs_in_target:
                error = f"Slug '{source_chart.slug}' already exists in target environment."
            # Selection pins entities that the chart's indicators have no data for
            elif chart_id in dead_entities:
                error = (
                    f"Selected entities with no data in the chart's indicators: {format_dead_entities(dead_entities[chart_id])}. "
                    "Rename them to the names the data uses now, or remove them from the selection."
                )
            else:
                error = None

            # Chart views
            chart_views_score = chart_views_all.get(chart_id, 0)

            # Anomalies score
            chart_anomalies_score = chart_anomalies_all.get(chart_id)

            # Article refs
            article_refs = article_refs_all.get(chart_id, [])

            # Build Chart Diff object
            chart_diff: ChartDiff = cls(
                source_chart=source_chart,
                target_chart=target_chart,
                approval=approval,
                conflict=conflict,
                modified_checksum=modified_checksum,
                edited_in_staging=edited_in_staging,
                tags_edited=tags_edited,
                error=error,
                chart_views=chart_views_score,
                score_indicators_anomalies=chart_anomalies_score,
                article_refs=article_refs,
                staging_created_at=staging_created_at,
                masked_etl_edits=masked_edits.get(chart_id),
                target_edited_at=target_edited_at.get(chart_id),
            )

            chart_diffs.append(chart_diff)

        if estimate_relevance:
            set_relevance(chart_diffs)

        return chart_diffs

    def get_all_approvals(self, session: Session) -> list[gm.ChartDiffApprovals]:
        """Get history of chart diff."""

        # Get history
        history = gm.ChartDiffApprovals.get_all(
            session,
            chart_id=self.chart_id,
        )
        return history

    def get_last_chart_revision(self, session: Session, timestamp=None) -> gm.ChartRevisions:
        """Get history of chart diff."""
        return gm.ChartRevisions.get_latest(session, self.chart_id, timestamp)

    def approve(self, session: Session) -> None:
        """Approve chart diff."""
        # Update status variable
        self.set_status(session, gm.ChartStatus.APPROVED.value)

    def reject(self, session: Session) -> None:
        """Reject chart diff."""
        # Update status variable
        self.set_status(session, gm.ChartStatus.REJECTED.value)

    def unreview(self, session: Session) -> None:
        """Set chart diff to pending."""
        # Update status variable
        self.set_status(session, gm.ChartStatus.PENDING.value)

    def set_status(self, session: Session, status: gm.CHART_DIFF_STATUS | str) -> None:
        """Update the state of the chart diff."""
        # Only perform action if status changes!
        if self.approval_status != status:
            # Update approval status (in database)
            assert self.chart_id
            if self.is_modified:
                assert self.target_chart
            # Must match the lookup in `_get_approvals`: catalog-path twins
            # key on a NULL target timestamp (prod minted its own row), so
            # record the same NULL here rather than the twin's timestamp.
            # The raw `lastEditedAt` is recorded, not `_target_edited_at`: the lookup's value is never later,
            # so the review holds either way, and a later lookup without the override still matches.
            target = _target_version_for_review(self.source_chart, self.target_chart)
            approval = gm.ChartDiffApprovals(
                chartId=self.chart_id,
                sourceUpdatedAt=self.source_chart.updatedAt,
                targetUpdatedAt=target.edited_at if target else None,  # ty: ignore
                status=status,  # ty: ignore
            )
            session.add(approval)
            session.commit()
            _detach(session, approval)

            # Update object so that in-memory state reflects the DB without a page reload
            self.approval = approval
            self._approval_status = status

    def set_conflict_to_resolved(self, session: Session) -> None:
        """Update the state of the chart diff."""
        # Only perform action if status changes!
        assert self.is_modified, "Conflicts can only occur for modified charts!"
        # Update approval status (in database)
        assert self.chart_id
        if self.is_modified:
            assert self.target_chart
        conflict = gm.ChartDiffConflicts(
            chartId=self.chart_id,
            targetUpdatedAt=self.target_chart.lastEditedAt,  # ty: ignore
            conflict="resolved",
        )
        session.add(conflict)
        session.commit()
        _detach(session, conflict)

        # Update object so that in-memory state reflects the DB without a page reload
        self.conflict = conflict
        self._in_conflict = False

    def configs_are_equal(self) -> bool:
        """Compare two chart configs, ignoring version, id and the other keys in `CONFIG_KEYS_IGNORE`."""
        assert self.target_chart is not None, "Target chart is None!"
        return configs_are_equal(self.source_chart.config, self.target_chart.config, verbose=False)

    @property
    def details(self):
        return {
            "chart_id": self.chart_id,
            "is_approved": self.is_approved,
            "is_pending": self.is_pending,
            "is_rejected": self.is_rejected,
            "is_reviewed": self.is_reviewed,
            "is_new": self.is_new,
            "change_types": self.change_types,
            "error": self.error,
        }

    @staticmethod
    def _get_chart_slugs(target_session: Session, slugs: set[str] | None = None) -> set[str]:
        """Get all chart slugs. Use `slugs` to filter slugs as this can be slow otherwise."""
        if slugs is not None:
            where = "WHERE slug IN %(slugs)s"
            where_configs = "AND cc.slug IN %(slugs)s"
            params = {"slugs": tuple(slugs)}
        else:
            where = ""
            where_configs = ""
            params = {}

        slugs_redirects = set(
            read_sql(f"SELECT slug FROM chart_slug_redirects {where}", target_session, params=params)["slug"]
        )
        # A chart_configs row only holds a *chart's* slug if a chart points at it. Without the join
        # we also pick up slugs from config rows nothing owns, and report them as taken.
        slugs = set(
            read_sql(
                "SELECT cc.slug FROM chart_configs cc JOIN charts c ON c.configId = cc.id "
                f"WHERE cc.slug IS NOT NULL {where_configs}",
                target_session,
                params=params,
            )["slug"]
        )
        return slugs | slugs_redirects

    @staticmethod
    def _get_target_charts(target_session, source_charts):
        """Get charts from TARGET environment.

        Note that we use source_charts to make sure that we are getting the right charts from TARGET.
        This is because some charts can be created in different environments independently and be different but
        share the same ID.
        """

        def _charts_are_equivalent_envs(s_chart, t_chart):
            # It can happen that both charts have the same ID, but are completely different (this
            # happens when two charts are created independently on two servers). If they
            # have same createdAt then they are the same chart. ETL-authored
            # charts can also be matched by their stable catalogPath.
            return t_chart is not None and _same_chart_across_envs(s_chart, t_chart)

        chart_ids = source_charts.keys()

        if target_session is not None:
            try:
                target_charts_list = gm.Chart.load_charts(target_session, chart_ids=chart_ids)
            except NoResultFound:
                target_charts = {}
            else:
                target_charts = {
                    chart.id: chart if _charts_are_equivalent_envs(source_charts[chart.id], chart) else None
                    for chart in target_charts_list
                }
            # Charts created on staging and synced to production keep their
            # config UUID (charts.configId) but get a fresh numeric id there.
            # Match still-unmatched charts by config UUID first, then by
            # catalogPath for ETL-authored charts synced before config UUIDs
            # were carried across environments.
            for source_chart_id, source_chart in source_charts.items():
                if target_charts.get(source_chart_id) is not None:
                    continue

                stmt = select(gm.Chart).where(gm.Chart.configId == source_chart.configId)
                twin = target_session.scalars(stmt).one_or_none()
                if twin is not None:
                    target_charts[source_chart_id] = twin
                    continue

                if source_chart.etlConfigCatalogPath:
                    try:
                        target_charts[source_chart_id] = gm.Chart.load_chart(
                            target_session, catalog_path=source_chart.etlConfigCatalogPath
                        )
                    except NoResultFound:
                        pass
        else:
            target_charts = {}
        return target_charts

    @staticmethod
    def _get_approvals(
        source_session, chart_ids, source_charts, target_versions, ignore_conflicts=False
    ) -> dict[int, gm.ChartDiffApprovals | None]:
        if ignore_conflicts:
            # If ignore_conflicts is True, get the latest approval state of each chart, without timestamp matching
            approvals = [
                source_session.query(gm.ChartDiffApprovals)
                .filter(gm.ChartDiffApprovals.chartId == chart_id)
                .order_by(gm.ChartDiffApprovals.updatedAt.desc())
                .first()
                for chart_id in chart_ids
            ]
        else:
            # Normal timestamp-based lookup
            approvals = gm.ChartDiffApprovals.latest_chart_approval_batch(
                source_session,
                chart_ids,
                [source_charts[chart_id].updatedAt for chart_id in chart_ids],
                target_versions,
            )

        approvals = dict(zip(chart_ids, approvals))
        return approvals

    @staticmethod
    def _get_conflicts(source_session, chart_ids, target_versions) -> dict[int, gm.ChartDiffConflicts | None]:
        conflicts = gm.ChartDiffConflicts.get_conflict_batch(source_session, chart_ids, target_versions)
        conflicts = dict(zip(chart_ids, conflicts))
        return conflicts

    @staticmethod
    def _get_target_edited_at(
        source_session: Session,
        target_session: Session,
        source_charts: dict[int, gm.Chart],
        target_charts: dict[int, gm.Chart | None],
        staging_created_at: dt.datetime,
    ) -> dict[int, dt.datetime]:
        """When each target chart was last edited, for charts whose `lastEditedAt` overstates it.

        The production deploy runs the ETL before chart-sync, and a `viz://chart` step pushing its ETL layer
        moves the chart's `lastEditedAt`. Counted as an edit, that push expires the approval of every chart
        whose step the branch changed and whose admin layer the branch also edited, so chart-sync skips the
        edit. When the target's ETL layer is now the one staging has, the push only brought the target to what
        was reviewed, so it doesn't count: the chart's last edit is then its last admin save (a revision) or tag
        change, which an ETL push records neither of. Charts left out use their `lastEditedAt` as it is.
        """
        candidates = {
            chart_id: target
            for chart_id, target in target_charts.items()
            if target is not None
            # An edit from before the staging server existed is older than any review on it
            and target.lastEditedAt > staging_created_at
            and target.patchConfigIdETL is not None
            and source_charts[chart_id].patchConfigIdETL is not None
            and not _is_cross_env_twin(source_charts[chart_id], target)
        }

        pushed = []
        for chart_id, target in candidates.items():
            try:
                staging_etl = source_charts[chart_id].migrate_etl_config(source_session, target_session)
            except ValueError:
                # The layer plots an indicator the target doesn't have, so it can't be what the target pushed
                continue
            except MultipleResultsFound:
                # An indicator without a catalog path matches several in the target, so the layers can't be
                # compared; the chart keeps its `lastEditedAt` instead of failing the whole list
                continue
            if staging_etl == target.load_etl_config(target_session):
                pushed.append(chart_id)
        if not pushed:
            return {}

        # `setChartTags` rewrites all of a chart's tag rows, so their timestamps give its last tag change.
        # Grapher dates an admin save's revision with a second clock read after the one for `lastEditedAt`, and both
        # are rounded to whole seconds, so the revision can be a second later than the `lastEditedAt` a review
        # recorded (about 8% of production saves); the second subtracted from the revision absorbs that. Tag rows
        # don't have that skew, so a tag change a second after the review still expires it.
        q = text("""
        select
            c.id,
            greatest(
                c.createdAt,
                coalesce(
                    (select max(r.createdAt) - interval 1 second from chart_revisions r where r.chartId = c.id),
                    c.createdAt
                ),
                (select max(greatest(t.createdAt, coalesce(t.updatedAt, t.createdAt))) from chart_tags t
                 where t.chartId = c.id)
            ) as lastAdminEdit
        from charts c
        where c.id in :chart_ids
        """).bindparams(bindparam("chart_ids", expanding=True))
        last_admin_edit = dict(target_session.execute(q, {"chart_ids": pushed}).tuples().all())

        # A chart without tag rows (NULL above) may just have lost its last tag, which leaves no trace, so it keeps
        # its `lastEditedAt`. Never later than `lastEditedAt`, so this only ever keeps a review it alone would expire.
        return {
            chart_id: min(candidates[chart_id].lastEditedAt, last_admin_edit[chart_id])
            for chart_id in pushed
            if last_admin_edit[chart_id] is not None
        }

    @staticmethod
    def _get_dead_selected_entities(
        df_charts: pd.DataFrame,
        source_charts: dict[int, gm.Chart],
        target_charts: dict[int, gm.Chart],
        source_env: OWIDEnv | None,
    ) -> dict[int, list[str]]:
        """Pinned entities with no data, for new charts and charts whose config was edited.

        Data-only diffs are left out: their config is the one production already has, and a dataset upsert that kills
        a pin is caught by the grapher step instead.
        """
        config_edited = set(df_charts.index[df_charts["configEdited"].astype(bool)])
        configs = {
            chart_id: chart.config
            for chart_id, chart in source_charts.items()
            if chart_id not in target_charts or chart_id in config_edited
        }
        variable_ids = [
            variable_id
            for config in configs.values()
            if renders_selection(config)
            for variable_id in chart_variable_ids(config)
        ]
        if not variable_ids:
            return {}

        metadata_url = source_env.indicator_metadata_url if source_env else variable_metadata_url
        entities_by_variable = fetch_entities_with_data(variable_ids, metadata_url)

        dead_entities = {}
        for chart_id, config in configs.items():
            # None means unknown availability, which isn't an error (fetch failures are logged)
            if dead := dead_selected_entities(config, entities_by_variable):
                dead_entities[chart_id] = dead
        return dead_entities

    @staticmethod
    def _get_masked_etl_edits(
        source_session: Session,
        target_session: Session,
        source_charts: dict[int, gm.Chart],
        target_charts: dict[int, gm.Chart | None],
    ) -> dict[int, list[str]]:
        """ETL edits each chart won't show, keyed by (source) chart id. See `masked_etl_edits`."""
        # Production ids can differ from staging ones (charts created on staging get a fresh id there)
        target_ids = {chart_id: chart.id for chart_id, chart in target_charts.items() if chart is not None}
        layers_staging = load_chart_layers(source_session, list(source_charts))
        layers_prod = load_chart_layers(target_session, list(target_ids.values()))

        masked = {}
        for chart_id, staging in layers_staging.items():
            prod = layers_prod.get(target_ids[chart_id]) if chart_id in target_ids else None
            edits = masked_etl_edits(
                staging.admin_patch, prod.etl if prod else None, staging.etl, staging.inheritance_enabled
            )
            if edits:
                masked[chart_id] = edits
        return masked

    @staticmethod
    def _get_checksums(source_session, target_session, chart_ids) -> pd.DataFrame:
        checksums_source = gm.Chart.load_variables_checksums(source_session, chart_ids)
        checksums_target = gm.Chart.load_variables_checksums(target_session, chart_ids)
        checksums_source, checksums_target = checksums_source.align(checksums_target)
        checksums_diff = checksums_source != checksums_target
        # If checksum has not been filled yet, assume unchanged
        checksums_diff[checksums_target.isna()] = False

        # If the chart was updated by indicator upgrader, then variables in both charts will have different
        # variable ids (and catalog paths). We don't want to label these as data or metadata changes, as they
        # will be labaled as config change (if the change was done on the staging server). This helps with
        # false positives when rebasing PRs.
        checksums_diff[checksums_source.isna()] = False

        return checksums_diff


class ChartDiffsLoader:
    """Detect charts that differ between staging and production and load them."""

    def __init__(
        self,
        source_engine: Engine,
        target_engine: Engine,
        chart_ids: list[int] | None = None,
        source_env: OWIDEnv | None = None,
    ):
        self.source_engine = source_engine
        self.target_engine = target_engine
        # Environment of `source_engine`, used to fetch its indicators' entities (defaults to this process's own)
        self.source_env = source_env
        self.df = self.load_df(chart_ids=chart_ids)

        # Cache
        self._diffs: list[ChartDiff] | None = None

    def load_df(self, chart_ids: list[int] | None = None) -> pd.DataFrame:
        """Load changes in charts between environments from sessions."""
        with Session(self.source_engine) as source_session:
            with Session(self.target_engine) as target_session:
                return modified_charts_on_staging(source_session, target_session, chart_ids=chart_ids)

    def get_charts_df(
        self,
        config: bool | None = None,
        data: bool | None = None,
        metadata: bool | None = None,
        tags: bool | None = None,
    ) -> pd.DataFrame:
        """DataFrame with charts details."""
        return self.df[
            (self.df.configEdited & config)  # ty: ignore[unsupported-operator]
            | (self.df.dataEdited & data)  # ty: ignore[unsupported-operator]
            | (self.df.metadataEdited & metadata)  # ty: ignore[unsupported-operator]
            | (self.df.tagsEdited & tags)  # ty: ignore[unsupported-operator]
        ]

    def get_diffs(
        self,
        config: bool = True,
        data: bool = False,
        metadata: bool = False,
        tags: bool = False,
        sync: bool = False,
        chart_ids: list[int] | None = None,
        source_session: Session | None = None,
        target_session: Session | None = None,
        ignore_conflicts: bool = False,
        skip_analytics: bool = False,
        review_checks: bool = True,
    ) -> list[ChartDiff]:
        """Get chart diffs with the selected change types."""
        if chart_ids:
            assert sync, "If chart_ids are provided, sync must be True."
        if sync:
            self.df = self.load_df(chart_ids=chart_ids)
        # Get ids of charts with relevant changes
        df_charts = self.get_charts_df(config, data, metadata, tags)

        if source_session and target_session:
            chart_diffs = ChartDiff.from_charts_df(
                df_charts=df_charts,
                source_session=source_session,
                target_session=target_session,
                ignore_conflicts=ignore_conflicts,
                skip_analytics=skip_analytics,
                source_env=self.source_env,
                review_checks=review_checks,
            )
        else:
            with Session(self.source_engine) as source_session, Session(self.target_engine) as target_session:
                chart_diffs = ChartDiff.from_charts_df(
                    df_charts=df_charts,
                    source_session=source_session,
                    target_session=target_session,
                    ignore_conflicts=ignore_conflicts,
                    skip_analytics=skip_analytics,
                    source_env=self.source_env,
                    review_checks=review_checks,
                )

        self._diffs = chart_diffs

        return chart_diffs

    def get_diffs_summary_df(self, cache: bool = False, **kwargs) -> pd.DataFrame:
        """Get dataframe with summary of current chart diffs.

        Details include whether the chart is new, approved, pending or rejected, etc.

        cache: Use cache (latest value retrieved by get_diffs if exists.
        """
        if cache and self._diffs is not None:
            chart_diffs = self._diffs
        else:
            chart_diffs = self.get_diffs(**kwargs)

        summary = []
        for diff in chart_diffs:
            summary.append(diff.details)
        return pd.DataFrame(summary)


def get_changed_dataset_paths() -> set[str] | None:
    """Catalog paths of the datasets this branch changes, including downstream dependencies.

    Used to filter out spurious data/metadata changes from a staging server lagging behind master.
    Returns None if git can't tell (e.g. `git merge-base` fails), in which case nothing is filtered.
    """
    try:
        return set(get_all_changed_catalog_paths(get_changed_files()))
    except git.exc.GitCommandError as e:
        log.warning(f"Could not get changed files from git, skipping spurious change filtering: {e}")
        return None


# @log_time
def _modified_data_metadata_on_staging(
    source_session: Session, target_session: Session, chart_ids: list[int] | None = None
) -> pd.DataFrame:
    """
    Get charts with modified data or metadata. This is done by taking all variables used in a chart from
    the source changed by the Admin user and comparing their checksums to the target. The key aspect is how we
    filter them - if a variable has been updated more recently on the target, we exclude it. This is not a perfect
    solution, but it prevents showing numerous outdated charts when the source is lagging behind the target (master).

    ISSUES:
    Some datasets like COVID or certain AI datasets use {TODAY} in their metadata, making the metadata dependent
    on the creation date. Merging a day later results in many metadata changes. The current workaround is to
    exclude these datasets from comparison, similar to what we do for data-diff.
    """
    # get modified variables that are used in charts
    base_q = """
    select
        v.catalogPath as catalogPath,
        cd.chartId,
        v.dataChecksum,
        v.metadataChecksum,
        d.dataEditedByUserId,
        d.dataEditedAt as dataLastEditedAt,
        d.metadataEditedByUserId,
        d.metadataEditedAt as metadataLastEditedAt
    from chart_dimensions as cd
    join variables as v on cd.variableId = v.id
    join datasets as d on v.datasetId = d.id
    where v.dataChecksum is not null and v.metadataChecksum is not null and
    """
    where = """
        -- only compare data/metadata that have been updated on staging server
        (d.dataEditedAt >= %(timestamp_staging_creation)s or d.metadataEditedAt >= %(timestamp_staging_creation)s)
    """
    query_source = base_q + where
    params = {"timestamp_staging_creation": get_staging_creation_time(source_session)}
    # Add filter for chart IDs
    if chart_ids is not None:
        where_charts = """
            -- filter and get only charts with given IDs
            cd.chartId in %(chart_ids)s
        """
        query_source += " and " + where_charts
        params["chart_ids"] = tuple(chart_ids)
    source_df = read_sql(query_source, source_session, params=params)

    # no charts, return empty dataframe
    if source_df.empty:
        return pd.DataFrame(columns=["chartId", "dataEdited", "metadataEdited"]).set_index("chartId")

    # Exclude variables that haven't been changed by updating the files. This is to prevent showing
    # spurious changes from lagging behind master.
    catalog_paths = get_changed_dataset_paths()
    if catalog_paths is not None:
        dataset_paths = source_df.catalogPath.str.split("/").str[:4].str.join("/")
        source_df = source_df[dataset_paths.isin(catalog_paths)]

    # no charts, return empty dataframe
    if source_df.empty:
        return pd.DataFrame(columns=["chartId", "dataEdited", "metadataEdited"]).set_index("chartId")

    # read those variables from target
    where = """
        v.catalogPath in %(catalog_paths)s
    """
    target_df = read_sql(
        base_q + where, target_session, params={"catalog_paths": tuple(source_df.catalogPath.unique())}
    )

    source_df = source_df.set_index(["chartId", "catalogPath"])
    target_df = target_df.set_index(["chartId", "catalogPath"])

    # align dataframes with INNER join
    # the inner join is on purpose, because we only want to compare variables that are used in both environments
    # if the variable is not present in target, it could mean that the chart was updated in target (but we don't
    # care about that, because it's not a data/metadata change, but chart config change)
    source_df, target_df = source_df.align(target_df, join="inner")

    # NOTE: turned this off on 2025-08-01 as it can sometimes exclude charts that are relevant, for instance
    #   when we update regions in production. This should be already handled by changed files above.
    # Only include variables with more recent update in source. If the variable has been updated in target, then
    # exclude it (typically an automatic update or source hasn't been merged with master and it's lagging behind it)
    # ix = source_df.dataLastEditedAt >= target_df.dataLastEditedAt
    # source_df = source_df[ix]
    # target_df = target_df[ix]

    # Get differences
    diff = pd.DataFrame(
        {
            "dataEdited": source_df.dataChecksum != target_df.dataChecksum,
            "metadataEdited": source_df.metadataChecksum != target_df.metadataChecksum,
        }
    )

    # Exclude metadata changes for certain datasets
    for ex in EXCLUDE_METADATA_CHANGES:
        ix = diff.index.get_level_values("catalogPath").str.contains(ex)
        diff.loc[ix, "metadataEdited"] = False

    diff = diff.groupby("chartId").any()

    return diff


# @log_time
def _modified_chart_configs_on_staging(
    source_session: Session, target_session: Session, chart_ids: list[int] | None = None
) -> pd.DataFrame:
    TIMESTAMP_STAGING_CREATION = get_staging_creation_time(source_session)

    # get modified charts
    # NOTE: isInheritanceEnabled change needs to be detected too
    base_q = """
    select
        c.id as chartId,
        MD5(CONCAT(cc.config, IFNULL(isInheritanceEnabled, 0))) as chartChecksum,
        cc.config as chartConfig,
        isInheritanceEnabled,
        c.published
    from charts as c
    join chart_configs as cc on c.configId = cc.id
    where
    """
    where = """
        -- only compare charts that have been updated on staging server
        (
            c.lastEditedAt >= %(timestamp_staging_creation)s
        )
    """
    query_source = base_q + where
    params = {"timestamp_staging_creation": TIMESTAMP_STAGING_CREATION}
    # Add filter for chart IDs
    if chart_ids is not None:
        where_charts = """
            -- filter and get only charts with given IDs
            c.id in %(chart_ids)s
        """
        query_source += " and " + where_charts
        params["chart_ids"] = tuple(chart_ids)
    source_df = read_sql(query_source, source_session, params=params)

    # no charts, return empty dataframe
    if source_df.empty:
        return pd.DataFrame(columns=["chartId", "configEdited", "chartEditedInStaging"]).set_index("chartId")

    # read those charts from target
    where = """
        c.id in %(chart_ids)s
    """
    target_df = read_sql(base_q + where, target_session, params={"chart_ids": tuple(source_df.chartId.unique())})

    source_df = source_df.set_index("chartId")
    target_df = target_df.set_index("chartId")

    # align dataframes with left join (so that source has non-null values)
    # NOTE: new charts will be already in source
    # NOTE: chart IDs and variable IDs in both environments do not necessarily correspond to the same charts or indicators! While there might be a chart with ID X in both environments that corresponds to different charts, it is rare that there is a chart with ID X using indicator with ID Y, that are different. However, this can't be ruled out. Therefore, aligning source_df and target_df by chartId and variableId can fail sometimes!
    source_df, target_df = source_df.align(target_df, join="left")

    diff = source_df.copy()
    diff["configEdited"] = source_df["chartChecksum"] != target_df["chartChecksum"]

    # Go through edited configs and do a more detailed comparison
    ix = diff["configEdited"] & target_df["chartChecksum"].notnull()
    equal_configs = []
    for chart_id, row in diff.loc[ix].iterrows():
        source_config = json.loads(row["chartConfig"])
        target_config = json.loads(target_df.loc[chart_id, "chartConfig"])

        # Add isInheritanceEnabled to configs for comparison
        source_config["isInheritanceEnabled"] = bool(row["isInheritanceEnabled"])
        target_config["isInheritanceEnabled"] = bool(target_df.loc[chart_id, "isInheritanceEnabled"])

        # Compare configs
        if configs_are_equal(source_config, target_config):
            equal_configs.append(chart_id)

    # Publication state is not part of the config comparison (`isPublished` is ignored, and grapher is
    # removing it from configs), so compare `charts.published` on its own. Without this, a chart whose
    # only difference is its publication state is never listed, so a publish or unpublish made on
    # staging, or one chart-sync failed to apply after saving the config, would never be synced.
    published_edited = target_df["published"].notnull() & (
        source_df["published"].astype(float) != target_df["published"].astype(float)
    )
    diff.loc[published_edited, "configEdited"] = True

    # Exclude configs that have different chartChecksum, but are actually the same (e.g. have just different version)
    diff = diff[~diff.index.isin(equal_configs) | published_edited]

    # Add flag 'edited in staging'
    diff["chartEditedInStaging"] = True

    # Remove charts with no changes
    return diff[["configEdited", "chartEditedInStaging"]]


# @log_time
def _modified_tags_on_staging(
    source_session: Session, target_session: Session, chart_ids: list[int] | None = None
) -> pd.DataFrame:
    """Get charts with modified tags by comparing chart_tags table."""
    TIMESTAMP_STAGING_CREATION = get_staging_creation_time(source_session)

    # Get chart tags from source that have been updated since staging creation
    base_q = """
    select
        ct.chartId,
        GROUP_CONCAT(ct.tagId ORDER BY ct.tagId) as tagIds
    from chart_tags as ct
    join charts as c on ct.chartId = c.id
    where
    """
    where = """
        -- only compare charts that have been updated on staging server
        c.lastEditedAt >= %(timestamp_staging_creation)s
    """
    query_source = base_q + where + " GROUP BY ct.chartId"
    params = {"timestamp_staging_creation": TIMESTAMP_STAGING_CREATION}

    # Add filter for chart IDs
    if chart_ids is not None:
        where_charts = """
            -- filter and get only charts with given IDs
            and ct.chartId in %(chart_ids)s
        """
        query_source = query_source.replace("GROUP BY", where_charts + " GROUP BY")
        params["chart_ids"] = tuple(chart_ids)

    source_df = read_sql(query_source, source_session, params=params)

    # no charts, return empty dataframe
    if source_df.empty:
        return pd.DataFrame(columns=["chartId", "tagsEdited"]).set_index("chartId")

    # Get tags from target for the same charts
    where = """
        ct.chartId in %(chart_ids)s
    """
    target_df = read_sql(
        base_q + where + " GROUP BY ct.chartId", target_session, params={"chart_ids": tuple(source_df.chartId.unique())}
    )

    source_df = source_df.set_index("chartId")
    target_df = target_df.set_index("chartId")

    # align dataframes with left join (so that source has non-null values)
    source_df, target_df = source_df.align(target_df, join="left")

    # Compare tag sets - if tagIds are different, tags have been edited
    diff = pd.DataFrame(index=source_df.index)
    diff["tagsEdited"] = source_df["tagIds"] != target_df["tagIds"]

    # Include charts where tags were added/removed (null vs non-null)
    diff["tagsEdited"] = diff["tagsEdited"] | (source_df["tagIds"].isnull() != target_df["tagIds"].isnull())

    return diff[["tagsEdited"]]


def get_deleted_charts(source_session: Session, target_session: Session) -> list[dict]:
    """Get charts that exist in target but not in source (deleted charts).

    This function matches on chart IDs to identify truly deleted charts,
    filtering out charts created in target after staging was created.

    We use two filters to identify charts that existed when staging was created:
    1. Chart ID must be <= max chart ID on staging (reliable proxy for pre-staging charts)
    2. Chart createdAt must be < staging creation time (backup filter)

    Note: A chart is considered deleted only if its ID doesn't exist at all on staging.
    Charts that exist on staging but with NULL slug (unpublished) are NOT deleted,
    even if they have a slug on production (published after staging was created).
    """
    staging_creation_time = get_staging_creation_time(source_session)

    # Get max chart ID from staging - charts with higher IDs in production were created after staging
    max_id_query = text("SELECT MAX(id) FROM charts")
    max_staging_chart_id = source_session.execute(max_id_query).scalar() or 0

    # Get chart info from target that existed before staging was created
    # Use both max ID filter and createdAt filter for robustness
    query = text("""
    SELECT c.id, cc.slug
    FROM charts c
    JOIN chart_configs cc ON c.configId = cc.id
    WHERE cc.slug IS NOT NULL
      AND c.id <= :max_staging_chart_id
      AND c.createdAt < :staging_creation_time
    """)
    result = target_session.execute(
        query, {"staging_creation_time": staging_creation_time, "max_staging_chart_id": max_staging_chart_id}
    ).fetchall()
    target_charts_pre_staging = {row[0]: row[1] for row in result}  # id -> slug mapping

    # Get ALL chart IDs from source (regardless of slug status)
    # A chart is only truly deleted if the ID doesn't exist at all on staging
    source_query = text("""
    SELECT c.id
    FROM charts c
    """)
    source_result = source_session.execute(source_query).fetchall()
    source_chart_ids = set(row[0] for row in source_result)

    # Find chart IDs that exist in target (pre-staging) but not in source
    deleted_chart_ids = set(target_charts_pre_staging.keys()) - source_chart_ids

    # Return list of deleted charts with their info
    return [{"id": chart_id, "slug": target_charts_pre_staging[chart_id]} for chart_id in deleted_chart_ids]


def modified_charts_on_staging(
    source_session: Session, target_session: Session, chart_ids: list[int] | None = None
) -> pd.DataFrame:
    """Get charts that have been modified in staging.

    - It includes charts with different config, data, metadata checksums, or tags.
    - It detects changes by comparing updatedAt timestamps to staging creation time.

    Optionally, you can provide a list of chart IDs to filter the results.

    The returned object is a dataframe with the following columns:
        - chartId (index): ID of the chart
        - dataEdited: True if data checksum has changed
        - metadataEdited: True if metadata checksum has changed
        - configEdited: True if config has changed
        - tagsEdited: True if tags have changed

        TESTING:
        - chartEditedInStaging: True if the chart config has been edited in staging.
    """
    get_staging_creation_time(source_session)  # Cached here, so that the three functions below don't each query it
    # Each query takes its own connection from the sessions' engines, so they can run at the same time
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(find, source_session, target_session, chart_ids=chart_ids)
            for find in (
                _modified_chart_configs_on_staging,
                _modified_data_metadata_on_staging,
                _modified_tags_on_staging,
            )
        ]
        df_config, df_data_metadata, df_tags = [future.result() for future in futures]

    df = df_config.join(df_data_metadata, how="outer").join(df_tags, how="outer").fillna(False)

    df.loc[df.tagsEdited, "chartEditedInStaging"] = True

    return df


def get_chart_diffs_from_grapher(
    source_engine: Engine, target_engine: Engine, max_workers: int = 10
) -> dict[int, ChartDiff]:
    """Get chart diffs from Grapher.

    This means, checking for chart changes in the database.

    Changes in charts can be due to: chart config changes, changes in indicator timeseries, in indicator metadata, tag changes, etc.
    """
    chart_diffs = ChartDiffsLoader(
        source_engine,
        target_engine,
    ).get_diffs(
        config=True,
        metadata=True,
        data=True,
        tags=True,
    )

    chart_diffs = {chart.chart_id: chart for chart in chart_diffs}

    return chart_diffs


# Bookkeeping keys of an authored layer: grapher writes them itself, so their presence says
# nothing about anyone having edited the chart.
_PATCH_BOOKKEEPING_KEYS = ("id", "version", "$schema")


def patch_paths_lost_by_sync(
    target_patch: dict[str, Any] | None, source_patch: dict[str, Any] | None, _prefix: str = ""
) -> list[str]:
    """Fields of the target's authored layer that syncing the source over it would drop.

    Chart-sync writes the source chart's config to the target, where the server re-diffs it into
    the target's authored layer. That layer is then derived entirely from the source, so anything
    only the target carries is lost. On a chart the branch created, the target's layer starts out
    holding only the bootstrap `slug`, so anything beyond that was authored in the target's admin.

    Nested fields are compared field by field, not as whole objects: the two sides can each hold a
    different corner of the same object (`yAxis.min` in the target, `yAxis.max` in the source), and
    reporting only `yAxis` as shared would let the target's half be dropped silently.

    A field both sides carry is not reported. The source wins there by design, and that difference
    is the change the reviewer approved in chart-diff — a slug renamed on staging, say.
    """
    target_patch = target_patch or {}
    source_patch = source_patch or {}
    lost = []
    for key, target_value in target_patch.items():
        # Bookkeeping only appears at the top level, and grapher writes it, not a person.
        if not _prefix and key in _PATCH_BOOKKEEPING_KEYS:
            continue
        path = f"{_prefix}{key}"
        if key not in source_patch:
            lost.append(path)
        elif isinstance(target_value, dict) and isinstance(source_patch[key], dict):
            lost.extend(patch_paths_lost_by_sync(target_value, source_patch[key], f"{path}."))
    return sorted(lost)


def configs_are_equal(config_1: dict[str, Any], config_2: dict[str, Any], verbose=False) -> bool:
    """Compare two chart configs, ignoring certain fields."""
    assert "isInheritanceEnabled" in config_1, "isInheritanceEnabled must be in config_1"
    assert "isInheritanceEnabled" in config_2, "isInheritanceEnabled must be in config_2"

    config_1 = {k: v for k, v in config_1.items() if k not in CONFIG_KEYS_IGNORE}
    config_2 = {k: v for k, v in config_2.items() if k not in CONFIG_KEYS_IGNORE}

    # Use pretty print to convert dicts to strings for comparison
    config_1_str = pprint.pformat(config_1, sort_dicts=True)
    config_2_str = pprint.pformat(config_2, sort_dicts=True)

    # Compare the string representations using difflib
    if config_1_str == config_2_str:
        return True

    if verbose:
        log.warning("Configurations differ")
        diff = difflib.unified_diff(config_1_str.splitlines(), config_2_str.splitlines(), lineterm="")

        # Print the diff
        for line in diff:
            print(line)

    return False


def tags_are_equal(tags_1: list[dict[str, Any]], tags_2: list[dict[str, Any]], verbose=False) -> bool:
    """Compare two lists of chart tags."""
    # Sort tags by id for consistent comparison
    tags_1_sorted = sorted(tags_1, key=lambda x: x.get("id", 0))
    tags_2_sorted = sorted(tags_2, key=lambda x: x.get("id", 0))

    # Use pretty print to convert tag lists to strings for comparison
    tags_1_str = pprint.pformat(tags_1_sorted, sort_dicts=True)
    tags_2_str = pprint.pformat(tags_2_sorted, sort_dicts=True)

    # Compare the string representations
    if tags_1_str == tags_2_str:
        return True

    if verbose:
        log.warning("Tags differ")
        diff = difflib.unified_diff(tags_1_str.splitlines(), tags_2_str.splitlines(), lineterm="")

        # Print the diff
        for line in diff:
            print(line)

    return False


def _detach(session: Session, row: gm.ChartDiffApprovals | gm.ChartDiffConflicts) -> None:
    """Load a row that was just saved, so that it stays readable when the session is closed.

    A chart diff lives as long as the page is open, but its sessions only as long as one run of it.
    """
    session.refresh(row)
    session.expunge(row)


class _ScoresFetcher:
    """Fetch the views, anomaly scores and articles of charts in the background, while other queries run.

    They come from other services (Metabase/Datasette, Anomalist tables). A failure there leaves that score empty,
    instead of breaking chart-diff.
    """

    def __init__(self, chart_ids: list[int]):
        executor = ThreadPoolExecutor(max_workers=3)
        self._futures = {
            "chart views": executor.submit(get_chart_views_cached, chart_ids),
            "anomaly scores": executor.submit(get_chart_anomalies_cached, chart_ids),
            "article references": executor.submit(get_chart_in_article_views_cached, chart_ids),
        }
        executor.shutdown(wait=False)

    def results(self) -> tuple[dict[int, float], dict[int, float], dict[int, list[ArticleRef]]]:
        """Views, anomaly scores and articles, by chart id. Waits for the ones that haven't arrived yet."""
        results = []
        for name, future in self._futures.items():
            try:
                results.append(future.result())
            except Exception as e:
                log.warning(f"Could not fetch {name}, skipping: {e}")
                results.append({})
        return tuple(results)  # ty: ignore


# TODO: the following functions rely on streamlit. However, we would like to decouple this module from streamlit.
@st_cache_data(custom_text=None)
def get_chart_views_cached(chart_ids: list[int]) -> dict[int, float]:
    # Get chart views
    df_analytics = get_chart_views_last_n_days(chart_ids, ANALYTICS_NUM_DAYS)
    return df_analytics.set_index("chart_id")["views_daily"].to_dict()  # ty: ignore


@st_cache_data(custom_text=None)
def get_chart_anomalies_cached(chart_ids: list[int]) -> dict[int, float]:
    # Imported here: the anomaly detectors take over a second to load, and only this needs them.
    from apps.anomalist.anomalist_api import get_anomalies_for_chart_ids

    # Anomalies
    df_anomalies_all = get_anomalies_for_chart_ids(chart_ids, anomaly_types=("upgrade_change",))
    return df_anomalies_all.set_index("chart_id")["score_mean"].to_dict()  # ty: ignore


@st_cache_data(custom_text=None)
def get_chart_in_article_views_cached(chart_ids: list[int]) -> dict[int, list[ArticleRef]]:
    # Articles
    df_articles = get_post_views_last_n_days(
        chart_ids=chart_ids,
        n_days=30,
        include_parents_of_narrative_charts=True,
        include_references_of_all_charts_block=False,
    ).rename(columns={"post_url": "url", "post_title": "title"})
    return (
        df_articles.groupby("chart_id")[["url", "views_daily", "title"]]
        .apply(lambda x: [ArticleRef(row["url"], row["title"], row["views_daily"]) for _, row in x.iterrows()])
        .to_dict()  # ty: ignore
    )
