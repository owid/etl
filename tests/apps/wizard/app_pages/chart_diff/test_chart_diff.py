from datetime import datetime, timedelta
from types import SimpleNamespace

# NOTE: chart_diff is imported lazily inside each test, not at module top.
# Importing it applies its module-level @st_cache_data decorators, which call
# is_running_in_streamlit() — a @cache'd function frozen on first call. During
# pytest collection (no Streamlit runtime) that freezes it to False process-wide,
# which routes other apps' cached functions onto the non-Streamlit path and
# breaks unrelated integration tests (e.g. producer_analytics). Keeping the
# import inside the test bodies means collection never triggers it.


def _chart(chart_id: int, created_at: datetime, catalog_path: str | None = None, config_id: str | None = None):
    return SimpleNamespace(
        id=chart_id,
        createdAt=created_at,
        updatedAt=created_at + timedelta(hours=1),
        lastEditedAt=created_at + timedelta(minutes=30),
        etlConfigCatalogPath=catalog_path,
        configId=config_id or f"config-uuid-{chart_id}",
    )


def test_config_uuid_identifies_chart_twins():
    from apps.wizard.app_pages.chart_diff.chart_diff import (
        ChartDiff,
        _is_cross_env_twin,
        _same_chart_across_envs,
        _target_version_for_review,
    )

    # Same config UUID, different numeric ids: a chart synced from staging to
    # production. No ETL columns needed — configId exists everywhere.
    config_id = "0198c0e8-0000-7000-8000-000000000000"
    source = _chart(100, datetime(2026, 1, 1), config_id=config_id)
    target = _chart(200, datetime(2026, 1, 2), config_id=config_id)

    assert _same_chart_across_envs(source, target)
    assert _is_cross_env_twin(source, target)
    assert _target_version_for_review(source, target) is None

    diff = ChartDiff(source_chart=source, target_chart=target, approval=None, conflict=None)
    assert diff.chart_id == source.id


def test_config_uuid_matching_ignores_case():
    from apps.wizard.app_pages.chart_diff.chart_diff import (
        _is_cross_env_twin,
        _same_chart_across_envs,
        same_config_uuid,
    )

    # UUIDs are case-insensitive, and the grapher admin accepts a caller-supplied
    # UUID in any case — so the same chart may be stored upper-case in one
    # environment and lower-case in another.
    source = _chart(100, datetime(2026, 1, 1), config_id="0198C0E8-0000-7000-8000-000000000000")
    target = _chart(200, datetime(2026, 1, 2), config_id="0198c0e8-0000-7000-8000-000000000000")

    assert same_config_uuid(source.configId, target.configId)
    assert not same_config_uuid(source.configId, None)
    assert not same_config_uuid(None, None)
    assert _same_chart_across_envs(source, target)
    assert _is_cross_env_twin(source, target)


def test_catalog_path_identifies_etl_chart_twins():
    from apps.wizard.app_pages.chart_diff.chart_diff import (
        ChartDiff,
        _is_cross_env_twin,
        _same_chart_across_envs,
        _target_version_for_review,
    )

    source = _chart(100, datetime(2026, 1, 1), "animal_welfare/latest/chart#chart")
    target = _chart(200, datetime(2026, 1, 2), "animal_welfare/latest/chart#chart")

    assert _same_chart_across_envs(source, target)
    assert _is_cross_env_twin(source, target)
    assert _target_version_for_review(source, target) is None

    diff = ChartDiff(source_chart=source, target_chart=target, approval=None, conflict=None)
    assert diff.chart_id == source.id


def test_regular_charts_still_match_by_id_and_created_at():
    from apps.wizard.app_pages.chart_diff.chart_diff import (
        _is_cross_env_twin,
        _same_chart_across_envs,
        _target_version_for_review,
    )

    created_at = datetime(2026, 1, 1)
    # Different config UUIDs (e.g. rows written before configIds were carried
    # across environments would still differ) — the id+createdAt fallback
    # must keep matching these.
    source = _chart(100, created_at, config_id="config-uuid-source")
    target = _chart(100, created_at, config_id="config-uuid-target")

    assert _same_chart_across_envs(source, target)
    assert not _is_cross_env_twin(source, target)
    assert _target_version_for_review(source, target) == (target.updatedAt, target.lastEditedAt)


# --- When a review stops applying to the target chart -------------------------


def test_review_holds_through_an_indicator_rebuild_of_the_target():
    from etl.grapher.model import TargetVersion, review_still_holds

    # Approved on staging while production was last edited at 10:00 ...
    edited = datetime(2026, 11, 6, 10, 0)
    recorded = edited
    # ... then the production ETL rewrote the chart's inherited config: only updatedAt moves.
    rebuilt = TargetVersion(updated_at=datetime(2026, 11, 6, 16, 40), edited_at=edited)

    assert review_still_holds(recorded, rebuilt)


def test_review_expires_when_the_target_is_edited():
    from etl.grapher.model import TargetVersion, review_still_holds

    recorded = datetime(2026, 11, 6, 10, 0)
    edited_later = TargetVersion(updated_at=datetime(2026, 11, 6, 12, 0), edited_at=datetime(2026, 11, 6, 12, 0))

    assert not review_still_holds(recorded, edited_later)


def test_reviews_recorded_with_updated_at_still_hold():
    from etl.grapher.model import TargetVersion, review_still_holds

    # Reviews recorded before the switch hold the target's updatedAt. A tag edit moves only
    # lastEditedAt, so it can sit above the recorded updatedAt with nothing changed since.
    untouched = TargetVersion(updated_at=datetime(2026, 11, 1, 9, 0), edited_at=datetime(2026, 11, 1, 9, 5))
    assert review_still_holds(untouched.updated_at, untouched)

    # Usual case: updatedAt >= lastEditedAt, so a later indicator rebuild keeps it valid too.
    recorded = datetime(2026, 11, 1, 9, 0)
    rebuilt = TargetVersion(updated_at=datetime(2026, 11, 6, 16, 40), edited_at=datetime(2026, 11, 1, 9, 0))
    assert review_still_holds(recorded, rebuilt)


def test_reviews_ignore_the_targets_own_etl_push():
    from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff, _target_version_for_review
    from etl.grapher.model import review_still_holds

    # Approved on staging while production was last edited by hand on Nov 26 ...
    source = _chart(100, datetime(2026, 11, 1))
    target = _chart(100, datetime(2026, 11, 1))
    recorded = datetime(2026, 11, 26, 18, 34)
    # ... then the deploy's ETL pushed the reviewed ETL layer, which moves lastEditedAt.
    target.lastEditedAt = datetime(2026, 12, 7, 13, 21)
    assert not review_still_holds(recorded, _target_version_for_review(source, target))

    # The loader then passes the last admin edit instead, and the review holds.
    assert review_still_holds(recorded, _target_version_for_review(source, target, edited_at=recorded))

    # Nor does the push put the chart in conflict.
    staging_created_at = datetime(2026, 12, 7, 10, 22)
    common = dict(source_chart=source, target_chart=target, approval=None, conflict=None)
    assert ChartDiff(**common, staging_created_at=staging_created_at).in_conflict
    assert not ChartDiff(**common, staging_created_at=staging_created_at, target_edited_at=recorded).in_conflict


def test_review_without_a_target_version_matches_only_none():
    from etl.grapher.model import TargetVersion, review_still_holds

    target = TargetVersion(updated_at=datetime(2026, 1, 1), edited_at=datetime(2026, 1, 1))

    assert review_still_holds(None, None)
    assert not review_still_holds(None, target)
    assert not review_still_holds(datetime(2026, 1, 1), None)


# --- What a sync would drop from the target's authored layer ------------------
#
# A chart created on a staging branch has no counterpart in production when it is reviewed, so
# its approval records no production version and never goes stale. Production's own ETL creates
# the chart after the merge; if someone edits it there before chart-sync runs, the approval still
# matches. `patch_paths_lost_by_sync` is what tells chart-sync to refuse instead of overwriting.

# What grapher puts in a chart's authored layer when the ETL creates it: the slug, plus
# bookkeeping it writes itself.
_BOOTSTRAP_PATCH = {
    "$schema": "https://files.ourworldindata.org/schemas/grapher-schema.011.json",
    "id": 9231,
    "version": 1,
    "slug": "whales-caught",
}


def test_freshly_created_target_chart_loses_nothing():
    from apps.wizard.app_pages.chart_diff.chart_diff import patch_paths_lost_by_sync

    # Production's chart as its ETL just created it; staging carries an admin edit to sync.
    assert patch_paths_lost_by_sync(_BOOTSTRAP_PATCH, {**_BOOTSTRAP_PATCH, "note": "Added on staging."}) == []


def test_edit_made_in_the_target_admin_is_reported():
    from apps.wizard.app_pages.chart_diff.chart_diff import patch_paths_lost_by_sync

    target = {**_BOOTSTRAP_PATCH, "subtitle": "Hotfixed in production.", "note": "And a note."}
    source = {**_BOOTSTRAP_PATCH, "note": "And a note."}
    assert patch_paths_lost_by_sync(target, source) == ["subtitle"]


def test_bookkeeping_keys_are_not_reported():
    from apps.wizard.app_pages.chart_diff.chart_diff import patch_paths_lost_by_sync

    # `id`, `version` and `$schema` are written by grapher, not by a person, and the two
    # environments hand out their own — so the target can carry them while the source doesn't.
    # Reporting those would block every sync.
    assert patch_paths_lost_by_sync(_BOOTSTRAP_PATCH, {"slug": "whales-caught"}) == []


def test_keys_present_on_both_sides_are_not_reported():
    from apps.wizard.app_pages.chart_diff.chart_diff import patch_paths_lost_by_sync

    # The source wins on a shared key by design — that difference is the change the reviewer
    # approved in chart-diff (here, a slug renamed on staging), not something being lost.
    source = {**_BOOTSTRAP_PATCH, "slug": "whales-caught-renamed-on-staging"}
    assert patch_paths_lost_by_sync(_BOOTSTRAP_PATCH, source) == []


def test_missing_patches_are_handled():
    from apps.wizard.app_pages.chart_diff.chart_diff import patch_paths_lost_by_sync

    assert patch_paths_lost_by_sync(None, None) == []
    assert patch_paths_lost_by_sync({}, _BOOTSTRAP_PATCH) == []
    assert patch_paths_lost_by_sync({"note": "Only in the target."}, None) == ["note"]


def test_nested_fields_are_compared_field_by_field():
    from apps.wizard.app_pages.chart_diff.chart_diff import patch_paths_lost_by_sync

    # Each side authored a different corner of the same object. Treating `yAxis` as a shared key
    # would let the target's half be dropped when the server re-diffs the source's config.
    target = {**_BOOTSTRAP_PATCH, "yAxis": {"min": 0}}
    source = {**_BOOTSTRAP_PATCH, "yAxis": {"max": 100}}
    assert patch_paths_lost_by_sync(target, source) == ["yAxis.min"]

    # Same leaf on both sides: the source wins, as the reviewer approved.
    assert (
        patch_paths_lost_by_sync({**_BOOTSTRAP_PATCH, "yAxis": {"min": 0}}, {**_BOOTSTRAP_PATCH, "yAxis": {"min": 5}})
        == []
    )

    # Deeper nesting, and a whole object the source lacks.
    target = {**_BOOTSTRAP_PATCH, "map": {"colorScale": {"baseColorScheme": "Reds", "binningStrategy": "manual"}}}
    source = {**_BOOTSTRAP_PATCH, "map": {"colorScale": {"baseColorScheme": "Blues"}}, "note": "On staging."}
    assert patch_paths_lost_by_sync(target, source) == ["map.colorScale.binningStrategy"]


def _discover(source_rows: list[dict], target_rows: list[dict]):
    """Run chart-config discovery on fake source and target `charts` rows."""
    import json
    from unittest import mock

    import pandas as pd

    from apps.wizard.app_pages.chart_diff import chart_diff

    def frame(rows):
        return pd.DataFrame(
            [
                {
                    "chartId": r["id"],
                    "chartChecksum": json.dumps(r["config"], sort_keys=True) + str(r.get("inheritance", 1)),
                    "chartConfig": json.dumps(r["config"]),
                    "isInheritanceEnabled": r.get("inheritance", 1),
                    "published": r["published"],
                }
                for r in rows
            ],
            columns=["chartId", "chartChecksum", "chartConfig", "isInheritanceEnabled", "published"],
        )

    source, target = object(), object()
    with (
        mock.patch.object(chart_diff, "get_staging_creation_time", return_value=datetime(2026, 1, 1)),
        mock.patch.object(
            chart_diff, "read_sql", side_effect=lambda q, s, params: frame(source_rows if s is source else target_rows)
        ),
    ):
        return chart_diff._modified_chart_configs_on_staging(source, target)


def test_a_publication_only_change_is_listed_as_a_config_change():
    # Same config (grapher no longer stores `isPublished` in it), different publication state.
    cfg = {"title": "T"}
    df = _discover([{"id": 1, "config": cfg, "published": 0}], [{"id": 1, "config": cfg, "published": 1}])
    assert df.loc[1, "configEdited"]


def test_a_publication_change_is_listed_even_when_configs_differ_only_in_the_key():
    # The configs still carry `isPublished`, which the config comparison ignores.
    df = _discover(
        [{"id": 1, "config": {"title": "T", "isPublished": True}, "published": 1}],
        [{"id": 1, "config": {"title": "T", "isPublished": False}, "published": 0}],
    )
    assert df.loc[1, "configEdited"]


def test_matching_configs_and_publication_are_not_listed_as_config_changes():
    df = _discover(
        [{"id": 1, "config": {"title": "T", "version": 2}, "published": 1}],
        [{"id": 1, "config": {"title": "T", "version": 1}, "published": 1}],
    )
    assert 1 not in df.index


def test_a_new_chart_is_not_a_publication_change():
    df = _discover([{"id": 1, "config": {"title": "T"}, "published": 1}], [])
    assert df.loc[1, "configEdited"]  # new, so its checksum has no match, as before


def test_publication_edited_compares_the_column():
    from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff

    diff = ChartDiff.__new__(ChartDiff)
    diff.source_chart = SimpleNamespace(published=1)  # ty: ignore[invalid-assignment]
    diff.target_chart = SimpleNamespace(published=0)  # ty: ignore[invalid-assignment]
    assert diff.publication_edited
    diff.target_chart = SimpleNamespace(published=1)  # ty: ignore[invalid-assignment]
    assert not diff.publication_edited
    diff.target_chart = None
    assert not diff.publication_edited


def test_scores_survive_a_failing_service(monkeypatch):
    """Views, anomalies and articles come from different services: if one is down, the others are still used."""
    from apps.wizard.app_pages.chart_diff import chart_diff

    def unavailable(chart_ids):
        raise ConnectionError("Metabase is down")

    monkeypatch.setattr(chart_diff, "get_chart_views_cached", unavailable)
    monkeypatch.setattr(chart_diff, "get_chart_anomalies_cached", lambda chart_ids: {1: 0.5})
    monkeypatch.setattr(chart_diff, "get_chart_in_article_views_cached", lambda chart_ids: {1: []})

    assert chart_diff._ScoresFetcher([1]).results() == ({}, {1: 0.5}, {1: []})


def test_saved_approval_is_readable_after_the_session_closes():
    """A chart diff keeps its approval for as long as the page is open, longer than any session."""
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import Session

    import etl.grapher.model as gm
    from apps.wizard.app_pages.chart_diff.chart_diff import _detach

    engine = create_engine("sqlite://")
    now = "2026-01-02 00:00:00.000000"
    event.listen(engine, "connect", lambda conn, _: conn.create_function("utc_timestamp", 0, lambda: now))
    gm.ChartDiffApprovals.__table__.create(engine)  # ty: ignore
    with Session(engine) as session:
        approval = gm.ChartDiffApprovals(
            chartId=1, sourceUpdatedAt=datetime(2026, 1, 1), targetUpdatedAt=None, status="approved"
        )
        session.add(approval)
        session.commit()
        _detach(session, approval)
    assert (approval.status, approval.updatedAt) == ("approved", datetime(2026, 1, 2))


def test_a_refreshed_chart_keeps_its_relevance_among_the_others(monkeypatch):
    from apps.wizard.app_pages.chart_diff import chart_diff_show
    from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiffScores, set_relevance

    def diff(chart_id: int, views: float):
        scores = ChartDiffScores(chart_views=views, anomaly=None, num_articles=None)
        return SimpleNamespace(chart_id=chart_id, scores=scores, is_draft=False)

    popular, small = diff(1, 1000), diff(2, 10)
    set_relevance([popular, small])
    before = small.scores.relevance

    # Refreshing loads the chart alone, where it is the most relevant one
    alone = diff(2, 10)
    set_relevance([alone])
    assert alone.scores.relevance > before
    state = SimpleNamespace(chart_diffs={1: popular, 2: small}, chart_changes={})
    monkeypatch.setattr(chart_diff_show.st, "session_state", state)
    monkeypatch.setattr(
        chart_diff_show, "ChartDiffsLoader", lambda *_, **__: SimpleNamespace(get_diffs=lambda **_: [alone])
    )
    monkeypatch.setattr(chart_diff_show, "load_changes", lambda *_: {2: None})
    monkeypatch.setattr(chart_diff_show, "get_comparisons", lambda: SimpleNamespace(start=lambda *_, **__: None))
    show = SimpleNamespace(diff=small, source_engine=None, target_engine=None, _invalidate_history_cache=lambda: None)
    chart_diff_show.ChartDiffShow._refresh_chart_diff(show)

    assert state.chart_diffs[2] is alone
    assert alone.scores.relevance == before
