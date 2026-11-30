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


def _etl(indicator_config=None, chart_config=None, description_short=None):
    from apps.wizard.app_pages.chart_diff.masked_edits import EtlLayers

    return EtlLayers(
        indicator_config=indicator_config or {}, chart_config=chart_config or {}, description_short=description_short
    )


def test_etl_edit_hidden_by_admin_override():
    from apps.wizard.app_pages.chart_diff.masked_edits import masked_etl_edits

    admin_patch = {"$schema": "x", "id": 1, "slug": "s", "version": 3, "title": "Admin title"}
    before = _etl({"title": "Old ETL title"})
    after = _etl({"title": "New ETL title"})
    assert masked_etl_edits(admin_patch, before, after, inheritance_enabled=True) == ["`title` (set in the admin)"]

    # The admin overrides the title, but ETL didn't change it: an old override, not reported.
    assert masked_etl_edits(admin_patch, after, after, inheritance_enabled=True) == []

    # ETL changed a field the admin doesn't touch: it shows.
    assert masked_etl_edits(admin_patch, _etl({"note": "a"}), _etl({"note": "b"}), inheritance_enabled=True) == []


def test_nested_fields_and_chart_etl_layer():
    from apps.wizard.app_pages.chart_diff.masked_edits import masked_etl_edits

    admin_patch = {"map": {"colorScale": {"baseColorScheme": "Reds"}}}
    # Different corners of `map`: the ETL edit shows.
    before = _etl(chart_config={"map": {"time": 2020}})
    after = _etl(chart_config={"map": {"time": 2021}})
    assert masked_etl_edits(admin_patch, before, after, inheritance_enabled=True) == []
    # Same leaf, in the chart's own ETL layer.
    before = _etl(chart_config={"map": {"colorScale": {"baseColorScheme": "Blues"}}})
    after = _etl(chart_config={"map": {"colorScale": {"baseColorScheme": "Greens"}}})
    assert masked_etl_edits(admin_patch, before, after, inheritance_enabled=True) == [
        "`map.colorScale.baseColorScheme` (set in the admin)"
    ]


def test_description_short_hidden_by_admin_subtitle():
    from apps.wizard.app_pages.chart_diff.masked_edits import masked_etl_edits

    before = _etl(description_short="Old.")
    after = _etl(description_short="New.")
    assert masked_etl_edits({"subtitle": "Admin."}, before, after, inheritance_enabled=True) == [
        "`description_short` (the chart sets its own `subtitle` in the admin)"
    ]
    assert masked_etl_edits({}, before, after, inheritance_enabled=True) == []


def test_inheritance_off_hides_indicator_config():
    from apps.wizard.app_pages.chart_diff.masked_edits import masked_etl_edits

    before = _etl({"note": "Old."})
    after = _etl({"note": "New."})
    assert masked_etl_edits({}, before, after, inheritance_enabled=False) == [
        "`note` (inheritance is off for this chart)"
    ]
    assert masked_etl_edits({}, before, after, inheritance_enabled=True) == []


def test_new_chart_reports_overridden_etl_fields():
    from apps.wizard.app_pages.chart_diff.masked_edits import masked_etl_edits

    # No production chart: every ETL value is new, so an admin override of one hides it.
    after = _etl({"title": "ETL title", "note": "ETL note"})
    assert masked_etl_edits({"title": "Admin title"}, None, after, inheritance_enabled=True) == [
        "`title` (set in the admin)"
    ]
