from types import SimpleNamespace

from apps.wizard.app_pages.chart_diff.mdim_changes import INDICATORS, MdimChange, ViewChange
from apps.wizard.app_pages.chart_diff.mdim_diff import _MdimViews, _needs_config, _summary, _view_diff


def _entries(path: str, var_id: int) -> dict:
    return {"cfg": {"fullConfigId": "cfg", "indicators": {"y": [{"id": var_id, "catalogPath": path}]}}}


def _config(var_id: int) -> dict:
    return {"cfg": {"dimensions": [{"property": "y", "variableId": var_id}], "subtitle": "S"}}


def test_swapped_indicators_show_the_catalog_paths_of_the_view_entry():
    view = ViewChange("v=a", "changed", (INDICATORS,), source_config_id="cfg", target_config_id="cfg")
    views = SimpleNamespace(
        entries_s=_entries("grapher/ns/2026/ds/tb#b", 2), entries_t=_entries("grapher/ns/2026/ds/tb#a", 1)
    )
    diff = _view_diff(view, views, _config(2), _config(1))  # ty: ignore
    assert list(diff) == ["view entry indicators"]
    assert "-      catalogPath: grapher/ns/2026/ds/tb#a" in diff["view entry indicators"]
    assert "+      catalogPath: grapher/ns/2026/ds/tb#b" in diff["view entry indicators"]


def test_swapped_indicators_fall_back_to_the_chart_config_without_a_view_entry():
    view = ViewChange("v=a", "changed", (INDICATORS,), source_config_id="cfg", target_config_id="cfg")
    views = SimpleNamespace(entries_s={}, entries_t={})
    diff = _view_diff(view, views, _config(2), _config(1))  # ty: ignore
    assert list(diff) == ["dimensions"]


def test_only_views_whose_diff_shows_in_the_chart_config_read_it():
    assert _needs_config(ViewChange("v=a", "changed", ("subtitle",)))
    assert _needs_config(ViewChange("v=a", "changed", (INDICATORS,)))
    assert not _needs_config(ViewChange("v=a", "changed", ("data", "indicator version")))
    assert not _needs_config(ViewChange("v=a", "unchanged"))


def test_choice_names_are_stripped_for_badges():
    mdim = SimpleNamespace(
        config={
            "dimensions": [
                {
                    "slug": "p",
                    "name": "Period",
                    "choices": [{"slug": "a", "name": "Year "}, {"slug": "nan", "name": ""}],
                }
            ]
        }
    )
    views = _MdimViews(mdim, None)  # ty: ignore
    assert views.badges({"p": "a"}) == ":blue-badge[:gray[Period:] **Year**]"
    assert views.choice_name("p", "nan") == "—"


def test_summary_counts_removed_views_apart():
    views = [
        ViewChange("a", "changed", ("note",)),
        ViewChange("b", "new"),
        ViewChange("c", "removed"),
        ViewChange("d", "unchanged"),
    ]
    change = MdimChange("ns/latest/m#m", False, (), views)
    assert _summary(change) == "**ns/latest/m#m** · 3 views · 2 changed · 1 removed · Footnote, New view, Removed view"
