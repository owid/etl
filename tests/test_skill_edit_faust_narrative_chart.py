"""Guards for `/edit-faust-metadata`'s narrative-chart editor (`update_narrative_chart.py`): the three ways a narrative
chart goes stale are told apart, each fix edits the stored patch, and a save that didn't take is an error.

The admin API is a stand-in that merges like the server does; no network or database.
"""

import copy
import importlib
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / ".claude/skills/edit-faust-metadata/scripts"))
editor = importlib.import_module("update_narrative_chart")

PARENT: dict[str, Any] = {
    "title": "Aid given", "subtitle": "Aid in constant 2024 US$.", "note": "Net amounts.", "maxTime": "latest",
    "dimensions": [{"variableId": 20, "display": {"unit": "constant 2024 US$"}}],
}  # fmt: skip
PATCH: dict[str, Any] = {
    "$schema": "x", "title": "Aid has tripled", "maxTime": 2023,
    "dimensions": [{"variableId": 20, "display": {"unit": "constant 2024 US$"}}],
}  # fmt: skip


class Api:
    """One narrative chart. Saving drops what equals the parent and redoes the merge, as the server does."""

    def __init__(self, patch, full=None, parent=PARENT, parent_type="chart", broken=False):
        self.patch, self.parent, self.parent_type, self.broken = copy.deepcopy(patch), parent, parent_type, broken
        self.full = full or {**parent, **self.patch}
        self.saves = 0

    def get_narrative_chart(self, _):
        configs = {"configFull": self.full, "configPatch": self.patch, "parentConfigFull": self.parent}
        return copy.deepcopy({"id": 7, "name": "aid-tripled", "parentType": self.parent_type, **configs})

    def update_narrative_chart(self, _, config):
        self.saves += 1
        kept = {"$schema", "dimensions", "maxTime"}
        self.patch = {k: v for k, v in config.items() if k in kept or self.parent.get(k) != v}
        if not self.broken:
            self.full = {**self.parent, **self.patch}


def run(api, **options):
    defaults = dict(refresh=False, reset=[], remap=[], sets=[], set_jsons=[], dry_run=False)
    return "\n".join(editor.update(api, 7, SimpleNamespace(**{**defaults, **options})))


def outdated():
    return Api(PATCH, full={**PARENT, **PATCH, "subtitle": "Aid in constant 2023 US$."})


def test_an_inherited_text_the_parent_changed_is_refreshed_without_pinning_it():
    api = outdated()
    assert "still shows the parent's old subtitle: --refresh" in run(api) and api.saves == 0
    said = run(api, refresh=True)
    assert "constant 2023" in said and "Saved on staging" in said
    assert api.full["subtitle"] == PARENT["subtitle"] and "subtitle" not in api.patch
    assert api.full["title"] == "Aid has tripled" and api.patch["maxTime"] == 2023
    assert "Nothing stale" in run(api)


def test_a_pinned_copy_of_old_text_follows_the_parent_again():
    api = Api(PATCH | {"subtitle": "Aid in constant 2023 US$."})
    assert '--reset "subtitle"' in run(api)
    run(api, reset=["subtitle"])
    assert "subtitle" not in api.patch and api.full["subtitle"] == PARENT["subtitle"]


def test_a_field_the_server_always_stores_takes_the_parents_value_not_the_default():
    api = Api(PATCH, parent=PARENT | {"maxTime": 2025})
    run(api, reset=["maxTime"])
    assert api.patch["maxTime"] == 2025


def test_a_units_stale_copy_is_reset_by_the_name_the_warning_gives_it():
    patch = copy.deepcopy(PATCH)
    patch["dimensions"][0]["display"]["unit"] = "constant 2023 US$"
    api = Api(patch)
    assert '--reset "unit (indicator 20)"' in run(api)
    run(api, reset=["unit (indicator 20)"])
    assert api.full["dimensions"][0]["display"]["unit"] == "constant 2024 US$"


def test_an_old_indicator_is_remapped_only_to_one_of_the_parents():
    old = PATCH | {"dimensions": [{"variableId": 10}], "map": {"columnSlug": "10"}}
    api = Api(old)
    assert "indicator 10 isn't one of the parent's ([20])" in run(api)
    with pytest.raises(SystemExit, match="parent doesn't use"):
        run(api, remap=["10=99"])
    with pytest.raises(SystemExit, match="Not pinned"):
        run(api, remap=["11=20"])
    assert api.saves == 0
    run(api, remap=["10=20"])
    assert api.patch["dimensions"] == [{"variableId": 20}] and api.patch["map"]["columnSlug"] == "20"


def test_the_parents_new_text_is_not_put_over_old_data():
    """The text and the data go together: a refresh alone would say 2024 US$ over an indicator in 2023 US$."""
    old_data = PATCH | {"dimensions": [{"variableId": 10}]}
    api = Api(old_data, full={**PARENT, **old_data, "subtitle": "Aid in constant 2023 US$."})
    assert "old subtitle: comes with the --remap" in run(api)
    for option in ({"refresh": True}, {"reset": ["title"]}, {"set_jsons": ["maxTime=2022"]}):
        with pytest.raises(SystemExit, match="about other data"):
            run(api, **option)
    assert api.saves == 0
    run(api, remap=["10=20"])
    assert api.full["subtitle"] == PARENT["subtitle"] and api.full["dimensions"][0]["variableId"] == 20

    own_text = Api(old_data)  # none of the parent's text is newer, so there is nothing to mismatch
    run(own_text, set_jsons=["maxTime=2022"])
    assert own_text.patch["maxTime"] == 2022


def test_a_remap_points_at_the_unit_it_leaves_old_and_one_call_fixes_both():
    old_data = PATCH | {"dimensions": [{"variableId": 10, "display": {"unit": "constant 2023 US$"}}]}
    said = run(Api(old_data), remap=["10=20"], dry_run=True)
    assert "Still a copy of an older unit (indicator 20)" in said and '--reset "unit (indicator 20)"' in said
    api = Api(old_data)
    assert "Still a copy" not in run(api, remap=["10=20"], reset=["unit (indicator 20)"])
    assert api.full["dimensions"] == PARENT["dimensions"]


def test_every_setting_that_comes_from_the_parent_is_shown_not_only_the_text():
    parent = PARENT | {"id": 3, "map": {"time": 2024, "colorScale": {"baseColorScheme": "Reds"}}}
    patch = PATCH | {"map": {"time": 2020}}
    api = Api(
        patch,
        full={**PARENT, **patch, "map": {"time": 2020, "colorScale": {"baseColorScheme": "Blues"}}},
        parent=parent,
    )
    said = run(api, refresh=True, dry_run=True)
    assert '{"time": 2020, "colorScale": {"baseColorScheme": "Reds"}}' in said and "  id:" not in said


def test_a_dry_run_saves_nothing_and_shows_every_change():
    api = outdated()
    said = run(api, sets=["title=Aid in 2023"], set_jsons=["maxTime=2022"], dry_run=True)
    assert api.saves == 0 and "nothing saved" in said
    assert "Aid in 2023" in said and "maxTime" in said and "2022" in said


def test_a_save_that_did_not_take_is_an_error():
    api = outdated()
    api.broken = True
    with pytest.raises(SystemExit, match="isn't as expected"):
        run(api, refresh=True)


def test_an_edit_under_a_multidim_is_left_as_an_open_item():
    assert "production admin" in run(Api(PATCH, parent_type="multiDim"), refresh=True)
    assert "needs a change of its own in this PR" in run(Api(PATCH), refresh=True)


def test_resetting_what_is_not_pinned_says_so():
    with pytest.raises(SystemExit, match="isn't pinned"):
        run(Api(PATCH), reset=["note"])


def test_production_is_refused():
    with pytest.raises(SystemExit, match="Refusing"):
        editor.main(["--branch", "master", "--id", "7"])
