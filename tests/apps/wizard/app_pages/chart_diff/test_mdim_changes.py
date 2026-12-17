from datetime import datetime
from typing import Any

import pandas as pd

from apps.wizard.app_pages.chart_diff.mdim_changes import (
    ViewChange,
    compute_mdim_changes,
    group_views,
    normalize,
    strip_version,
)

MDIM = "ns/latest/mdim#mdim"
CREATED = datetime(2026, 11, 30, 8)
BEFORE = datetime(2026, 11, 1)
AFTER = datetime(2026, 11, 30, 10)
OLD_DATASET = "grapher/ns/2026-01-01/ds"
NEW_DATASET = "grapher/ns/2026-11-30/ds"
OLD = f"{OLD_DATASET}/tb"
NEW = f"{NEW_DATASET}/tb"


class Env:
    """One environment's tables, built view by view."""

    def __init__(self, mdim_md5="m1", updated=AFTER):
        self.mdim_md5 = mdim_md5
        self.updated = updated
        self.views = []
        self.vars = []
        self.view_configs = {}
        self.mdim_config: dict[str, Any] = {"title": {"title": "T"}, "dimensions": [], "views": []}

    def add_view(self, view_id, config_id, md5, config, variables, dims=None, entry=None):
        self.views.append(
            {
                "catalogPath": MDIM,
                "viewId": view_id,
                "chartConfigId": config_id,
                "configMd5": md5,
                "updatedAt": self.updated,
            }
        )
        self.view_configs[config_id] = config
        for prop, var_id, path, data, meta, edited in variables:
            self.vars.append(
                {
                    "catalogPath": MDIM,
                    "viewId": view_id,
                    "property": prop,
                    "variableId": var_id,
                    "variableCatalogPath": path,
                    "dataChecksum": data,
                    "metadataChecksum": meta,
                    "dataEditedAt": edited,
                    "metadataEditedAt": edited,
                }
            )
        self.mdim_config["views"].append(
            {"fullConfigId": config_id, "dimensions": dims or {}, "config": {}, **(entry or {})}
        )
        return self


def _compare_all(src: Env, tgt: Env | None, changed_datasets=None):
    tgt = tgt or Env()
    mdim_cols = ["catalogPath", "configMd5", "updatedAt"]
    tgt_mdims = pd.DataFrame([[MDIM, tgt.mdim_md5, tgt.updated]] if tgt.views else [], columns=mdim_cols)
    var_cols = ["catalogPath", "viewId", "property", "variableId", "variableCatalogPath", "dataChecksum"]
    var_cols += ["metadataChecksum", "dataEditedAt", "metadataEditedAt"]
    view_cols = ["catalogPath", "viewId", "chartConfigId", "configMd5", "updatedAt"]
    return compute_mdim_changes(
        pd.DataFrame([[MDIM, src.mdim_md5, src.updated]], columns=mdim_cols),
        tgt_mdims,
        pd.DataFrame(src.views, columns=view_cols),
        pd.DataFrame(tgt.views, columns=view_cols),
        pd.DataFrame(src.vars, columns=var_cols),
        pd.DataFrame(tgt.vars, columns=var_cols),
        src.view_configs,
        tgt.view_configs,
        {MDIM: src.mdim_config},
        {MDIM: tgt.mdim_config} if tgt.views else {},
        CREATED,
        changed_datasets,
    )


def _compare(src: Env, tgt: Env | None, changed_datasets=None):
    (change,) = _compare_all(src, tgt, changed_datasets)
    return change


def _view(config_extra=None, var_id=1, path=f"{OLD}#a", data="d", meta="m", edited=BEFORE, md5="c1"):
    config = {"dimensions": [{"property": "y", "variableId": var_id}], **(config_extra or {})}
    return dict(
        config_id="cfg-1",
        md5=md5,
        config=config,
        variables=[("y", var_id, path, data, meta, edited)],
        entry={"indicators": {"y": [{"id": var_id, "catalogPath": path}]}},
    )


def test_identical_environments_have_no_changes():
    change = _compare(Env().add_view("v=a", **_view()), Env().add_view("v=a", **_view()))
    assert not change.has_changes
    assert [v.status for v in change.views] == ["unchanged"]


def test_config_change_is_labelled_by_key():
    src = Env("m2").add_view("v=a", **_view({"subtitle": "new"}, md5="c2"))
    change = _compare(src, Env().add_view("v=a", **_view({"subtitle": "old"})))
    assert change.views[0].status == "changed"
    assert change.views[0].changes == ("subtitle",)
    assert change.views[0].config_keys == ["subtitle"]


def test_version_bump_reads_as_indicator_version_only():
    # New variable id and version, everything else equal: ids also appear in a slug field.
    src = Env("m2").add_view(
        "v=a", **_view({"sortColumnSlug": "2"}, var_id=2, path=f"{NEW}#a", md5="c2", data="d", edited=AFTER)
    )
    tgt = Env().add_view("v=a", **_view({"sortColumnSlug": "1"}, var_id=1, path=f"{OLD}#a"))
    change = _compare(src, tgt, changed_datasets={NEW_DATASET})
    assert change.views[0].changes == ("indicator version",)
    assert change.mdim_changes == ()
    # A version the branch doesn't build comes from production having moved on.
    assert _compare(src, tgt, changed_datasets={"grapher/other/2026-01-01/ds"}).views[0].status == "unchanged"


def test_version_bump_with_new_data():
    src = Env("m2").add_view("v=a", **_view(var_id=2, path=f"{NEW}#a", md5="c2", data="d2", edited=AFTER))
    change = _compare(src, Env().add_view("v=a", **_view()), changed_datasets={NEW_DATASET})
    assert change.views[0].changes == ("data", "indicator version")
    assert change.views[0].data_changes == (("grapher/ns/*/ds/tb#a", 2, 1),)


def test_checksum_changes_need_a_dataset_rebuilt_on_this_branch():
    src = Env().add_view("v=a", **_view(data="d2", meta="m2", edited=AFTER))
    tgt = Env().add_view("v=a", **_view())
    view = _compare(src, tgt, changed_datasets={OLD_DATASET}).views[0]
    assert view.changes == ("data", "metadata")
    # The indicator whose data changed, to compare its data points.
    assert view.data_changes == (("grapher/ns/*/ds/tb#a", 1, 1),)
    # Lagging behind master: the dataset isn't touched by the branch...
    assert _compare(src, tgt, changed_datasets={"grapher/other/2026-01-01/ds"}).views[0].status == "unchanged"
    # ...or wasn't rebuilt after the staging server was created.
    src_old = Env().add_view("v=a", **_view(data="d2", edited=BEFORE))
    assert _compare(src_old, tgt, changed_datasets={OLD_DATASET}).views[0].status == "unchanged"


def test_swapped_indicator():
    src = Env("m2").add_view("v=a", **_view(var_id=3, path=f"{OLD}#b", md5="c2"))
    change = _compare(src, Env().add_view("v=a", **_view()))
    assert change.views[0].changes == ("indicators",)
    # Swapped in production, after the staging server was created.
    src_lagging = Env("m2", updated=BEFORE).add_view("v=a", **_view(var_id=3, path=f"{OLD}#b", md5="c2"))
    assert _compare(src_lagging, Env().add_view("v=a", **_view())).views[0].status == "unchanged"


def test_view_gaining_its_first_indicator():
    tgt_view = {**_view(), "config": {"dimensions": []}, "variables": [], "entry": {}}
    change = _compare(Env("m2").add_view("v=a", **_view(md5="c2")), Env().add_view("v=a", **tgt_view))
    assert change.views[0].changes == ("indicators",)


def test_missing_checksums_are_not_a_change():
    src = Env().add_view("v=a", **_view(data=None, meta=None, edited=AFTER))
    tgt = Env().add_view("v=a", **_view(data=None, meta=None))
    assert _compare(src, tgt).views[0].status == "unchanged"


def test_view_metadata_and_display_changes():
    view = _view()
    src_view = {**view, "entry": {**view["entry"], "metadata": {"description_short": "new"}}}
    src_view["entry"]["indicators"] = {"y": [{"id": 1, "catalogPath": f"{OLD}#a", "display": {"name": "A"}}]}
    change = _compare(Env("m2").add_view("v=a", **src_view), Env().add_view("v=a", **view))
    assert change.views[0].changes == ("indicator display", "view metadata")
    # Neither is a key of the view's chart config.
    assert change.views[0].config_keys == []


def test_display_settings_in_the_chart_config_read_as_indicator_display():
    view = _view()
    src_view = {**view, "md5": "c2"}
    src_view["config"] = {"dimensions": [{"property": "y", "variableId": 1, "display": {"name": "A"}}]}
    change = _compare(Env().add_view("v=a", **src_view), Env().add_view("v=a", **view))
    assert change.views[0].changes == ("indicator display",)


def test_changes_from_production_moving_on_are_ignored():
    # Staging didn't rebuild the MDIM: its differences come from newer production edits.
    src = Env("m2", updated=BEFORE).add_view("v=a", **_view({"subtitle": "old"}, md5="c2"))
    src.mdim_config["title"] = {"title": "old"}
    tgt = Env().add_view("v=a", **_view({"subtitle": "new"})).add_view("v=b", **{**_view(), "config_id": "cfg-2"})
    tgt.mdim_config["title"] = {"title": "new"}
    change = _compare(src, tgt)
    assert not change.has_changes
    assert [v.view_id for v in change.views] == ["v=a"]
    # ...and an MDIM missing in production that staging didn't rebuild was deleted there.
    assert _compare_all(Env(updated=BEFORE).add_view("v=a", **_view()), None) == []


def test_mdim_level_changes_ignore_bookkeeping():
    src = Env("m2").add_view("v=a", **_view())
    src.mdim_config["downloadPackage"] = {"url": "https://api-staging.owid.io/..."}
    src.mdim_config["dimensions"] = [{"slug": "v", "choices": [{"slug": "a", "description": "new"}]}]
    change = _compare(src, Env().add_view("v=a", **_view()))
    assert change.mdim_changes == ("dimensions",)
    assert change.has_changes


def test_new_and_removed_views_and_new_mdim():
    src = Env("m2").add_view("v=a", **_view()).add_view("v=b", **{**_view(), "config_id": "cfg-2"})
    tgt = Env().add_view("v=a", **_view()).add_view("v=c", **{**_view(), "config_id": "cfg-3"})
    change = _compare(src, tgt)
    assert {v.view_id: v.status for v in change.views} == {"v=a": "unchanged", "v=b": "new", "v=c": "removed"}
    assert change.change_labels == ["new view", "removed view"]

    change = _compare(src, None)
    assert change.is_new and {v.status for v in change.views} == {"new"}


def test_group_views_puts_the_default_view_first():
    views = [
        ViewChange("a", "changed", ("subtitle",)),
        ViewChange("b", "changed", ("title",)),
        ViewChange("c", "changed", ("title",)),
        ViewChange("d", "changed", ("subtitle",)),
        ViewChange("e", "changed", ("subtitle",)),
    ]
    groups = group_views(views, first_view_id="c")
    assert [[v.view_id for v in g] for g in groups] == [["c", "b"], ["a", "d", "e"]]


def test_normalize_and_strip_version():
    assert strip_version(f"{NEW}#a") == "grapher/ns/*/ds/tb#a"
    config = {"id": 5, "dimensions": [{"variableId": 2}], "map": {"columnSlug": "2"}, "title": "2"}
    out = normalize(config, {2: "p"}, ignore_keys=("id",))
    assert out == {"dimensions": [{"variableId": "p"}], "map": {"columnSlug": "p"}, "title": "p"}
