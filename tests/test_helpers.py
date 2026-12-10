from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
from owid import catalog

from etl import paths
from etl.helpers import (
    PathFinder,
    create_dataset,
    end_with_punctuation,
)


def test_PathFinder_paths():
    def _assert(pf):
        assert pf.channel == "meadow"
        assert pf.namespace == "papers"
        assert pf.version == "2022-11-03"
        assert pf.short_name == "zijdeman_et_al_2015"

    # saved as short_name/__init__.py
    pf = PathFinder(str(paths.STEP_DIR / "data/meadow/papers/2022-11-03/zijdeman_et_al_2015/__init__.py"))
    _assert(pf)
    assert pf.directory == paths.STEP_DIR / "data/meadow/papers/2022-11-03/zijdeman_et_al_2015"

    # saved as short_name/anymodule.py
    pf = PathFinder(str(paths.STEP_DIR / "data/meadow/papers/2022-11-03/zijdeman_et_al_2015/anymodule.py"))
    _assert(pf)
    assert pf.directory == paths.STEP_DIR / "data/meadow/papers/2022-11-03/zijdeman_et_al_2015"

    # saved as short_name.py
    pf = PathFinder(str(paths.STEP_DIR / "data/meadow/papers/2022-11-03/zijdeman_et_al_2015.py"))
    _assert(pf)
    assert pf.directory == paths.STEP_DIR / "data/meadow/papers/2022-11-03"


def test_create_dataset(tmp_path):
    meta = catalog.DatasetMeta(title="Test title")

    dest_dir = tmp_path / "data/garden/flowers/2020-01-01/rose"
    dest_dir.parent.mkdir(parents=True)

    # create metadata YAML file
    step_dir = tmp_path / "etl/steps"
    meta_yml = step_dir / "data/garden/flowers/2020-01-01/rose.meta.yml"
    meta_yml.parent.mkdir(parents=True)
    meta_yml.write_text(
        """
dataset:
    description: Test description
tables: {}""".strip()
    )

    # create dataset
    with patch("etl.paths.STEP_DIR", step_dir):
        ds = create_dataset(dest_dir, tables=[], default_metadata=meta)

    # check metadata
    assert ds.metadata.channel == "garden"
    assert ds.metadata.namespace == "flowers"
    assert ds.metadata.version == "2020-01-01"
    assert ds.metadata.short_name == "rose"
    assert ds.metadata.description == "Test description"
    assert ds.metadata.title == "Test title"


def test_PathFinder_with_private_steps():
    pf = PathFinder(str(paths.STEP_DIR / "data/garden/namespace/2023/name/__init__.py"))

    pf._dag = {
        "data://garden/namespace/2023/name": {
            "snapshot://namespace/2023/snapshot_a",
            "snapshot-private://namespace/2023/snapshot_b",
            # There could be two steps with the same name, one public and one private (odd case).
            "snapshot-private://namespace/2023/snapshot_a",
        }
    }
    assert pf.step == "data://garden/namespace/2023/name"
    assert pf.get_dependency_step_name("snapshot_a") == "snapshot://namespace/2023/snapshot_a"
    assert pf.get_dependency_step_name("snapshot_b") == "snapshot-private://namespace/2023/snapshot_b"
    # In the odd case that two dependencies have the same name, but one is public and the other is private,
    # assume it's public, unless explicitly stated otherwise.
    assert pf.get_dependency_step_name("snapshot_a", is_private=True) == "snapshot-private://namespace/2023/snapshot_a"

    pf._dag = {
        "data-private://garden/namespace/2023/name": {
            "snapshot-private://namespace/2023/name",
        }
    }
    assert pf.step == "data-private://garden/namespace/2023/name"
    assert pf.get_dependency_step_name("name") == "snapshot-private://namespace/2023/name"


@pytest.mark.parametrize(
    "text,expected",
    [
        ("Share of adults with an account", "Share of adults with an account."),
        ("Share of adults with an account.", "Share of adults with an account."),
        ("Which of these do you agree with?", "Which of these do you agree with?"),
        ('... do you agree with?"', '... do you agree with?"'),
        ("Deaths (per 100,000 people).", "Deaths (per 100,000 people)."),
        ("Trailing space is kept as is ", "Trailing space is kept as is."),
        ("", ""),
        ("   ", "   "),
        (None, None),
    ],
)
def test_end_with_punctuation(text, expected):
    assert end_with_punctuation(text) == expected


@pytest.mark.parametrize("missing", [pd.NA, np.nan, pd.NaT])
def test_end_with_punctuation_missing_values(missing):
    # producer text read out of a table column is a pandas missing value, not None
    assert end_with_punctuation(missing) is missing


def test_PathFinder_viz_step_names():
    """A viz recipe under etl/steps/viz/<channel>/... maps to a `viz://<channel>/...` step name, and back."""
    pf = PathFinder(str(paths.STEP_DIR / "viz/chart/animal_welfare/latest/banning_of_chick_culling.py"))
    assert pf.step_type == "viz"
    assert pf.channel == "chart"
    assert pf._create_current_step_name() == "viz://chart/animal_welfare/latest/banning_of_chick_culling"
    assert pf.dest_dir == paths.VIZ_DIR / "chart/animal_welfare/latest/banning_of_chick_culling"
    assert pf.config_path == paths.STEP_DIR / "viz/chart/animal_welfare/latest/banning_of_chick_culling.config.yml"

    pf = PathFinder(str(paths.STEP_DIR / "viz/static/population/2026-01-26/world_population_growth.py"))
    assert pf._create_current_step_name() == "viz://static/population/2026-01-26/world_population_growth"

    pf = PathFinder(str(paths.STEP_DIR / "export/github/co2_data/latest/owid_co2.py"))
    assert pf._create_current_step_name() == "export://github/co2_data/latest/owid_co2"
    assert pf.dest_dir == paths.EXPORT_DIR / "github/co2_data/latest/owid_co2"

    assert PathFinder._get_attributes_from_step_name("viz://chart/who/latest/influenza") == {
        "channel": "chart",
        "namespace": "who",
        "version": "latest",
        "short_name": "influenza",
        "is_private": False,
    }
    # A dependency step name for a chart is built as a `viz://` step.
    assert (
        PathFinder.create_step_name(
            short_name="conflict_data_source", channel="chart", namespace="war", version="latest", step_type="viz"
        )
        == "viz://chart/war/latest/conflict_data_source"
    )


def test_PathFinder_dependency_prefers_the_exact_short_name(monkeypatch):
    """A short name that is the start of another dependency's still resolves to its own step."""
    deps = {
        "viz://chart/ihme_gbd/latest/infant_mortality_rate",
        "viz://chart/un/latest/infant_mortality_rates",
    }
    monkeypatch.setattr(PathFinder, "dependencies", property(lambda self: deps))
    pf = PathFinder(str(paths.STEP_DIR / "viz/chart/animal_welfare/latest/banning_of_chick_culling.py"))
    assert (
        pf.get_dependency_step_name("infant_mortality_rate", step_type="viz", channel="chart")
        == "viz://chart/ihme_gbd/latest/infant_mortality_rate"
    )
    assert (
        pf.get_dependency_step_name("infant_mortality_rates", step_type="viz", channel="chart")
        == "viz://chart/un/latest/infant_mortality_rates"
    )


def test_create_dataset_does_not_inherit_another_datasets_changelog(tmp_path):
    parent = catalog.DatasetMeta(
        short_name="owid_energy",
        version="2026-09-10",
        changelog=[{"date": "2026-09-10", "changes": ["Updated."]}],
    )
    tb = catalog.Table({"country": ["Spain"], "year": [2020], "a": [1.0]}, short_name="derived").format(
        ["country", "year"]
    )
    # A dataset built from another one's metadata doesn't present the parent's release history as its own.
    ds = create_dataset(tmp_path / "garden/example/2026-12-01/derived", [tb], default_metadata=parent)
    assert ds.metadata.changelog == []
    # A step that keeps the short name (like the dataset's own grapher step) keeps it.
    ds = create_dataset(tmp_path / "garden/example/2026-09-10/owid_energy", [tb], default_metadata=parent)
    assert [entry.date for entry in ds.metadata.changelog] == ["2026-09-10"]


def _long_table(short_name: str, causes: list[str], annotation: catalog.Annotation) -> catalog.Table:
    tb = catalog.Table(
        {"country": ["Spain"] * len(causes), "year": [2020] * len(causes), "cause": causes, "deaths": 1.0},
        short_name=short_name,
    ).format(["country", "year", "cause"])
    tb["deaths"].metadata = catalog.VariableMeta(title="Deaths", unit="deaths", annotations=[annotation])  # ty: ignore[missing-attribute]
    return tb


def test_create_dataset_checks_annotation_scopes_across_tables(tmp_path):
    meta = catalog.DatasetMeta(short_name="deaths", version="2026-11-20")
    dest_dir = tmp_path / "garden/example/2026-11-20/deaths"
    # Only one of the tables that share the annotation has data for its values
    annotation = catalog.Annotation(text="Note.", dimensions={"cause": "B"})
    create_dataset(dest_dir, [_long_table("a", ["A"], annotation), _long_table("b", ["B"], annotation)], meta)
    # None has data for a value with a typo
    annotation = catalog.Annotation(text="Note.", dimensions={"cause": "Typo"})
    with pytest.raises(ValueError, match="no data in any table of the dataset"):
        create_dataset(dest_dir, [_long_table("a", ["A"], annotation), _long_table("b", ["B"], annotation)], meta)
    # Also when a grapher dataset is flattened before it is saved
    dest_dir = tmp_path / "grapher/example/2026-11-20/deaths"
    with pytest.raises(ValueError, match="no data in any table of the dataset"):
        create_dataset(dest_dir, [_long_table("a", ["A"], annotation)], meta, run_grapher_checks=False)


def test_create_dataset_does_not_inherit_another_datasets_page_opt_in(tmp_path):
    parent = catalog.DatasetMeta(short_name="owid_energy", version="2026-09-10", dataset_page=True)
    tb = catalog.Table({"country": ["Spain"], "year": [2020], "a": [1.0]}, short_name="owid_energy").format(
        ["country", "year"]
    )
    # Not even the dataset's own grapher step inherits it.
    ds = create_dataset(
        tmp_path / "grapher/example/2026-09-10/owid_energy", [tb], default_metadata=parent, run_grapher_checks=False
    )
    assert ds.metadata.dataset_page is False


def test_create_dataset_rejects_a_dataset_page_with_several_tables(tmp_path, monkeypatch):
    def table(short_name: str) -> catalog.Table:
        return catalog.Table({"country": ["Spain"], "year": [2020], "a": [1.0]}, short_name=short_name).format(
            ["country", "year"]
        )

    # The opt-in comes from the step's own metadata file.
    meta_path = tmp_path / "example.meta.yml"
    meta_path.write_text("dataset:\n  dataset_page: true\n")
    monkeypatch.setattr("etl.helpers.get_metadata_path", lambda dest_dir: meta_path)
    dest_dir = tmp_path / "garden/example/2026-12-10/example"
    with pytest.raises(ValueError, match="more than one table"):
        create_dataset(dest_dir, [table("example"), table("other")])
    # One table is fine.
    ds = create_dataset(dest_dir, [table("example")])
    assert ds.metadata.dataset_page is True


def test_create_dataset_keeps_owners_of_the_tables_datasets_when_they_agree(tmp_path):
    def table_from(short_name: str, owners: list[str]) -> catalog.Table:
        tb = catalog.Table({"country": ["Spain"], "year": [2020], short_name: [1.0]}, short_name=short_name)
        tb[short_name].metadata.origins = [catalog.Origin(producer="Producer", title="Data")]
        tb.metadata.dataset = catalog.DatasetMeta(short_name=short_name, owners=owners)
        return tb.format(["country", "year"])

    # A step that passes no default metadata keeps the owners of the datasets its tables come from, in any channel.
    tables = [table_from("a", ["Ana", "Bo"]), table_from("b", ["Ana", "Bo"])]
    for channel in ["garden", "grapher"]:
        ds = create_dataset(tmp_path / f"{channel}/example/2026-12-04/combined", tables, run_grapher_checks=False)
        assert ds.metadata.owners == ["Ana", "Bo"]
    # If those datasets have different owners, it gets none.
    tables = [table_from("a", ["Ana", "Bo"]), table_from("b", ["Bo", "Cy"])]
    ds = create_dataset(tmp_path / "grapher/example/2026-12-04/combined", tables, run_grapher_checks=False)
    assert ds.metadata.owners == []
    # Given default metadata, its owners are the ones that count.
    meta = catalog.DatasetMeta(owners=["Di"])
    ds = create_dataset(tmp_path / "grapher/example/2026-12-04/combined", tables, meta, run_grapher_checks=False)
    assert ds.metadata.owners == ["Di"]
