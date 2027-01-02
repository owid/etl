#
#  test_etl.py
#

"""
Check the integrity of the DAG.
"""

from pathlib import Path
from unittest.mock import patch

import yaml

from etl import config, paths
from etl.command import _detect_strictness_level, _grapher_steps
from etl.dag_helpers import load_dag
from etl.snapshot import Snapshot
from etl.steps import DataStep, Step, compile_steps, filter_to_subgraph


def test_all_data_steps_have_code():
    # find all data steps
    steps = [s for s in get_all_steps() if isinstance(s, DataStep)]

    for s in steps:
        assert s.can_execute(), f'no code found for step "data://{s.path}"'


# Non-redistributable datasets that are public anyway. Don't add to this list.
PUBLIC_NON_REDISTRIBUTABLE_DATASETS = {
    # Private until it was published with the author's permission. The flag predates that, so either the flag goes, or
    # the permission covers only the charts and the dataset has to be private.
    "energy/2025-11-19/historical_battery_costs",
}


def test_non_redistributable_datasets_are_private():
    """The catalog publishes every `data://` step and `snapshot://` file in full, so a dataset whose producer doesn't
    let us redistribute it must be private in each channel, down to its own snapshot."""
    steps_dir = paths.STEP_DIR / "data"
    flagged = set()
    for path in steps_dir.glob("*/*/*/*.meta.yml"):
        text = path.read_text()
        # Parsing every metadata file takes minutes, and only a few of them mention the flag.
        if "non_redistributable" in text and yaml.safe_load(text).get("dataset", {}).get("non_redistributable"):
            _, namespace, version, filename = path.relative_to(steps_dir).parts
            flagged.add(f"{namespace}/{version}/{filename.removesuffix('.meta.yml')}")
    assert flagged, "No non-redistributable dataset found, so this test checks nothing"
    flagged -= PUBLIC_NON_REDISTRIBUTABLE_DATASETS

    public = set()
    for step, dependencies in load_dag().items():
        scheme, _, path = step.partition("://")
        if scheme not in ("data", "data-private") or path.partition("/")[2] not in flagged:
            continue
        for uri in {step, *dependencies}:
            # The raw tables count too, also when the meadow step has another name.
            if uri == f"data://{path}" or uri.startswith(("snapshot://", "data://meadow/")):
                public.add(uri)
            # The DAG prefix doesn't decide which bucket a snapshot is uploaded to, its .dvc does.
            elif uri.startswith("snapshot-private://") and Snapshot(uri.partition("://")[2]).metadata.is_public:
                public.add(uri)

    assert not public, (
        "These steps belong to datasets with `non_redistributable: true`, but are public. Make them private (see "
        f"docs/guides/private-import.md) or drop the flag: {sorted(public)}"
    )


def test_sub_dag_import():
    # Ensure that sub-dag is imported from separate file
    assert any(["sub_dag_step" in step for step in load_dag("tests/data/dag.yml")]), "sub-dag steps not found"


@patch("etl.config.STRICT_AFTER", "2023-06-01")
def test_detect_strictness():
    for channel in ["meadow", "open_numbers"]:
        # lax channel with date after STRICT_AFTER
        step = DataStep(f"{channel}/_/2023-06-01/_", [])
        assert not _detect_strictness_level(step, config.STRICT_AFTER)

    channels = ["garden", "grapher"]
    for channel in channels:
        # strict channel with date before STRICT_AFTER
        step = DataStep(f"{channel}/_/2023-05-30/_", [])
        assert not _detect_strictness_level(step, config.STRICT_AFTER)

        # strict channel with date after STRICT_AFTER
        step = DataStep(f"{channel}/_/2023-06-01/_", [])
        assert _detect_strictness_level(step, config.STRICT_AFTER)

        # lax channel using "latest"
        # TODO: make this strict once the data passes
        step = DataStep(f"{channel}/_/latest/_", [])
        assert not _detect_strictness_level(step, config.STRICT_AFTER)


def get_all_steps(filename: str | Path = paths.DEFAULT_DAG_FILE) -> list[Step]:
    dag = load_dag(filename)

    # add grapher steps
    dag.update(_grapher_steps(dag, private=True))

    steps = compile_steps(dag, dag)
    return steps


def test_get_exact_matches():
    dag = load_dag("tests/data/dag.yml")

    # Try all possible combinations of "exact_match" and "only" arguments, when passing the full step uri as arguments.
    subdag = filter_to_subgraph(dag, includes=["data://test/step_1"], exact_match=True, only=True)
    assert [s.path for s in compile_steps(dag, subdag)] == ["test/step_1"]

    subdag = filter_to_subgraph(dag, includes=["data://test/step_1"], exact_match=True, only=False)
    assert [s.path for s in compile_steps(dag, subdag)] == ["test/step_0", "test/step_1"]

    subdag = filter_to_subgraph(dag, includes=["data://test/step_1"], exact_match=False, only=True)
    assert [s.path for s in compile_steps(dag, subdag)] == ["test/step_1"]

    subdag = filter_to_subgraph(dag, includes=["data://test/step_1"], exact_match=False, only=False)
    assert [s.path for s in compile_steps(dag, subdag)] == ["test/step_0", "test/step_1"]

    # Try all possible combinations of "exact_match" and "only" arguments, when passing a substring of the step uri.
    subdag = filter_to_subgraph(dag, includes=["step_1"], exact_match=True, only=True)
    assert [s.path for s in compile_steps(dag, subdag)] == []

    subdag = filter_to_subgraph(dag, includes=["step_1"], exact_match=True, only=False)
    assert [s.path for s in compile_steps(dag, subdag)] == []

    subdag = filter_to_subgraph(dag, includes=["step_1"], exact_match=False, only=True)
    assert [s.path for s in compile_steps(dag, subdag)] == ["test/step_1"]

    subdag = filter_to_subgraph(dag, includes=["step_1"], exact_match=False, only=False)
    assert [s.path for s in compile_steps(dag, subdag)] == ["test/step_0", "test/step_1"]
