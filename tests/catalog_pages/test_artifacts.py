import json
from pathlib import Path

import pandas as pd
from owid.catalog import Dataset, DatasetMeta, License, Origin, Table, VariableMeta
from owid.catalog.api.legacy import LocalCatalog
from structlog.testing import capture_logs

from etl.catalog_pages.artifacts import build_catalog_page_artifacts


def _step_uri(catalog_path: str) -> str:
    """Convert a catalog dataset path (e.g. 'garden/ns/2025-01-01/short_name') to its DAG step URI."""
    return f"data://{catalog_path}"


def _add_eligible_dataset(
    data_dir: Path,
    *,
    namespace: str,
    dataset: str,
    version: str = "2025-01-01",
    non_redistributable: bool = False,
    dataset_page: bool = True,
) -> str:
    """Create a minimal garden dataset that may have a page, and return its catalog path."""
    dataset_dir = data_dir / "garden" / namespace / version / dataset
    origin = Origin(
        producer="Example Producer",
        title="Original dataset",
        description="Original description",
        citation_full="Example Producer (2025). Original dataset.",
        license=License(name="CC BY 4.0"),
    )
    ds = Dataset.create_empty(
        dataset_dir,
        DatasetMeta(
            channel="garden",
            namespace=namespace,
            version=version,
            short_name=dataset,
            title=f"{dataset} title",
            description=f"{dataset} description",
            non_redistributable=non_redistributable,
            dataset_page=dataset_page,
        ),
    )
    tb = Table(pd.DataFrame({"year": [2020], "value": [1]}), short_name="example_table")
    tb = tb.set_index("year")
    tb.metadata.title = "Example table"
    tb.metadata.description = "Table description"
    tb._fields["value"] = VariableMeta(title="Value", description_short="A measured value.", origins=[origin])
    ds.add(tb)
    ds.save()
    return f"garden/{namespace}/{version}/{dataset}"


def test_build_catalog_page_artifacts_writes_the_page_at_its_short_key_and_the_page_list(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    path = _add_eligible_dataset(data_dir, namespace="example", dataset="example_dataset")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir, catalog_dir=data_dir, channel="garden", active_steps={_step_uri(path)}
    )

    assert result.pages == [path]
    # The page lives at the stable "<namespace>/<dataset>" short key, never inside the dataset's dated folder.
    assert (data_dir / "example" / "example_dataset" / "manifest.json").exists()
    assert "example/example_dataset/manifest.json" in result.page_keys
    assert not (data_dir / path / "manifest.json").exists()
    assert json.loads((data_dir / "dataset_pages.json").read_text()) == [
        {"namespace": "example", "short_name": "example_dataset", "version": "2025-01-01"}
    ]
    # Nothing else is written at the root.
    assert not (data_dir / "sitemap.xml").exists()
    assert not (data_dir / "jsonld_quality_report.json").exists()


def test_build_catalog_page_artifacts_only_allowlist_restricts_the_pages(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    co2_path = _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2")
    energy_path = _add_eligible_dataset(data_dir, namespace="energy_data", dataset="owid_energy")
    population_path = _add_eligible_dataset(data_dir, namespace="demography", dataset="population")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir,
        catalog_dir=data_dir,
        channel="garden",
        only={"emissions/owid_co2"},
        active_steps={_step_uri(p) for p in (co2_path, energy_path, population_path)},
    )

    # Only the allowlisted dataset gets a page; the others are not even assessed.
    assert result.pages == [co2_path]
    assert [entry.short_key for entry in result.page_entries] == ["emissions/owid_co2"]
    assert not (data_dir / "energy_data" / "owid_energy").exists()


def test_build_catalog_page_artifacts_only_is_version_agnostic(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    # Two versions of the same dataset: the allowlist matches on namespace/dataset, latest wins.
    older = _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2", version="2024-01-01")
    newer = _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2", version="2025-12-04")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir,
        catalog_dir=data_dir,
        channel="garden",
        only={"emissions/owid_co2"},
        active_steps={_step_uri(older), _step_uri(newer)},
    )

    assert result.pages == [newer]


def test_build_catalog_page_artifacts_ignores_stale_archived_latest_version(tmp_path: Path) -> None:
    # Regression test: a dataset re-versioned from "latest" to a dated version leaves a stale
    # on-disk "latest" build behind. Since the string "latest" sorts after any YYYY-MM-DD
    # version, naive version-max selection would wrongly pick the stale archived build over
    # the real, active, dated one. Excluding non-active-DAG steps must prevent that.
    data_dir = tmp_path / "data"
    _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2", version="latest")
    current = _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2", version="2025-12-04")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir,
        catalog_dir=data_dir,
        channel="garden",
        # Only the dated version is in the active DAG; "latest" is a stale, archived leftover.
        active_steps={_step_uri(current)},
    )

    assert result.pages == [current]
    # The dataset has an active replacement, which owns its short key: it is not archived.
    assert result.archived_entries == []


def test_build_catalog_page_artifacts_reports_a_dataset_archived_with_no_replacement(tmp_path: Path) -> None:
    # A dataset removed from the DAG with no active replacement has every on-disk version excluded from
    # latest_dataset_paths, so it never becomes a page or a skipped entry either. It is reported as archived, so that
    # the publish step can delete the page a prior publish left at its short key.
    data_dir = tmp_path / "data"
    archived = _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2", version="2024-01-01")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir,
        catalog_dir=data_dir,
        channel="garden",
        # Nothing is active: the dataset has been archived with no replacement.
        active_steps=set(),
    )

    assert result.pages == []
    assert result.skipped == {}
    assert [entry.catalog_path for entry in result.archived_entries] == [archived]


def test_build_catalog_page_artifacts_archived_multi_table_dataset_yields_one_entry(tmp_path: Path) -> None:
    # Regression test: LocalCatalog.frame has one row per table, but dataset_path strips the
    # table name — a multi-table archived dataset must still yield exactly one archived_entries
    # item, not one per table.
    data_dir = tmp_path / "data"
    dataset_dir = data_dir / "garden" / "emissions" / "2024-01-01" / "owid_co2"
    ds = Dataset.create_empty(
        dataset_dir,
        DatasetMeta(channel="garden", namespace="emissions", version="2024-01-01", short_name="owid_co2"),
    )
    for table_name in ("table_one", "table_two"):
        tb = Table(pd.DataFrame({"year": [2020], "value": [1]}), short_name=table_name)
        tb = tb.set_index("year")
        tb.metadata.title = "Example table"
        tb.metadata.description = "Table description"
        ds.add(tb)
    ds.save()
    archived = "garden/emissions/2024-01-01/owid_co2"
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir, catalog_dir=data_dir, channel="garden", active_steps=set()
    )

    assert [entry.catalog_path for entry in result.archived_entries] == [archived]


def test_build_catalog_page_artifacts_only_unmatched_entry_warns_and_builds_nothing(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    co2_path = _add_eligible_dataset(data_dir, namespace="emissions", dataset="owid_co2")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    with capture_logs() as logs:
        result = build_catalog_page_artifacts(
            output_dir=data_dir,
            catalog_dir=data_dir,
            channel="garden",
            only={"wb/does_not_exist"},
            active_steps={_step_uri(co2_path)},
        )

    assert result.pages == []
    assert json.loads((data_dir / "dataset_pages.json").read_text()) == []
    warnings = [entry for entry in logs if entry["event"] == "catalog_pages.allowlist_entry_unmatched"]
    assert [entry["dataset"] for entry in warnings] == ["wb/does_not_exist"]


def test_build_catalog_page_artifacts_excludes_non_redistributable(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    restricted_path = _add_eligible_dataset(data_dir, namespace="wb", dataset="restricted", non_redistributable=True)
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir, catalog_dir=data_dir, channel="garden", active_steps={_step_uri(restricted_path)}
    )

    assert result.pages == []
    assert result.skipped == {restricted_path: ["non_redistributable"]}
    assert not (data_dir / "wb" / "restricted").exists()


def test_build_catalog_page_artifacts_blocks_reserved_namespace(tmp_path: Path) -> None:
    """A namespace that collides with a catalog channel name (e.g. "garden") would shadow a
    root-level catalog_dir entry if used as a short-key first segment, so it's blocked."""
    data_dir = tmp_path / "data"
    path = _add_eligible_dataset(data_dir, namespace="garden", dataset="something")
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    result = build_catalog_page_artifacts(
        output_dir=data_dir, catalog_dir=data_dir, channel="garden", active_steps={_step_uri(path)}
    )

    assert result.pages == []
    assert result.skipped == {path: ["reserved_namespace"]}


def test_build_catalog_page_artifacts_requires_metadata_opt_in_without_allowlist(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _add_eligible_dataset(data_dir, namespace="example", dataset="flagged", dataset_page=True)
    _add_eligible_dataset(data_dir, namespace="example", dataset="unflagged", dataset_page=False)
    LocalCatalog(data_dir, channels=("garden",)).reindex()

    active_steps = {_step_uri("garden/example/2025-01-01/flagged"), _step_uri("garden/example/2025-01-01/unflagged")}
    # Without an allowlist, only the dataset that opts in via metadata is considered; the
    # unflagged one is invisible (no page, but also not reported as skipped).
    result = build_catalog_page_artifacts(
        output_dir=data_dir, catalog_dir=data_dir, channel="garden", active_steps=active_steps
    )
    assert result.pages == ["garden/example/2025-01-01/flagged"]
    assert result.skipped == {}
    assert (data_dir / "example" / "flagged" / "manifest.json").exists()
    assert not (data_dir / "example" / "unflagged").exists()

    # An explicit allowlist overrides the metadata opt-in.
    result = build_catalog_page_artifacts(
        output_dir=data_dir,
        catalog_dir=data_dir,
        channel="garden",
        only={"example/unflagged"},
        active_steps=active_steps,
    )
    assert result.pages == ["garden/example/2025-01-01/unflagged"]
