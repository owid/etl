from owid.catalog.core.meta import DatasetMeta

from etl.catalog_pages.quality import find_duplicate_short_key_paths, is_reserved_namespace, page_blockers


def _dataset_meta(**overrides: object) -> DatasetMeta:
    fields: dict[str, object] = dict(
        channel="garden",
        namespace="example",
        version="2025-01-01",
        short_name="example_dataset",
    )
    fields.update(overrides)
    return DatasetMeta(**fields)  # type: ignore[arg-type]


def test_is_reserved_namespace_matches_channel_names() -> None:
    assert is_reserved_namespace("garden")
    assert is_reserved_namespace("snapshot")
    assert is_reserved_namespace("open_numbers")
    assert not is_reserved_namespace("emissions")


def test_is_reserved_namespace_matches_root_level_files() -> None:
    assert is_reserved_namespace("dataset_pages.json")


def test_page_blockers_allow_a_public_redistributable_dataset_with_no_other_metadata() -> None:
    # The page renders whatever metadata exists: a missing title or description blocks nothing.
    assert page_blockers(namespace="example", dataset_meta=_dataset_meta()) == []


def test_page_blockers_name_every_reason() -> None:
    meta = _dataset_meta(is_public=False, non_redistributable=True)

    assert page_blockers(namespace="garden", dataset_meta=meta) == [
        "private_dataset",
        "non_redistributable",
        "reserved_namespace",
    ]


def test_find_duplicate_short_key_paths_flags_shared_namespace_dataset_pairs() -> None:
    entries = [
        ("garden/emissions/2025-01-01/owid_co2", "emissions", "owid_co2"),
        ("open_numbers/emissions/2025-01-01/owid_co2", "emissions", "owid_co2"),
        ("garden/wb/2026-03-24/world_bank_pip", "wb", "world_bank_pip"),
    ]

    duplicates = find_duplicate_short_key_paths(entries)

    assert duplicates == {"garden/emissions/2025-01-01/owid_co2", "open_numbers/emissions/2025-01-01/owid_co2"}


def test_find_duplicate_short_key_paths_empty_when_all_unique() -> None:
    entries = [
        ("garden/emissions/2025-01-01/owid_co2", "emissions", "owid_co2"),
        ("garden/wb/2026-03-24/world_bank_pip", "wb", "world_bank_pip"),
    ]

    assert find_duplicate_short_key_paths(entries) == set()
