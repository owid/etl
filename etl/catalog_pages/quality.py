"""Which opted-in datasets may have a public dataset page."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable

from owid.catalog.core.datasets import CHANNEL
from owid.catalog.core.meta import DatasetMeta

# Files at the root of the catalog bucket, which a namespace (the first segment of a page's short key) must not
# shadow.
RESERVED_ROOT_NAMES = {"dataset_pages.json"}


def is_reserved_namespace(namespace: str) -> bool:
    """Return True if ``namespace`` would collide with a catalog channel (``garden``, ``meadow``, ...) or a root file."""
    return namespace in set(CHANNEL.__args__) or namespace in RESERVED_ROOT_NAMES


def page_blockers(*, namespace: str, dataset_meta: DatasetMeta) -> list[str]:
    """Why the dataset must not have a public page: it must be public, redistributable, and at a free short key.

    The page renders whatever metadata the dataset has, so incomplete metadata blocks nothing.
    """
    blockers = []
    if not dataset_meta.is_public:
        blockers.append("private_dataset")
    if dataset_meta.non_redistributable:
        blockers.append("non_redistributable")
    if is_reserved_namespace(namespace):
        blockers.append("reserved_namespace")
    return blockers


def find_duplicate_short_key_paths(entries: Iterable[tuple[str, str, str]]) -> set[str]:
    """Return catalog_paths whose ``<namespace>/<dataset>`` short key is shared by another entry.

    ``entries`` is an iterable of ``(catalog_path, namespace, dataset)`` tuples, one per
    candidate dataset in the current build. This is a batch-level check: a single
    dataset can't tell it collides with another without seeing the whole set.
    """
    entries = list(entries)
    counts = Counter(f"{namespace}/{dataset}" for _, namespace, dataset in entries)
    return {catalog_path for (catalog_path, namespace, dataset) in entries if counts[f"{namespace}/{dataset}"] > 1}
