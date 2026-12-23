"""Build the local page files (data, codebook, README, manifest) of OWID catalog datasets."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
import yaml
from owid.catalog.api.legacy import CHANNEL, LocalCatalog
from owid.catalog.core.datasets import Dataset
from owid.catalog.core.docs import ordered_table_names
from owid.catalog.core.meta import VariableMeta
from structlog import get_logger

from etl.catalog_pages.links import load_indicator_links
from etl.catalog_pages.pages import DEFAULT_BASE_URL, dataset_topics, page_build_checksum, write_page_files
from etl.catalog_pages.quality import find_duplicate_short_key_paths, page_blockers
from etl.dag_helpers import graph_nodes, load_dag
from etl.paths import DATA_DIR

log = get_logger()

# One object per dataset with a page, for the grapher bake to link to them: its namespace, short name and version.
DATASET_PAGES_FILENAME = "dataset_pages.json"


@dataclass(frozen=True)
class LatestDatasetPath:
    """One resolved ``<namespace>/<dataset>`` entry: its full catalog path, and version.

    ``catalog_path`` is the dated catalog-folder path (e.g. ``garden/emissions/2025-12-04/owid_co2``).
    ``short_key`` is the stable, version-agnostic public page key (e.g. ``emissions/owid_co2``).
    """

    catalog_path: str
    namespace: str
    dataset: str
    version: str

    @property
    def short_key(self) -> str:
        return f"{self.namespace}/{self.dataset}"

    @property
    def channel(self) -> str:
        return self.catalog_path.split("/", 1)[0]


@dataclass
class PageBuildResult:
    """What a build produced, and which published pages must go."""

    # Datasets that have a page (data, codebook, README, manifest), and the keys of the files written this time.
    pages: list[str] = field(default_factory=list)
    page_entries: list[LatestDatasetPath] = field(default_factory=list)
    page_keys: list[str] = field(default_factory=list)
    # Pages whose build checksum matches the published one: nothing was written for them, and their files stay.
    pages_unchanged: list[str] = field(default_factory=list)
    # Datasets that were page-eligible but whose files could not be written; keep their published page.
    page_failures: dict[str, str] = field(default_factory=dict)
    # What is wrong in the links file of a page (see links.py), which doesn't stop the page.
    link_problems: dict[str, list[str]] = field(default_factory=dict)
    # Opted-in datasets that must not have a page (private, non-redistributable, reserved namespace), with why.
    skipped: dict[str, list[str]] = field(default_factory=dict)
    skipped_entries: list[LatestDatasetPath] = field(default_factory=list)
    # Datasets whose step left the DAG with no replacement: a prior publish may have left their page.
    archived_entries: list[LatestDatasetPath] = field(default_factory=list)
    # The short keys of every opted-in dataset of the build, also those whose page failed: no cleanup deletes them.
    owned_short_keys: set[str] = field(default_factory=set)


def build_catalog_page_artifacts(
    *,
    output_dir: Path,
    catalog_dir: Path = DATA_DIR,
    channel: CHANNEL | tuple[CHANNEL, ...] = "garden",
    base_url: str = DEFAULT_BASE_URL,
    dry_run: bool = False,
    only: set[str] | None = None,
    restrict_to: set[str] | None = None,
    active_steps: set[str] | None = None,
    published_build_checksum: Callable[[str], str | None] | None = None,
    steps_dir: Path | None = None,
) -> PageBuildResult:
    """Generate the page files of every opted-in dataset, plus the dataset page list, locally.

    The datasets are read from ``catalog_dir``, and the files are written into ``output_dir``, laid out as they
    are published: a stable, version-agnostic short-key tree (``output_dir / "<namespace>" / "<dataset>" / ...``),
    so the public page URL doesn't change every time the dataset gets a new version. ``published_build_checksum``
    returns the build checksum recorded in a page's published manifest, given its short key; a page whose
    checksum is unchanged is not rebuilt. Each page has
    per table its CSV, parquet, workbook, codebook and sources, plus ``readme.md`` and ``manifest.json`` (see
    :mod:`etl.catalog_pages.pages`). When ``only`` is given, restrict generation to
    datasets whose ``"<namespace>/<dataset>"`` is in the set (version-agnostic allowlist);
    otherwise only datasets that opt in via ``DatasetMeta.dataset_page`` are considered.

    ``channel`` is one channel or several. A garden step and a grapher step can both have a page, but two steps at
    the same ``<namespace>/<dataset>`` cannot both opt in: they would claim the same page, so that raises an error.
    ``restrict_to`` keeps only the opted-in datasets whose ``"<namespace>/<dataset>"`` is in the set (unlike ``only``, it does
    not override the opt-in).

    ``active_steps`` overrides the set of active DAG step URIs used to exclude stale,
    archived on-disk builds (see :func:`latest_dataset_paths`). Defaults to the real DAG;
    tests should pass an explicit set instead of relying on ``dag/*.yml``. ``steps_dir`` is the folder of the
    data steps, where the links file of a step is read from.
    """
    channels: tuple[CHANNEL, ...] = (channel,) if isinstance(channel, str) else tuple(channel)
    if active_steps is None:
        active_steps = graph_nodes(load_dag())
    catalog = LocalCatalog(catalog_dir, channels=channels)
    latest_paths: list[LatestDatasetPath] = []
    for one_channel in channels:
        # The allowlist overrides the opt-in for garden datasets only; other channels are just narrowed by it.
        entries = latest_dataset_paths(
            catalog.frame,
            channel=one_channel,
            only=only if one_channel == "garden" else None,
            active_steps=active_steps,
        )
        if one_channel != "garden" and only is not None:
            entries = [entry for entry in entries if entry.short_key in only]
        latest_paths.extend(entries)
    result = PageBuildResult()

    # Every on-disk build whose step isn't in the active DAG is excluded from `latest_paths` above. A dataset whose
    # step left the DAG with no replacement would otherwise keep its published page forever, since nothing would
    # ever schedule its deletion again.
    # Only garden builds are cleaned up this way: the page of an archived grapher step is removed by hand.
    if "garden" in channels:
        result.archived_entries = find_archived_dataset_entries(
            catalog.frame, channel="garden", only=only, active_steps=active_steps
        )

    # Without an explicit allowlist, only datasets that opt in via `dataset: dataset_page: true`
    # in their metadata are considered.
    # Unflagged datasets are invisible to this build: not built, not reported, and any
    # previously published artifacts are left untouched.
    candidates: list[tuple[LatestDatasetPath, Dataset]] = []
    for entry in latest_paths:
        ds = Dataset(catalog_dir / entry.catalog_path)
        opted_in = bool(ds.metadata.dataset_page) or (entry.channel == "garden" and only is not None)
        if opted_in and (restrict_to is None or entry.short_key in restrict_to):
            candidates.append((entry, ds))

    # Two steps at the same `<namespace>/<dataset>` (a garden step and its grapher step) would claim the same page.
    duplicate_catalog_paths = find_duplicate_short_key_paths(
        (entry.catalog_path, entry.namespace, entry.dataset) for entry, _ in candidates
    )
    if duplicate_catalog_paths:
        raise ValueError(
            f"These steps opt in to a dataset page at the same <namespace>/<dataset>: {sorted(duplicate_catalog_paths)}. "
            "Only one of them can set `dataset: dataset_page: true`."
        )
    result.owned_short_keys = {entry.short_key for entry, _ in candidates}

    for entry, ds in candidates:
        catalog_path = entry.catalog_path
        blockers = page_blockers(namespace=entry.namespace, dataset_meta=ds.metadata)
        if blockers:
            # The dataset must not be served at all: the publish step removes every page file from R2.
            log.warning("catalog_pages.page_blocked", dataset=catalog_path, reasons=blockers)
            result.skipped[catalog_path] = blockers
            result.skipped_entries.append(entry)
            continue

        table_variables = load_table_variables(ds)
        # Extra links from the indicators of the page to grapher indicators. What is wrong in the links file is
        # logged; a file that cannot be read at all keeps the published page as it is.
        try:
            indicator_links, link_problems = load_indicator_links(
                catalog_path,
                {table: list(variables) for table, variables in table_variables.items()},
                active_steps,
                steps_dir,
                catalog_dir,
            )
        except (ValueError, yaml.YAMLError) as error:
            log.error("catalog_pages.indicator_links_invalid", dataset=catalog_path, error=str(error))
            result.page_failures[catalog_path] = str(error)
            continue
        if link_problems:
            result.link_problems[catalog_path] = link_problems
        for problem in link_problems:
            log.warning("catalog_pages.indicator_links_problem", dataset=catalog_path, problem=problem)

        if not dry_run:
            build_checksum = page_build_checksum(ds, short_key=entry.short_key, base_url=base_url)
            if published_build_checksum and published_build_checksum(entry.short_key) == build_checksum:
                result.pages_unchanged.append(catalog_path)
            else:
                try:
                    page_files = write_page_files(
                        ds,
                        output_dir=output_dir,
                        catalog_path=catalog_path,
                        short_key=entry.short_key,
                        version=entry.version,
                        base_url=base_url,
                        topics=dataset_topics(table_variables),
                        build_checksum=build_checksum,
                        indicator_links=indicator_links,
                    )
                except Exception as error:  # noqa: BLE001 - one broken dataset must not stop the whole publish.
                    log.error("catalog_pages.page_failed", dataset=catalog_path, error=str(error))
                    result.page_failures[catalog_path] = str(error)
                    continue
                result.page_keys.extend(page_files.keys)
        result.pages.append(catalog_path)
        result.page_entries.append(entry)

    if not dry_run:
        output_dir.mkdir(parents=True, exist_ok=True)
        dataset_pages = [
            {"namespace": entry.namespace, "short_name": entry.dataset, "version": entry.version}
            for entry in sorted(result.page_entries, key=lambda entry: entry.short_key)
        ]
        (output_dir / DATASET_PAGES_FILENAME).write_text(json.dumps(dataset_pages, indent=2) + "\n")

    return result


def latest_dataset_paths(
    frame: pd.DataFrame,
    *,
    channel: CHANNEL = "garden",
    only: set[str] | None = None,
    active_steps: set[str] | None = None,
) -> list[LatestDatasetPath]:
    """Return latest public dataset entries for a catalog channel.

    Private datasets are always excluded (``is_public == True`` filter). Datasets whose step
    is no longer in the active DAG are also excluded — otherwise a stale on-disk build left
    over from before a dataset was re-versioned (e.g. an archived ``.../latest/...`` step
    superseded by a dated version) can outrank the real latest version, since ``"latest"``
    sorts after any ``YYYY-MM-DD`` version string. ``active_steps`` defaults to the real DAG
    (``graph_nodes(load_dag())``, matching keys and dependency values alike — a step can be
    active purely as someone else's dependency without its own top-level DAG entry); pass an
    explicit set to override it (e.g. in tests). When ``only`` is
    provided, the result is further restricted to datasets whose ``"<namespace>/<dataset>"``
    is in the set. Matching is version-agnostic so it survives data re-versioning. Allowlist
    entries that match no dataset are logged as a warning (typo / renamed dataset).
    """
    # A dataset made private after its page was published drops out here, so nothing deletes that page: it is
    # removed by hand (see docs/guides/private-import.md), which is rare enough not to automate.
    df = frame.loc[(frame["channel"] == channel) & (frame["is_public"] == True)].copy()  # noqa: E712
    if df.empty:
        if only:
            for dataset_key in sorted(only):
                log.warning("catalog_pages.allowlist_entry_unmatched", dataset=dataset_key, channel=channel)
        return []
    if active_steps is None:
        active_steps = graph_nodes(load_dag())
    df["step"] = (
        "data://" + df["channel"] + "/" + df["namespace"] + "/" + df["version"].astype(str) + "/" + df["dataset"]
    )
    df = df[df["step"].isin(active_steps)]
    if df.empty:
        if only:
            for dataset_key in sorted(only):
                log.warning("catalog_pages.allowlist_entry_unmatched", dataset=dataset_key, channel=channel)
        return []
    df["dataset_path"] = df["path"].map(lambda p: str(p).rsplit("/", 1)[0])
    df = df.sort_values("version")
    latest = df.drop_duplicates(["channel", "namespace", "dataset"], keep="last")

    if only is not None:
        latest = latest.copy()
        latest["dataset_key"] = latest["namespace"].astype(str).str.cat(latest["dataset"].astype(str), sep="/")
        for dataset_key in sorted(only - set(latest["dataset_key"])):
            log.warning("catalog_pages.allowlist_entry_unmatched", dataset=dataset_key, channel=channel)
        latest = latest[latest["dataset_key"].isin(only)]

    entries = [
        LatestDatasetPath(
            catalog_path=str(row.dataset_path),
            namespace=str(row.namespace),
            dataset=str(row.dataset),
            version=str(row.version),
        )
        for row in latest.itertuples()
    ]
    return sorted(entries, key=lambda entry: entry.catalog_path)


def find_archived_dataset_entries(
    frame: pd.DataFrame,
    *,
    channel: CHANNEL = "garden",
    only: set[str] | None = None,
    active_steps: set[str] | None = None,
) -> list[LatestDatasetPath]:
    """Return the on-disk builds of every ``<namespace>/<dataset>`` that has no step in the active DAG.

    Such a dataset was removed outright, with no replacement, and a prior publish may have left its page at its
    stable short key. A dataset that still has an active version is not returned: its short key belongs to that
    version. Respects ``only``/``active_steps`` the same way :func:`latest_dataset_paths` does.
    """
    df = frame.loc[(frame["channel"] == channel) & (frame["is_public"] == True)].copy()  # noqa: E712
    if df.empty:
        return []
    if active_steps is None:
        active_steps = graph_nodes(load_dag())
    df["step"] = (
        "data://" + df["channel"] + "/" + df["namespace"] + "/" + df["version"].astype(str) + "/" + df["dataset"]
    )
    df["dataset_key"] = df["namespace"].astype(str).str.cat(df["dataset"].astype(str), sep="/")
    if only is not None:
        df = df[df["dataset_key"].isin(only)]
    active_keys = set(df.loc[df["step"].isin(active_steps), "dataset_key"])
    archived = df[~df["dataset_key"].isin(active_keys)].copy()
    if archived.empty:
        return []
    archived["dataset_path"] = archived["path"].map(lambda p: str(p).rsplit("/", 1)[0])
    # `frame` has one row per table, but `dataset_path` strips the table name: dedupe so a multi-table dataset
    # yields one entry.
    archived = archived.drop_duplicates(["channel", "namespace", "version", "dataset"])
    entries = [
        LatestDatasetPath(
            catalog_path=str(row.dataset_path),
            namespace=str(row.namespace),
            dataset=str(row.dataset),
            version=str(row.version),
        )
        for row in archived.itertuples()
    ]
    return sorted(entries, key=lambda entry: entry.catalog_path)


def load_table_variables(ds: Dataset) -> dict[str, dict[str, VariableMeta]]:
    """Each table's variables, read from its metadata file, main table first (the order of the manifest)."""
    order = {name: index for index, name in enumerate(ordered_table_names(ds))}
    tables: dict[str, dict[str, VariableMeta]] = {}
    for meta_path in sorted(ds._metadata_files, key=lambda path: order.get(Path(path).name.split(".")[0], len(order))):
        data = json.loads(Path(meta_path).read_text())
        if not data.get("short_name"):
            continue
        tables[data["short_name"]] = {
            name: VariableMeta.from_dict(meta) for name, meta in data.get("fields", {}).items()
        }
    return tables
