"""Script to create a snapshot of the cleaned Living Planet Database populations.

The file is not published by the producer: it was prepared by Our World in Data from the public Living Planet
Database (see `living_planet_database.py`). It holds the populations included in the 2026 Living Planet Report,
with cleaned units and locations, in the explorer's compact JSON layout (`fields`, `dicts`, `rows`), plus a
`measures` block describing each type of measure.

NOTE: When a new version of the file is shared, run:

    etls biodiversity/<version>/living_planet_database_cleaned --path-to-file populations_lpr2026.json

The data use policy forbids republishing the data, so this snapshot is private (is_public: false).
"""

from etl.helpers import PathFinder

paths = PathFinder(__file__)


def run(upload: bool = True, path_to_file: str | None = None) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
        path_to_file: Path to local data file.
    """
    # Init Snapshot object
    snap = paths.init_snapshot()

    # Save snapshot from local file.
    snap.create_snapshot(filename=path_to_file, upload=upload)
