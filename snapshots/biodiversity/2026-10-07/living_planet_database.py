"""Script to create a snapshot of the Living Planet Database.

NOTE: The file has no direct download link. Download it from https://www.livingplanetindex.org/data_portal
(after filling in the form and accepting the data use policy), unzip it, and run:

    etls biodiversity/<version>/living_planet_database --path-to-file LPD_<release>_public.csv

The CSV is cp1252-encoded and uses "NULL" for missing values; it is stored as downloaded.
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
