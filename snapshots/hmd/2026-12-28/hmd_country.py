"""Download the data manually (you need to be logged in to mortality.org):

- Go to https://www.mortality.org/Data/ZippedDataFiles
- In the "By country" section, click on "All HMD countries".

Then run: etls hmd/<version>/hmd_country --path-to-file <path to the downloaded zip>
"""

from etl.helpers import PathFinder

paths = PathFinder(__file__)


def run(upload: bool = True, path_to_file: str | None = None) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
        path_to_file: Path to local data file.
    """
    # Init Snapshot object.
    snap = paths.init_snapshot()

    # Save snapshot from local file.
    snap.create_snapshot(filename=path_to_file, upload=upload)
