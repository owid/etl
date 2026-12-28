"""Script to create a snapshot of the map offsets for Living Planet Database populations that share a position.

The file is not published by a producer: owid-grapher generates it from the wildlife population explorer's published
metadata file. It is a JSON object with three equal-length integer arrays, `{"ids": [...], "east": [...], "north":
[...]}`: population IDs in ascending order, and each population's offset east and north of its recorded position, in
units of 100 m. Only populations that share a position with another are listed. It is derived from the populations'
coordinates, so it is private, like the database itself.

NOTE: Regenerate the file whenever the populations or their coordinates change (the bespoke step warns when it is out
of date). In owid-grapher, in `bespoke/projects/living-planet-index`, run

    yarn buildStackOffsets <URL of living-planet-database.metadata.json> living-planet-database.stack-offsets.json

then

    etls biodiversity/<version>/living_planet_database_stack_offsets --path-to-file living-planet-database.stack-offsets.json
"""

from etl.helpers import PathFinder

paths = PathFinder(__file__)


def run(upload: bool = True, path_to_file: str | None = None) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
        path_to_file: Path to local data file.
    """
    snap = paths.init_snapshot()
    snap.create_snapshot(filename=path_to_file, upload=upload)
