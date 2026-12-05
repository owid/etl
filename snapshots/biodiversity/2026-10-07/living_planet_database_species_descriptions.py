"""Script to create a snapshot of the species descriptions shown in the wildlife population explorer.

The file is not published by a producer: it was prepared by Our World in Data from the lead sections of English
Wikipedia articles, with species matched to articles by scientific name and unclear matches reviewed by hand. It maps
each scientific name to `[description, Wikipedia article title]`.

NOTE: When a new version of the file is ready, run:

    etls biodiversity/<version>/living_planet_database_species_descriptions --path-to-file living-planet-database.descriptions.json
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
