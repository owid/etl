"""Script to create a snapshot of the species photos shown in the wildlife population explorer.

The file is not published by a producer: it was prepared by Our World in Data, which chose and reviewed one photo per
species from iNaturalist and Wikimedia Commons. It is a list of records with `species`, `source`, `image_id`,
`author`, `license` and `commons_file`. It says which photo each species uses and how to credit it; the photos
themselves are uploaded separately, to `owid-public/bespoke/living-planet-database/images/<image_id>.webp`.

NOTE: When a new version of the file is ready, run:

    etls biodiversity/<version>/living_planet_database_species_images --path-to-file species-images.json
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
