"""Script to create a snapshot of the species' Red List categories shown in the wildlife population explorer.

The file is not published by a producer: it was prepared by Our World in Data from the conservation status in the
taxobox of each species' English Wikipedia article, or from its Wikidata item (P141) where the taxobox has none. It is
a list of records with `species`, `category` (an IUCN 3.1 code such as `VU`), `assessment_year`, `source` and
`wikipedia_title`.

NOTE: When a new version of the file is ready, run:

    etls biodiversity/<version>/living_planet_database_species_status --path-to-file species-status.json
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
