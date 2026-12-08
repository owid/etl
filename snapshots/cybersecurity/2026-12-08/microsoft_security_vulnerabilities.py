"""Script to create a snapshot of dataset.

The Security Update Guide has no bulk download, but its public API returns every entry, 1,000 at a time.
"""

import pandas as pd
import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# API behind the Security Update Guide's vulnerability list.
URL_API = "https://api.msrc.microsoft.com/sug/v2.0/en-US/vulnerability"

# Fields to keep from each entry (long HTML descriptions, FAQs and per-product details are left out).
FIELDS = [
    "cveNumber",
    "cveTitle",
    "releaseDate",
    "releaseNumber",
    "latestRevisionDate",
    "vulnType",
    "issuingCna",
    "isMariner",
    "tag",
    "severity",
    "impact",
    "baseScore",
    "publiclyDisclosed",
    "exploited",
    "customerActionRequired",
]


def run(upload: bool = True) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
    """
    # Init Snapshot object
    snap = paths.init_snapshot()

    # Page through the API, following its links to the next page.
    response = requests.get(URL_API, params={"$top": "1000", "$count": "true"}, timeout=120)
    response.raise_for_status()
    page = response.json()
    n_expected = page["@odata.count"]
    records = []
    while True:
        records += [{field: entry.get(field) for field in FIELDS} for entry in page["value"]]
        if "@odata.nextLink" not in page:
            break
        response = requests.get(page["@odata.nextLink"], timeout=120)
        response.raise_for_status()
        page = response.json()

    # Sanity check: every entry the API counted was downloaded.
    assert len(records) == n_expected, f"Downloaded {len(records)} entries, but the API reports {n_expected}."
    df = pd.DataFrame(records).sort_values(["releaseDate", "cveNumber"]).reset_index(drop=True)

    # Save snapshot.
    snap.create_snapshot(data=df, upload=upload)
