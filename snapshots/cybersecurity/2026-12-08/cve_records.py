"""Script to create a snapshot of dataset.

The CVE Program publishes the full CVE List as a ~700 MB zip (one JSON file per record) attached to the latest
release of the cvelistV5 GitHub repository. Rather than storing that archive, this script keeps the metadata block of
every record (one row per CVE ID), which is all the garden step needs and is still record-level data.
"""

import json
import tempfile
import zipfile
from pathlib import Path

import pandas as pd
import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# Fields of each record's metadata block to keep, as named in the CVE JSON 5 format.
FIELDS = ["cveId", "state", "assignerShortName", "dateReserved", "datePublished", "dateRejected", "dateUpdated"]

# Latest release of the CVE List repository; its assets include the full archive of records.
URL_RELEASE = "https://api.github.com/repos/CVEProject/cvelistV5/releases/latest"


def run(upload: bool = True) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
    """
    # Init Snapshot object
    snap = paths.init_snapshot()

    # Find the full archive among the assets of the latest release.
    release = requests.get(URL_RELEASE, timeout=60).json()
    assets = [asset for asset in release["assets"] if "all_CVEs" in asset["name"]]
    assert len(assets) == 1, f"Expected one 'all_CVEs' asset in release {release['tag_name']}, found {len(assets)}."

    with tempfile.TemporaryDirectory() as tmp:
        # Download the archive (a zip that contains another zip with one JSON file per record).
        path_zip = Path(tmp) / "cves.zip"
        with requests.get(assets[0]["browser_download_url"], stream=True, timeout=600) as response:
            response.raise_for_status()
            with open(path_zip, "wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)

        # Keep the metadata block of each record.
        records = []
        with zipfile.ZipFile(path_zip) as outer:
            with zipfile.ZipFile(outer.open("cves.zip")) as inner:
                for name in inner.namelist():
                    if not (name.endswith(".json") and "/CVE-" in name):
                        continue
                    metadata = json.loads(inner.read(name))["cveMetadata"]
                    # Keep the record's metadata fields under the source's own names.
                    records.append({field: metadata.get(field) for field in FIELDS})

    # Sanity check: the list held over 440,000 records in December 2026, and records are never deleted.
    assert len(records) > 440_000, f"Unexpectedly few CVE records: {len(records)}."
    df = pd.DataFrame(records).sort_values("cveId").reset_index(drop=True)

    # Save snapshot.
    snap.create_snapshot(data=df, upload=upload)
