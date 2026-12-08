"""Script to create a snapshot of dataset.

OSV publishes all its npm records as one ~220 MB zip (one JSON file per record). This script keeps the
malicious-package reports (IDs starting with "MAL-"), one row per report, with the fields the garden step needs.
"""

import json
import tempfile
import zipfile
from pathlib import Path

import pandas as pd
import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# All OSV records for the npm ecosystem.
URL_DOWNLOAD = "https://osv-vulnerabilities.storage.googleapis.com/npm/all.zip"


def run(upload: bool = True) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
    """
    # Init Snapshot object
    snap = paths.init_snapshot()

    with tempfile.TemporaryDirectory() as tmp:
        # Download all npm records.
        path_zip = Path(tmp) / "all.zip"
        with requests.get(URL_DOWNLOAD, stream=True, timeout=600) as response:
            response.raise_for_status()
            with open(path_zip, "wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)

        # Keep the malicious-package reports.
        records = []
        with zipfile.ZipFile(path_zip) as z:
            for name in z.namelist():
                if not name.startswith("MAL-"):
                    continue
                record = json.loads(z.read(name))
                origins = (record.get("database_specific") or {}).get("malicious-packages-origins") or []
                records.append(
                    {
                        "id": record["id"],
                        "package": ";".join(sorted({a["package"]["name"] for a in record.get("affected", [])})),
                        "published": record.get("published"),
                        "modified": record.get("modified"),
                        "withdrawn": record.get("withdrawn"),
                        "sources": ";".join(sorted({o["source"] for o in origins if o.get("source")})),
                        # When GitHub's malware advisory on the package was added to the database (if there is one).
                        "github_import_time": min(
                            (
                                o["import_time"]
                                for o in origins
                                if o.get("source") == "ghsa-malware" and o.get("import_time")
                            ),
                            default=None,
                        ),
                    }
                )

    # Sanity check: there were over 225,000 reports in December 2026, and reports are not deleted.
    assert len(records) > 225_000, f"Unexpectedly few malicious npm reports: {len(records)}."
    df = pd.DataFrame(records).sort_values("id").reset_index(drop=True)

    # Save snapshot.
    snap.create_snapshot(data=df, upload=upload)
