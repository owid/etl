"""Put the published build of a dataset in the local catalog, replacing whatever build is there.

    .venv/bin/python .claude/skills/fact-check-dataset/scripts/published_dataset.py grapher/<ns>/<version>/<short_name>

It downloads the dataset's folder from the catalog's bucket. `PREFER_DOWNLOAD=1 etlr` isn't enough for a comparison with
what readers see: it downloads only when the local step's checksum equals the published one, and otherwise rebuilds
the dataset and succeeds without saying so. This works for an old version that already left the DAG too.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

# The data in the format the catalog reads by default, its metadata, and the index.
WANTED = [".feather", ".meta.json", "index.json"]


def fetch(path: str, data_dir: Path | None = None) -> Path:
    """Download `<channel>/<ns>/<version>/<short_name>` as published and return its folder; a SystemExit when the
    catalog doesn't have it, so a comparison never runs against something else."""
    from owid.catalog import s3_utils

    from etl import config, paths

    path = path.strip("/")
    target = (data_dir or paths.DATA_DIR) / path
    client = s3_utils.connect_r2_cached()
    # A private dataset keeps its data in the private bucket, and can have its metadata only in the public one.
    for bucket in (config.R2_BUCKET, config.R2_BUCKET_PRIVATE):
        files = s3_utils.list_s3_objects(f"s3://{bucket}/{path}/", client=client)
        if not any(f.endswith(".feather") for f in files):
            continue
        s3_utils.download_s3_folder(f"s3://{bucket}/{path}/", target, client=client, include=WANTED, delete=True)
        if not (target / "index.json").exists():
            public = f"s3://{config.R2_BUCKET}/{path}/"
            s3_utils.download_s3_folder(public, target, client=client, include=[".meta.json", "index.json"])
        return target
    sys.exit(f"{path} isn't in the published catalog.")


def structure(path: str) -> list[dict]:
    """How a published dataset is organized, from its metadata files alone (no data is downloaded): per table its title,
    its dimensions, and its indicators as (short name, title, unit). A SystemExit when the catalog doesn't have it."""
    from owid.catalog import s3_utils

    from etl import config

    path = path.strip("/")
    client = s3_utils.connect_r2_cached()
    for bucket in (config.R2_BUCKET, config.R2_BUCKET_PRIVATE):
        root = f"s3://{bucket}/{path}/"
        if not any(f.endswith(".meta.json") for f in s3_utils.list_s3_objects(root, client=client)):
            continue
        with tempfile.TemporaryDirectory() as folder:
            s3_utils.download_s3_folder(root, Path(folder), client=client, include=[".meta.json"])
            return [table_structure(json.loads(f.read_text())) for f in sorted(Path(folder).glob("*.meta.json"))]
    sys.exit(f"{path} isn't in the published catalog.")


def table_structure(meta: dict) -> dict:
    """One table of `structure`, from its `.meta.json`."""
    keys = meta.get("primary_key") or []
    fields = {name: f or {} for name, f in (meta.get("fields") or {}).items() if name not in keys}
    return {
        "table": meta.get("short_name"),
        "title": meta.get("title") or "",
        "dimensions": keys,
        "indicators": [(name, f.get("title") or "", f.get("unit") or "") for name, f in fields.items()],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("path", help="<channel>/<namespace>/<version>/<short_name>")
    print(f"Fetched the published build into {fetch(parser.parse_args().path)}")


if __name__ == "__main__":
    main()
