"""Put the published build of a dataset in the local catalog, replacing whatever build is there.

    .venv/bin/python .claude/skills/fact-check-dataset/scripts/published_dataset.py grapher/<ns>/<version>/<short_name>

It downloads the dataset's folder from the catalog's bucket. `PREFER_DOWNLOAD=1 etlr` isn't enough for a comparison with
what readers see: it downloads only when the local step's checksum equals the published one, and otherwise rebuilds
the dataset and succeeds without saying so. This works for an old version that already left the DAG too.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

# The data in the format the catalog reads by default, its metadata, and the index.
WANTED = [".feather", ".meta.json", "index.json"]


def fetch(path: str, data_dir: Path | None = None) -> Path:
    """Download `<channel>/<ns>/<version>/<short_name>` as published and return its folder; a SystemExit when the
    catalog doesn't have it or a file can't be downloaded, so a comparison never runs against something else. The build
    on disk is replaced only by a complete download."""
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
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target.parent, prefix=".published-") as folder:
            fresh = Path(folder) / target.name
            download(f"s3://{bucket}/{path}/", fresh, client, WANTED)
            if not (fresh / "index.json").exists():
                download(f"s3://{config.R2_BUCKET}/{path}/", fresh, client, [".meta.json", "index.json"])
            needed = [fresh / "index.json", *(f.with_suffix(".meta.json") for f in fresh.glob("*.feather"))]
            if absent := sorted(f.name for f in needed if not f.exists()):
                sys.exit(f"The published {path} has no {', '.join(absent)}; the build on disk wasn't touched.")
            if target.exists():
                shutil.rmtree(target)
            fresh.rename(target)
        return target
    sys.exit(f"{path} isn't in the published catalog.")


def download(root: str, folder: Path, client, include: list[str]) -> None:
    """Download the files of a bucket's folder, with a SystemExit when one is missing afterwards:
    `download_s3_folder` doesn't raise when a file fails."""
    from owid.catalog import s3_utils

    wanted = {Path(f).name for f in s3_utils.list_s3_objects(root, client=client) if any(p in f for p in include)}
    s3_utils.download_s3_folder(root, folder, client=client, include=include)
    if failed := sorted(name for name in wanted if not (folder / name).exists()):
        sys.exit(f"Couldn't download {', '.join(failed)} from {root}; try again.")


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
            download(root, Path(folder), client, [".meta.json"])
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
