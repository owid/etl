"""Snapshot of the UK government greenhouse gas conversion factors.

The producer publishes one edition per year, each on its own page, and the flat file of an edition has the factors of
that year only. This script downloads the flat file of each edition and stores them together in one zip file.
"""

import tempfile
import zipfile
from pathlib import Path

import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# Flat file ("for automatic processing only") of each edition, linked from that edition's page.
# The collection page (url_main in the .dvc file) links to the page of every edition.
# NOTE: At each update, add the flat file of the new edition, and check whether the producer has replaced the file of
# an earlier edition with a corrected one (its page then links to a new file).
URLS = [
    "https://assets.publishing.service.gov.uk/media/6329dcf2e90e073725585d5c/ghg-conversion-factors-2022-flat-format.xls",
    "https://assets.publishing.service.gov.uk/media/649c536906179b00113f74a9/ghg-conversion-factors-2023-flat-file-update.xlsx",
    "https://assets.publishing.service.gov.uk/media/6722567c10b0d582ee8c4953/ghg-conversion-factors-2024-FlatFormat_v1_1.xlsx",
    "https://assets.publishing.service.gov.uk/media/6846b6ea57f3515d9611f0dd/ghg-conversion-factors-2025-flat-format.xlsx",
    "https://assets.publishing.service.gov.uk/media/6a6c9748862aaf18d9c62ac9/ghg-conversion-factors-2026-flat-format-revised.xlsx",
]


def run(upload: bool = True) -> None:
    snap = paths.init_snapshot()

    with tempfile.TemporaryDirectory() as temp_dir:
        zip_path = Path(temp_dir) / "greenhouse_gas_conversion_factors.zip"
        with zipfile.ZipFile(zip_path, "w") as zip_file:
            for url in URLS:
                response = requests.get(url, timeout=60)
                response.raise_for_status()
                # A fixed timestamp keeps the zip file identical as long as the files inside don't change.
                file_info = zipfile.ZipInfo(filename=url.split("/")[-1], date_time=(1980, 1, 1, 0, 0, 0))
                zip_file.writestr(file_info, response.content, compress_type=zipfile.ZIP_DEFLATED)

        snap.create_snapshot(filename=zip_path, upload=upload)
