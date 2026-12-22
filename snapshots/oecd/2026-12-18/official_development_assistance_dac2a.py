"""Script to create a snapshot of dataset.

The snapshot is a zip with the DAC2A table of the OECD's statistics on official development assistance (aid
disbursements to countries and regions), from the OECD's SDMX API:
* data.csv: the series of the measures listed below, for all donors, recipients and years, with codes (no labels). The
  full table is too large for the API.
* structure.xml: structure of the dataflow, with the names of the codes (donors, measures, flow types...).
"""

import re
import tempfile
import time
import zipfile
from datetime import date
from pathlib import Path

import requests
from structlog import get_logger

from etl.helpers import PathFinder

log = get_logger()

paths = PathFinder(__file__)

# NOTE: Until 2026-12-15, this snapshot was the bulk file of the OECD Data Explorer ("dotStat format"). In December
# 2026, the OECD published its new release in the API hours before it refreshed that file, so we moved to the API. The
# API uses the same codes for measures, flow types and sectors as the bulk file, but different labels, and its own codes
# for donors and recipients.
BASE_URL = "https://sdmx.oecd.org/public/rest"
# Publisher of the dataflow: the OECD's Development Co-operation Directorate (DCD), Financing for Sustainable Development
# division (FSD).
AGENCY = "OECD.DCD.FSD"
# Dataflow (dataset) identifier: "<data structure>@<dataflow>".
DATAFLOW_ID = "DSD_DAC2@DF_DAC2A"
# Version of the dataflow: a release of the dataset (its structure and data).
# NOTE: The OECD publishes new versions without notice, and sometimes reloads a version in place with a new release (it
# did so with DAC1 version 1.8 on 2026-12-18). The script warns when a newer version exists: check that it is complete
# (years and donors of the latest year) before moving to it.
DATAFLOW_VERSION = "1.8"
# Measures used by the garden step: ODA, net (206); grants (201); ODA loans, net (218); capital subscriptions, deposits
# (210); recoveries on grants (219); development food aid (213); humanitarian aid (216); technical cooperation (207);
# ODA as a percent of the recipient's GNI (286).
MEASURES = ["206", "201", "218", "210", "219", "213", "216", "207", "286"]
# Data query: one position per dimension of the dataflow, separated by dots (DONOR, RECIPIENT, MEASURE, UNIT_MEASURE,
# PRICE_BASE). An empty position means all codes, and "+" joins several codes.
KEY = f"..{'+'.join(MEASURES)}.."

# The API serves the data in decades, to keep each response small.
FIRST_YEAR = 1950
YEARS_PER_QUERY = 10

TIMEOUT_SECONDS = 600
MAX_ATTEMPTS = 4
WAIT_AFTER_RATE_LIMIT_SECONDS = 15 * 60


def run(upload: bool = True) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
    """
    # Init Snapshot object
    snap = paths.init_snapshot()

    # Warn when the OECD has published a version newer than the pinned one.
    latest = fetch(url=f"{BASE_URL}/dataflow/{AGENCY}/{DATAFLOW_ID}/latest").decode("utf-8")
    match = re.search(r'<structure:Dataflow [^>]*version="([^"]+)"', latest)
    assert match, "Dataflow not found in the structure."
    log.info(f"Using dataflow version {DATAFLOW_VERSION}; the latest is {match.group(1)}.")
    if match.group(1) != DATAFLOW_VERSION:
        log.warning(f"Dataflow version {match.group(1)} exists. Check that it is complete before moving to it.")

    # Fetch the structure of the dataflow, with the codelists.
    structure = fetch(
        url=f"{BASE_URL}/dataflow/{AGENCY}/{DATAFLOW_ID}/{DATAFLOW_VERSION}", params={"references": "all"}
    )

    # Fetch the data, one decade at a time, under a single header.
    data = fetch_data(url=f"{BASE_URL}/data/{AGENCY},{DATAFLOW_ID},{DATAFLOW_VERSION}/{KEY}")

    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / snap.path.name
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as z:
            z.writestr("data.csv", data)
            z.writestr("structure.xml", structure)

        # Save snapshot.
        snap.create_snapshot(filename=path, upload=upload)


def fetch_data(url: str) -> bytes:
    """Fetch all years of a data query, a decade at a time, and join them under a single header."""
    header = None
    lines = []
    for start in range(FIRST_YEAR, date.today().year + 1, YEARS_PER_QUERY):
        end = start + YEARS_PER_QUERY - 1
        log.info(f"Downloading {start}-{end}.")
        content = fetch(url=url, params={"startPeriod": start, "endPeriod": end, "format": "csvfile"}, allow_empty=True)
        if not content:
            continue
        query_header, _, rows = content.partition(b"\n")
        if header is None:
            header = query_header
            lines.append(header + b"\n")
        assert query_header == header, f"Unexpected change in columns in {start}-{end}."
        lines.append(rows if rows.endswith(b"\n") else rows + b"\n")
    assert header is not None, "No data found."
    return b"".join(lines)


def fetch(url: str, params: dict | None = None, allow_empty: bool = False) -> bytes:
    """Fetch a query from the OECD SDMX API, retrying on rate limits and server errors.

    With allow_empty, a query that matches no data (404) returns an empty result.
    """
    for attempt in range(1, MAX_ATTEMPTS + 1):
        response = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)
        if (response.status_code != 429 and response.status_code < 500) or attempt == MAX_ATTEMPTS:
            break
        wait = WAIT_AFTER_RATE_LIMIT_SECONDS if response.status_code == 429 else 30 * attempt
        log.warning(f"Error {response.status_code} (attempt {attempt}); retrying in {wait} seconds.")
        time.sleep(wait)
    if allow_empty and response.status_code == 404:
        return b""
    response.raise_for_status()
    return response.content
