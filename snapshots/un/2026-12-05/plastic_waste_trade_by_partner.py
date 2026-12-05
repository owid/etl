"""Snapshot of UN Comtrade annual trade in plastic waste (HS code 3915) by trading partner, fetched from the Comtrade API.

The companion snapshot `plastic_waste_trade` holds each country's trade with the world as a whole. This one breaks it down
by trading partner, so that each flow is reported twice: once by the exporter and once by the importer. Garden uses
the partners' reports to fill in the weight of a country's trade when the country reports only its value.

The script asks the API for every year from 1988 to last year, one year per call, for:
    - Commodity: 3915 (waste, parings and scrap, of plastics)
    - Reporters: all; partners: all (including the World total)
    - Trade flows: imports (M) and exports (X)
    - Second partner: World (0); customs procedure: all procedures (C00); mode of transport: total (0)

The rows are saved as the API returns them, so each row is one (year, reporter, partner, flow).

It needs a Comtrade API subscription key in the repo's .env, as COMTRADE_PRIMARY_KEY (COMTRADE_SECONDARY_KEY is used
as a fallback); see the docstring of plastic_waste_trade.py. This script makes one call per year.
"""

import datetime as dt
import os
import time

import pandas as pd
import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# Comtrade API endpoint for annual (A) commodity (C) data in the HS classification.
API_URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
# First year with HS data in Comtrade.
FIRST_YEAR = 1988
# Maximum number of rows the API returns per call (a call that hits it may have been truncated).
MAX_ROWS_PER_CALL = 100_000
# Seconds to wait between calls, and before retrying a call that was rate-limited.
WAIT_SECONDS = 3
MAX_RETRIES = 5
QUERY = {
    "cmdCode": "3915",
    "flowCode": "M,X",
    "partner2Code": "0",
    "customsCode": "C00",
    "motCode": "0",
    "includeDesc": "true",
}


def run(upload: bool = True) -> None:
    snap = paths.init_snapshot()

    key = os.getenv("COMTRADE_PRIMARY_KEY") or os.getenv("COMTRADE_SECONDARY_KEY")
    assert key, "Set COMTRADE_PRIMARY_KEY (or COMTRADE_SECONDARY_KEY) in .env (see plastic_waste_trade.py)."

    # Fetch one year at a time, to stay under the API's row limit.
    rows = []
    for year in range(FIRST_YEAR, dt.date.today().year):
        rows += fetch_year(year, key=key)
        time.sleep(WAIT_SECONDS)

    df = pd.DataFrame(rows)
    assert not df.empty, "The Comtrade API returned no data."
    assert not df.duplicated(subset=["refYear", "reporterCode", "partnerCode", "flowCode"]).any(), (
        "Duplicate (year, reporter, partner, flow) rows in the API response."
    )
    df = df.sort_values(["refYear", "reporterCode", "partnerCode", "flowCode"]).reset_index(drop=True)

    snap.create_snapshot(data=df, upload=upload)


def fetch_year(year: int, key: str) -> list[dict]:
    """Fetch all rows for one year from the Comtrade API, retrying when rate-limited."""
    params = {**QUERY, "period": str(year)}
    for attempt in range(1, MAX_RETRIES + 1):
        response = requests.get(API_URL, params=params, headers={"Ocp-Apim-Subscription-Key": key}, timeout=300)
        if response.status_code != 429:
            break
        paths.log.info(f"Rate-limited on {year}; retrying ({attempt}/{MAX_RETRIES}).")
        time.sleep(WAIT_SECONDS * 2**attempt)
    response.raise_for_status()
    content = response.json()
    assert not content.get("error"), f"Comtrade API error for {year}: {content['error']}"
    data = content["data"]
    assert content["count"] == len(data), f"API count ({content['count']}) differs from rows received ({len(data)})."
    assert len(data) < MAX_ROWS_PER_CALL, f"{year} hit the API row limit; split the call by flow."
    paths.log.info(f"Fetched {len(data)} rows for {year}.")
    return data
