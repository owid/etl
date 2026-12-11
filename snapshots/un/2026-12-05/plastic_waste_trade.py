"""Snapshot of UN Comtrade annual trade in plastic waste (HS code 3915), fetched from the Comtrade API.

The script asks the API for every year from 1988 (the first year of HS data) to last year, for:
    - Commodity: 3915 (waste, parings and scrap, of plastics)
    - Reporters: all
    - Trade flows: imports (M) and exports (X)
    - Partner: World (0), second partner: World (0)
    - Customs procedure: all procedures (C00)
    - Mode of transport: all, both the total (motCode 0) and each mode (air, sea, road, ...)

The rows are saved as the API returns them, so each row is one (year, reporter, flow, mode of transport).

It needs a Comtrade API subscription key in the repo's .env, as COMTRADE_PRIMARY_KEY (COMTRADE_SECONDARY_KEY is used
as a fallback). Keys are free: register at https://comtradedeveloper.un.org/ and subscribe to the "comtrade - v1" product.
The free tier allows 500 calls per day and 100,000 rows per call; this script makes four calls.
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
# The API accepts at most 12 periods per call.
PERIODS_PER_CALL = 12
# Maximum number of rows the API returns per call (a call that hits it may have been truncated).
MAX_ROWS_PER_CALL = 100_000
QUERY = {
    "cmdCode": "3915",
    "flowCode": "M,X",
    "partnerCode": "0",
    "partner2Code": "0",
    "customsCode": "C00",
    "includeDesc": "true",
}


def run(upload: bool = True) -> None:
    snap = paths.init_snapshot()

    key = os.getenv("COMTRADE_PRIMARY_KEY") or os.getenv("COMTRADE_SECONDARY_KEY")
    assert key, "Set COMTRADE_PRIMARY_KEY (or COMTRADE_SECONDARY_KEY) in .env (see this script's docstring)."

    # Fetch all years, 12 at a time.
    years = list(range(FIRST_YEAR, dt.date.today().year))
    rows = []
    for i in range(0, len(years), PERIODS_PER_CALL):
        periods = years[i : i + PERIODS_PER_CALL]
        rows += fetch_periods(periods, key=key)
        # Stay well under the API's rate limit.
        time.sleep(2)

    df = pd.DataFrame(rows)
    assert not df.empty, "The Comtrade API returned no data."
    assert not df.duplicated(subset=["refYear", "reporterCode", "flowCode", "motCode"]).any(), (
        "Duplicate (year, reporter, flow, mode of transport) rows in the API response."
    )
    df = df.sort_values(["refYear", "reporterCode", "flowCode", "motCode"]).reset_index(drop=True)

    snap.create_snapshot(data=df, upload=upload)


def fetch_periods(periods: list[int], key: str) -> list[dict]:
    """Fetch all rows for the given years from the Comtrade API."""
    params = {**QUERY, "period": ",".join(str(year) for year in periods)}
    response = requests.get(API_URL, params=params, headers={"Ocp-Apim-Subscription-Key": key}, timeout=120)
    response.raise_for_status()
    content = response.json()
    assert not content.get("error"), f"Comtrade API error for {periods[0]}–{periods[-1]}: {content['error']}"
    data = content["data"]
    assert content["count"] == len(data), f"API count ({content['count']}) differs from rows received ({len(data)})."
    assert len(data) < MAX_ROWS_PER_CALL, (
        f"{periods[0]}–{periods[-1]} hit the API row limit; ask for fewer years per call."
    )
    paths.log.info(f"Fetched {len(data)} rows for {periods[0]}–{periods[-1]}.")
    return data
