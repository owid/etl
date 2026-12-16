"""Snapshot of infant deaths in the United States by age at death in days, from CDC WONDER.

The "Linked Birth / Infant Death Records, 2017-2024 Expanded" database (D159) is queried through WONDER's XML API,
for the whole United States and all the selected years of death combined, with one row per day of age. A second
query gets the deaths and births of each year, to check that the first one covers every selected year.

The rows are stored as WONDER returns them, with its labels and number format.
"""

import time
import xml.etree.ElementTree as ET

import pandas as pd
import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

DATABASE = "D159"
URL = f"https://wonder.cdc.gov/controller/datarequest/{DATABASE}"

# Years of death to combine.
# WONDER's form selects only the latest year by default, so the years always have to be set explicitly.
# NOTE: When WONDER adds a year, update LAST_YEAR, and check that DATABASE still covers the whole period.
FIRST_YEAR = 2019
LAST_YEAR = 2024
YEARS = [str(year) for year in range(FIRST_YEAR, LAST_YEAR + 1)]

# Variables to group by.
YEAR_OF_DEATH = f"{DATABASE}.V9"
AGE_IN_DAYS = f"{DATABASE}.V154"

# Variable that WONDER's form selects by default where it offers several versions of the same one (e.g. the mother's age
# in 9 or 13 groups). None of them affects this query, but WONDER rejects a request that leaves them out.
DEFAULT_VARIABLES = {
    "age": "V1",
    "apgar10": "V127",
    "apgar5": "V125",
    "cig_before": "V97",
    "cig_trim1": "V99",
    "cig_trim2": "V101",
    "cig_trim3": "V103",
    "delivery": "V114",
    "f_ethnicity": "V53",
    "frace": "V54",
    "gestation": "V24",
    "icd": "V16",
    "location": "V10",
    "m_ethnicity": "V4",
    "oe_gestation": "V31",
    "pay": "V117",
    "place": "V45",
    "prenatal": "V87",
    "prenatal2": "V85",
    "race": "V42",
    "urban": "V354",
    "weight": "V8",
}

# WONDER asks API users to wait at least 15 seconds between requests.
SECONDS_BETWEEN_REQUESTS = 20


def run(upload: bool = True) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
    """
    snap = paths.init_snapshot()

    # Get deaths by day of age, for all years combined, and deaths by year.
    df = query_wonder(group_by=AGE_IN_DAYS)
    time.sleep(SECONDS_BETWEEN_REQUESTS)
    df_years = query_wonder(group_by=YEAR_OF_DEATH)

    # Check that the query by day covers every selected year, and every day of the first year of life.
    assert list(df_years["label"]) == YEARS, f"Unexpected years in the response: {list(df_years['label'])}"
    births = set(df["births"].map(to_int))
    assert births == {df_years["births"].map(to_int).sum()}, "Births by day and by year don't match."
    missing = {"0 days", "1 day", *(f"{day} days" for day in range(2, 365))} - set(df["label"])
    assert not missing, f"Days missing from the response: {sorted(missing)}"

    df = df.rename(columns={"label": "age_at_death"}).assign(years=f"{FIRST_YEAR}-{LAST_YEAR}")
    snap.create_snapshot(data=df, upload=upload)


def to_int(value: str) -> int:
    """Convert a number with thousands separators."""
    return int(value.replace(",", ""))


def query_wonder(group_by: str) -> pd.DataFrame:
    """Request deaths, births and the death rate per 1,000 births, with one row per category of `group_by`."""
    response = requests.post(
        URL,
        data={"request_xml": build_request(group_by), "accept_datause_restrictions": "true"},
        timeout=600,
    )
    response.raise_for_status()

    rows = []
    for row in ET.fromstring(response.text).iter("r"):
        labels = [cell.get("l") for cell in row if cell.get("l") is not None]
        values = [cell.get("v") for cell in row if cell.get("v") is not None]
        # Skip the total row, which has no label.
        if not labels:
            continue
        assert (len(labels), len(values)) == (1, 3), f"Unexpected row layout: {ET.tostring(row)!r}"
        rows.append({"label": labels[0].strip(), "deaths": values[0], "births": values[1], "death_rate": values[2]})
    assert rows, "No data rows in the response."
    return pd.DataFrame(rows)


def build_request(group_by: str) -> str:
    """Build the XML request. Filters that are not set keep WONDER's default, which is to include everything."""
    db = DATABASE
    params: dict[str, list[str]] = {
        "B_1": [group_by],
        **{f"B_{i}": ["*None*"] for i in range(2, 6)},
        # Measures: deaths, births, death rate.
        "M_1": [f"{db}.M1"],
        "M_2": [f"{db}.M2"],
        "M_3": [f"{db}.M3"],
        # Filters: the selected years, every age at death, the whole country, all causes.
        f"V_{YEAR_OF_DEATH}": YEARS,
        f"V_{AGE_IN_DAYS}": ["*All*"],
        f"F_{db}.V10": ["*All*"],
        f"F_{db}.V16": ["*All*"],
        f"V_{db}.V10": [""],
        f"V_{db}.V16": [""],
        # Options.
        "O_deathage": [AGE_IN_DAYS],
        **{f"O_{name}": [f"{db}.{variable}"] for name, variable in DEFAULT_VARIABLES.items()},
        **{f"O_{variable}_fmode": ["freg"] for variable in ["V10", "V16", "V19", "V26"]},
        "O_javascript": ["on"],
        "O_precision": ["9"],
        "O_rate_per": ["1000"],
        "O_show_suppressed": ["true"],
        "O_show_totals": ["false"],
        "O_show_zeros": ["true"],
        "O_timeout": ["600"],
        "action-Send": ["Send"],
        "dataset_code": [db],
        "stage": ["request"],
    }
    root = ET.Element("request-parameters")
    for name, values in params.items():
        parameter = ET.SubElement(root, "parameter")
        ET.SubElement(parameter, "name").text = name
        for value in values:
            ET.SubElement(parameter, "value").text = value
    return ET.tostring(root, encoding="unicode")
