"""Load the World Social Protection Report annexes and create a meadow dataset."""

import pandas as pd

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Markers the annexes use for data that is not available.
NOT_AVAILABLE = ["…", "..."]
# Marker after a value that is "to be interpreted with caution" (based on data covering less than 40% of the population).
CAUTION = "*"

# Sheet of Annex 5 with old-age protection (pension coverage and contributors).
PENSIONS_SHEET = "Annex 5.3"
# Indicator codes in that sheet: the part between "val_n_<sex>_" and the end of the column code.
PENSIONS_INDICATORS = ["oa", "oac", "oanc", "ac", "acwap"]
PENSIONS_SEXES = {"T": "Total", "M": "Men", "F": "Women"}

# Sheet of Annex 6 with social protection spending, and the codes of its value columns.
EXPENDITURE_SHEET = "Annex table"
EXPENDITURE_COLUMNS = {
    "SP_including_health": "social_protection_including_health",
    "Domestic General Government Health Expenditure": "health",
    "2021 exp_health_GDP": "health",
    "Total Social Protection (excluding health)": "social_protection_excluding_health",
    "SP": "social_protection_excluding_health",
    "Children": "children",
    "CH": "children",
    "Working Age": "working_age",
    "WA": "working_age",
    "Old Age": "old_age",
    "OA": "old_age",
    "year": "year",
    "Note": "note",
    "Source": "source",
}
EXPENDITURE_VALUES = [
    "social_protection_including_health",
    "health",
    "social_protection_excluding_health",
    "children",
    "working_age",
    "old_age",
]


def run() -> None:
    #
    # Load inputs.
    #
    snap_coverage = paths.load_snapshot("world_social_protection_report_coverage.xlsx")
    snap_expenditure = paths.load_snapshot("world_social_protection_report_expenditure.xlsx")
    df_pensions = snap_coverage.read_excel(sheet_name=PENSIONS_SHEET, header=None, dtype=object)
    df_expenditure = snap_expenditure.read_excel(sheet_name=EXPENDITURE_SHEET, header=None, dtype=object)

    #
    # Process data.
    #
    # Parse the pensions sheet into one row per entity, indicator and sex.
    tb_pensions = snap_coverage.read_from_records(parse_pensions(df_pensions))
    tb_pensions = tb_pensions.format(["country", "indicator", "sex"], short_name="pensions")

    # Parse the spending sheet into one row per entity.
    tb_expenditure = snap_expenditure.read_from_records(parse_expenditure(df_expenditure))
    tb_expenditure = tb_expenditure.format(["country"], short_name="expenditure")

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=[tb_pensions, tb_expenditure])
    ds_meadow.save()


def find_code_rows(df: pd.DataFrame, code: str) -> list[int]:
    """Return the rows of a sheet that hold the column codes (the sheets repeat them above each block)."""
    return [i for i in range(len(df)) if code in df.iloc[i].astype(str).tolist()]


def clean_value(value):
    """Turn the not-available markers and empty cells into None, and strip text."""
    if pd.isna(value):
        return None
    if isinstance(value, str):
        value = value.strip()
        if value == "" or value in NOT_AVAILABLE:
            return None
    return value


def parse_number(value) -> tuple[float | None, bool]:
    """Parse a numeric cell, returning the number and whether it carries the caution marker."""
    value = clean_value(value)
    if value is None:
        return None, False
    caution = isinstance(value, str) and value.endswith(CAUTION)
    if caution:
        value = value[: -len(CAUTION)]
    # Fail loudly on any other text, rather than silently dropping it.
    return float(value), caution


def parse_pensions(df: pd.DataFrame) -> list[dict]:
    """Parse the old-age protection sheet: an aggregates block, then a countries block, each under a row of codes."""
    code_rows = find_code_rows(df, "val_n_T_oa")
    assert len(code_rows) == 2, f"Expected two blocks (aggregates and countries), found {len(code_rows)}."
    records = []
    block_ends = code_rows[1:] + [len(df)]
    for start, end in zip(code_rows, block_ends):
        codes = df.iloc[start].astype(str).tolist()
        col = {code: j for j, code in enumerate(codes)}
        for i in range(start + 1, end):
            row = df.iloc[i]
            name, iso3 = clean_value(row[col["geonameEN"]]), clean_value(row[col["iso3"]])
            if name is None or iso3 is None:
                continue
            for indicator in PENSIONS_INDICATORS:
                year, _ = parse_number(row[col[f"year_{indicator}"]])
                note = clean_value(row[col[f"note_{indicator}"]])
                for sex_code, sex in PENSIONS_SEXES.items():
                    value, caution = parse_number(row[col[f"val_n_{sex_code}_{indicator}"]])
                    if value is None:
                        continue
                    records.append(
                        {
                            "country": name,
                            "iso3": iso3,
                            "indicator": indicator,
                            "sex": sex,
                            "year": int(year) if year is not None else None,
                            "value": value,
                            "note": str(note) if note is not None else None,
                            "caution": caution,
                        }
                    )
    return records


def parse_expenditure(df: pd.DataFrame) -> list[dict]:
    """Parse the spending sheet: an aggregates block, then a countries block with the year, note and source."""
    code_rows = find_code_rows(df, "ref_arealabel")
    assert len(code_rows) == 2, f"Expected two blocks (aggregates and countries), found {len(code_rows)}."
    records = []
    block_ends = code_rows[1:] + [len(df)]
    for start, end in zip(code_rows, block_ends):
        codes = [str(c).strip() for c in df.iloc[start].tolist()]
        col = {EXPENDITURE_COLUMNS[c]: j for j, c in enumerate(codes) if c in EXPENDITURE_COLUMNS}
        name_col, iso3_col = codes.index("ref_arealabel"), codes.index("ref_area")
        for i in range(start + 1, end):
            row = df.iloc[i]
            name, iso3 = clean_value(row[name_col]), clean_value(row[iso3_col])
            if name is None or iso3 is None:
                continue
            record = {"country": name, "iso3": iso3}
            cautions = []
            for field in EXPENDITURE_VALUES:
                record[field], caution = parse_number(row[col[field]])
                if caution:
                    cautions.append(field)
            # Skip the region headings of the countries block, which have no values.
            if all(record[field] is None for field in EXPENDITURE_VALUES):
                continue
            # Only the countries block has a year, a note and a source.
            year, _ = parse_number(row[col["year"]]) if "year" in col else (None, False)
            record["year"] = int(year) if year is not None else None
            for field in ["note", "source"]:
                value = clean_value(row[col[field]]) if field in col else None
                record[field] = str(value) if value is not None else None
            # Fields whose value is marked as "to be interpreted with caution".
            record["caution"] = ",".join(cautions) if cautions else None
            records.append(record)
    return records
