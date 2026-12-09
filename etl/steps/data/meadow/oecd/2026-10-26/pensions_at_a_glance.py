"""Load a snapshot and create a meadow dataset."""

import re

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder
from etl.snapshot import Snapshot

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns to keep from the SDMX file, and their new names. Dimensions are kept as codes, which are more stable than labels.
COLUMNS = {
    "Reference area": "country",
    "TIME_PERIOD": "year",
    "MEASURE": "measure",
    "UNIT_MEASURE": "unit_measure",
    "SEX": "sex",
    "AGE": "age",
    "OPTIONALITY": "optionality",
    "OBS_VALUE": "value",
}

# Year of the tax rules behind the tax rates of Figure 4.3, which the spreadsheet doesn't state.
# NOTE: Update it with the new edition of the report.
TAX_RATES_YEAR = 2024

# Year in which the modeled worker of Figure 4.2 starts working, which the spreadsheet doesn't state.
# NOTE: Update it with the new edition of the report.
REPLACEMENT_RATES_AT_AGE_80_YEAR = 2024

# Year in which the modeled worker of Table 4.2 starts working, which the spreadsheet doesn't state.
# NOTE: Update it with the new edition of the report.
REPLACEMENT_RATES_BY_SCHEME_YEAR = 2024

# Column groups of Table 4.2, in order, and the name we give each. Each group has three columns, for workers earning
# half, one and two times the average wage.
REPLACEMENT_RATES_BY_SCHEME_GROUPS = {
    "Mandatory Public": "public",
    "Mandatory private \n(DB & DC)": "mandatory_private",
    "Total mandatory": "total_mandatory",
    "Voluntary                       (DB & DC)": "voluntary",
    "Total with voluntary": "total_with_voluntary",
}

# Year of the contribution rates of Table 8.1, which the reader checks against the table's title.
# NOTE: Update it with the new edition of the report.
CONTRIBUTION_RATES_YEAR = 2024

# Columns of Table 8.1 with nominal contribution rates, and the name we give each. We don't read the column of ceilings,
# whose cells mix one value, a "public / private" pair, "None", or nothing.
CONTRIBUTION_RATES_COLUMNS = {
    "Employee, public": "employees_public",
    "Employer, public": "employers_public",
    "Employee, private": "employees_private",
    "Employer, private": "employers_private",
    "Total": "total",
}

# Career-break scenarios of Figures 5.1 to 5.4: snapshot name -> sheet with the data.
CAREER_BREAKS = {
    "unemployment_break_5_years": "g5-1",
    "unemployment_break_10_years": "g5-2",
    "childcare_break_5_years": "g5-3",
    "childcare_break_10_years": "g5.4",
}

# Year in which the modeled workers of Figures 5.1 to 5.4 and 5.6 start working (for the comparison worker, in Figure
# 5.2), which the spreadsheets don't state.
# NOTE: Update it with the new edition of the report.
CAREER_BREAKS_YEAR = 2024
SELF_EMPLOYED_YEAR = 2024

# Year of the benefit levels and recipients of Table 3.2 (the spreadsheet only states it for the benefit levels).
# NOTE: Update it with the new edition of the report.
FIRST_TIER_BENEFITS_YEAR = 2024
# Kinds of first-tier benefit, in the order of the columns of Table 3.2 (in each half: four benefit values, then four
# recipient shares).
FIRST_TIER_BENEFITS = ["Residence-based basic", "Targeted", "Contribution-based basic", "Minimum contributory"]


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshots.
    snap = paths.load_snapshot("pensions_at_a_glance.csv")
    snap_taxes = paths.load_snapshot("pensions_at_a_glance_tax_rates.xlsx")
    snap_age_80 = paths.load_snapshot("pensions_at_a_glance_replacement_rates_at_age_80.xlsx")
    snap_by_scheme = paths.load_snapshot("pensions_at_a_glance_replacement_rates_by_scheme.xlsx")
    snap_gender_gap = paths.load_snapshot("pensions_at_a_glance_gender_pension_gap.xlsx")
    snap_contributions = paths.load_snapshot("pensions_at_a_glance_contribution_rates.xlsx")
    snaps_breaks = {name: paths.load_snapshot(f"pensions_at_a_glance_{name}.xlsx") for name in CAREER_BREAKS}
    snap_self_employed = paths.load_snapshot("pensions_at_a_glance_self_employed_pensions.xlsx")
    snap_first_tier = paths.load_snapshot("pensions_at_a_glance_first_tier_benefits.xlsx")

    # Load data from snapshots.
    tb = snap.read()
    tb_taxes = read_tax_rates(snap=snap_taxes)
    tb_age_80 = read_replacement_rates_at_age_80(snap=snap_age_80)
    tb_by_scheme = read_replacement_rates_by_scheme(snap=snap_by_scheme)
    tb_gender_gap = read_gender_pension_gap(snap=snap_gender_gap)
    tb_contributions = read_contribution_rates(snap=snap_contributions)
    tb_breaks = pr.concat(
        [read_career_break(snap=snap_, sheet=CAREER_BREAKS[name], name=name) for name, snap_ in snaps_breaks.items()],
        ignore_index=True,
    )
    tb_self_employed = read_self_employed_pensions(snap=snap_self_employed)
    tb_first_tier = read_first_tier_benefits(snap=snap_first_tier)

    #
    # Process data.
    #
    # Check that the columns we drop carry no information.
    for column, expected in {"OBS_STATUS": "A", "UNIT_MULT": 0, "FREQ": "A"}.items():
        assert set(tb[column].unique()) == {expected}, f"Unexpected values in {column}: {set(tb[column].unique())}"

    # Keep and rename relevant columns.
    tb = tb[list(COLUMNS)].rename(columns=COLUMNS, errors="raise")

    # Use categoricals for low-cardinality columns, and improve table format.
    for column in ["country", "measure", "unit_measure", "sex", "age", "optionality"]:
        tb[column] = tb[column].astype("category")
    tables = [
        tb.format(["country", "year", "measure", "unit_measure", "sex", "age", "optionality"]),
        tb_taxes.format(["country", "year"], short_name="tax_rates"),
        tb_age_80.format(["country", "year"], short_name="replacement_rates_at_age_80"),
        tb_by_scheme.format(["country", "year", "earnings"], short_name="replacement_rates_by_scheme"),
        tb_gender_gap.format(["country", "year"], short_name="gender_pension_gap"),
        tb_contributions.format(["country", "year"], short_name="contribution_rates"),
        tb_breaks.format(["country", "year", "career_break", "earnings"], short_name="career_breaks"),
        tb_self_employed.format(["country", "year"], short_name="self_employed_pensions"),
        tb_first_tier.format(["country", "year", "benefit_type"], short_name="first_tier_benefits"),
    ]

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)

    # Save meadow dataset.
    ds_meadow.save()


def read_tax_rates(snap: Snapshot) -> Table:
    """Read the tax rates of workers and pensioners from the data sheet of Figure 4.3.

    The sheet has two blocks side by side: the stacked bars of the figure (in percent) and, to their right, the rates
    themselves (as fractions). Each block starts with a header row containing "Earnings"; we read the second block.
    """
    tb_raw = snap.read_excel(sheet_name="Data", header=None)
    header_rows = [i for i in range(len(tb_raw)) if (tb_raw.iloc[i] == "Earnings").sum() == 2]
    assert len(header_rows) == 1, "Unexpected layout of the Figure 4.3 data sheet."
    header_row = header_rows[0]
    column = [c for c in tb_raw.columns if tb_raw.iloc[header_row][c] == "Earnings"][1]
    header = list(tb_raw.iloc[header_row].loc[column : column + 3])
    assert header == ["Earnings", "tax_w", "tax_p", "tax_p2"], f"Unexpected columns in Figure 4.3 data: {header}"

    rows = []
    for _, row in tb_raw.iloc[header_row + 1 :].iterrows():
        country = row[column + 4]
        if isinstance(country, str):
            rows.append(
                {
                    # Asterisks mark countries where pensioners pay no taxes or contributions.
                    "country": country.rstrip("*").strip(),
                    "year": TAX_RATES_YEAR,
                    "tax_rate_workers": row[column + 1],
                    "tax_rate_pensioners_average_earner": row[column + 2],
                    "tax_rate_pensioners_income_equal_to_average_wage": row[column + 3],
                }
            )
    tb = snap.read_from_records(rows)
    tb = tb.astype({column: float for column in tb.columns if column.startswith("tax_rate")})

    return tb


def read_replacement_rates_at_age_80(snap: Snapshot) -> Table:
    """Read the gross replacement rates at retirement and at age 80 from the data sheet of Figure 4.2.

    Countries are labeled by their ISO code followed by their normal retirement age, e.g. "DNK (74)"; the OECD and EU
    averages have no age.
    """
    tb_raw = snap.read_excel(sheet_name="Data", header=None)
    header_rows = [i for i in range(len(tb_raw)) if tb_raw.iloc[i, 0] == "Country"]
    assert len(header_rows) == 1, "Unexpected layout of the Figure 4.2 data sheet."
    header_row = header_rows[0]
    header = list(tb_raw.iloc[header_row, :3])
    assert header == ["Country", "GRR at retirement age", "GRR at age 80"], (
        f"Unexpected columns in Figure 4.2: {header}"
    )

    rows = []
    for _, row in tb_raw.iloc[header_row + 1 :].iterrows():
        label = row[0]
        if isinstance(label, str):
            match = re.fullmatch(r"([A-Z0-9]+)(?: \((\d+)\))?", label.strip())
            assert match, f"Unexpected country label in Figure 4.2: {label}"
            rows.append(
                {
                    "country": match.group(1),
                    "year": REPLACEMENT_RATES_AT_AGE_80_YEAR,
                    "normal_retirement_age": float(match.group(2)) if match.group(2) else None,
                    "gross_replacement_rate_at_retirement": row[1],
                    "gross_replacement_rate_at_age_80": row[2],
                }
            )
    tb = snap.read_from_records(rows)
    tb = tb.astype({column: float for column in tb.columns if column not in ["country", "year"]})

    return tb


def read_replacement_rates_by_scheme(snap: Snapshot) -> Table:
    """Read the gross replacement rates of men by type of pension scheme from Table 4.2.

    The sheet has a row of column-group labels (public, mandatory private, total mandatory, voluntary, total with
    voluntary) and, below it, a row with the earnings level of each column (0.5, 1 and 2 times the average wage).
    Empty cells hold a space, meaning that the country has no scheme of that type.
    """
    tb_raw = snap.read_excel(sheet_name="t4-2", header=None)
    header_rows = [i for i in range(len(tb_raw)) if tb_raw.iloc[i, 1] == "Mandatory Public"]
    assert len(header_rows) == 1, "Unexpected layout of the Table 4.2 sheet."
    header_row = header_rows[0]
    groups = [label for label in tb_raw.iloc[header_row, 1:] if isinstance(label, str)]
    assert groups == list(REPLACEMENT_RATES_BY_SCHEME_GROUPS), f"Unexpected column groups in Table 4.2: {groups}"
    earnings = [float(level) for level in tb_raw.iloc[header_row + 1, 1:16]]
    assert earnings == [0.5, 1.0, 2.0] * 5, f"Unexpected earnings levels in Table 4.2: {earnings}"

    rows = []
    for _, row in tb_raw.iloc[header_row + 2 :].iterrows():
        country = row[0]
        # The table ends at the first empty row, before the notes.
        if not isinstance(country, str):
            break
        for i, level in enumerate([0.5, 1.0, 2.0]):
            record = {"country": country.strip(), "year": REPLACEMENT_RATES_BY_SCHEME_YEAR, "earnings": level}
            for j, name in enumerate(REPLACEMENT_RATES_BY_SCHEME_GROUPS.values()):
                value = row[1 + 3 * j + i]
                record[name] = None if isinstance(value, str) and not value.strip() else value
            rows.append(record)
    tb = snap.read_from_records(rows)
    tb = tb.astype({name: float for name in REPLACEMENT_RATES_BY_SCHEME_GROUPS.values()})

    return tb


def read_gender_pension_gap(snap: Snapshot) -> Table:
    """Read the gender pension gap from the data sheet of Figure 2.1.

    The sheet has one column per period: "2024 or latest", 2015 and 2007. The note to the figure gives the actual year
    of each country's values, which garden assigns.
    """
    tb_raw = snap.read_excel(sheet_name="data", header=None)
    header_rows = [i for i in range(len(tb_raw)) if tb_raw.iloc[i, 0] == "Country"]
    assert len(header_rows) == 1, "Unexpected layout of the Figure 2.1 data sheet."
    header_row = header_rows[0]
    header = [str(label) for label in tb_raw.iloc[header_row, 1:4]]
    assert header == ["2024 or latest", "2015.0", "2007.0"], f"Unexpected columns in Figure 2.1: {header}"
    years = [int(label[:4]) for label in header]

    rows = []
    for _, row in tb_raw.iloc[header_row + 1 :].iterrows():
        country = row[0]
        # The table ends at the first empty row, before the notes.
        if not isinstance(country, str):
            break
        for i, year in enumerate(years):
            rows.append({"country": country.strip(), "year": year, "gender_pension_gap": row[1 + i]})
    tb = snap.read_from_records(rows)
    tb = tb.astype({"gender_pension_gap": float})

    return tb


def read_contribution_rates(snap: Snapshot) -> Table:
    """Read the mandatory contribution rates of Table 8.1.

    Country names carry asterisks (contributions also finance disability benefits, or other social insurance), and some
    rates carry flags ([a] and [w]: the rate varies by age or by earnings). We drop both, since the metadata explains
    them. Empty cells mean that the country has no such contribution.
    """
    tb_raw = snap.read_excel(sheet_name="t8-1", header=None)
    title = tb_raw.iloc[0, 0]
    assert f"in {CONTRIBUTION_RATES_YEAR}" in title, f"Unexpected year in the title of Table 8.1: {title}"
    header_rows = [i for i in range(len(tb_raw)) if tb_raw.iloc[i, 1] == "Employee, public"]
    assert len(header_rows) == 1, "Unexpected layout of the Table 8.1 sheet."
    header_row = header_rows[0]
    header = list(tb_raw.iloc[header_row, 1:6])
    assert header == list(CONTRIBUTION_RATES_COLUMNS), f"Unexpected columns in Table 8.1: {header}"
    assert tb_raw.iloc[header_row - 1, 7] == "Effective rate on average earnings", "Unexpected columns in Table 8.1."

    rows = []
    for _, row in tb_raw.iloc[header_row + 1 :].iterrows():
        country = row[0]
        # Skip the empty row between OECD members and other countries, and stop at the notes.
        if not isinstance(country, str):
            continue
        if country.startswith("Note:"):
            break
        record = {"country": country.rstrip("*").strip(), "year": CONTRIBUTION_RATES_YEAR}
        for i, name in enumerate(CONTRIBUTION_RATES_COLUMNS.values()):
            record[name] = parse_rate(row[1 + i])
        record["effective"] = parse_rate(row[7])
        rows.append(record)
    tb = snap.read_from_records(rows)
    tb = tb.astype({column: float for column in tb.columns if column not in ["country", "year"]})

    return tb


def parse_rate(value) -> float | None:
    """Parse a rate of Table 8.1, dropping flags such as "[w]" or "[a,w]"."""
    if isinstance(value, str):
        value = re.sub(r"\[[a-z,]+\]", "", value).strip()
        assert re.fullmatch(r"\d+(\.\d+)?", value), f"Unexpected value in Table 8.1: {value}"
        return float(value)
    if value is None or value != value:
        return None
    return float(value)


def read_career_break(snap: Snapshot, sheet: str, name: str) -> Table:
    """Read the change in pension entitlements after a career break from the data sheet of one of Figures 5.1 to 5.4.

    The sheet gives, for workers earning half the average wage and the average wage, the change as a fraction. A number
    in brackets after the country name, e.g. "Luxembourg(3)" or "Spain(0.5)", is the increase in the retirement age due
    to the break; an asterisk refers to a note on the retirement age of mothers.
    """
    tb_raw = snap.read_excel(sheet_name=sheet, header=None)
    header_rows = [
        i
        for i in range(len(tb_raw))
        if tb_raw.iloc[i, 2] == "50% average earnings" and tb_raw.iloc[i, 3] == "Average earnings"
    ]
    assert len(header_rows) == 1, f"Unexpected layout of the {sheet} sheet."
    header_row = header_rows[0]

    rows = []
    for _, row in tb_raw.iloc[header_row + 1 :].iterrows():
        label = row[1]
        if not isinstance(label, str):
            continue
        match = re.fullmatch(r"(.+?)\s*(?:\((\d+(?:\.\d+)?)\))?\*?", label.strip())
        assert match, f"Unexpected country label in {sheet}: {label}"
        for i, earnings in enumerate([0.5, 1.0]):
            rows.append(
                {
                    "country": match.group(1),
                    "year": CAREER_BREAKS_YEAR,
                    "career_break": name,
                    "earnings": earnings,
                    "change_in_pension_entitlements": row[2 + i],
                    "increase_in_retirement_age": float(match.group(2)) if match.group(2) else None,
                }
            )
    tb = snap.read_from_records(rows)
    tb = tb.astype({"change_in_pension_entitlements": float, "increase_in_retirement_age": float})

    return tb


def read_self_employed_pensions(snap: Snapshot) -> Table:
    """Read the pensions of the self-employed as a percentage of those of employees from the data sheet of Figure 5.6."""
    tb_raw = snap.read_excel(sheet_name="Data", header=None)
    header_rows = [i for i in range(len(tb_raw)) if tb_raw.iloc[i, 0] == "Gross replacement rates"]
    assert len(header_rows) == 1, "Unexpected layout of the Figure 5.6 data sheet."

    rows = []
    for _, row in tb_raw.iloc[header_rows[0] + 1 :].iterrows():
        if isinstance(row[0], str):
            rows.append(
                {"country": row[0].strip(), "year": SELF_EMPLOYED_YEAR, "relative_pension_of_self_employed": row[1]}
            )
    tb = snap.read_from_records(rows)
    tb = tb.astype({"relative_pension_of_self_employed": float})

    return tb


def read_first_tier_benefits(snap: Snapshot) -> Table:
    """Read the benefit values and recipients of first-tier benefits from Table 3.2.

    The table has two halves side by side, each with a country column, four benefit values (% of the gross average
    wage) and four recipient shares (% of the population aged 65 and older). A cell with a space means the country has
    no benefit of that kind, and an empty cell (only for the non-OECD G20 countries' recipients) means the data isn't
    available; both become missing values.
    """
    tb_raw = snap.read_excel(sheet_name="t3-2", header=None)
    header_rows = [
        i for i in range(len(tb_raw)) if tb_raw.iloc[i].astype(str).str.strip().eq("Residence-based basic").any()
    ]
    assert len(header_rows) == 1, "Unexpected layout of the Table 3.2 sheet."
    header = [str(value).strip() for value in tb_raw.iloc[header_rows[0]]]
    n = len(FIRST_TIER_BENEFITS)
    for start in [1, 10]:
        assert header[start : start + 2 * n] == FIRST_TIER_BENEFITS * 2, f"Unexpected columns of Table 3.2: {header}"

    rows = []
    for _, row in tb_raw.iloc[header_rows[0] + 1 :].iterrows():
        for start in [0, 9]:
            country = row[start]
            if not isinstance(country, str) or not country.strip() or country.startswith(("Note", "Source")):
                continue
            for i, benefit in enumerate(FIRST_TIER_BENEFITS):
                value = parse_first_tier_value(row[start + 1 + i])
                recipients = parse_first_tier_value(row[start + 1 + n + i])
                if value is None and recipients is None:
                    continue
                rows.append(
                    {
                        "country": country.strip(),
                        "year": FIRST_TIER_BENEFITS_YEAR,
                        "benefit_type": benefit,
                        "benefit_value": value,
                        "recipients": recipients,
                    }
                )
    tb = snap.read_from_records(rows)
    tb = tb.astype({"benefit_value": float, "recipients": float})

    return tb


def parse_first_tier_value(value) -> float | None:
    """Turn a cell of Table 3.2 into a number, or None when it is blank (a space) or empty."""
    if isinstance(value, str):
        assert value.strip() in ("", "."), f"Unexpected text in Table 3.2: {value!r}"
        return None
    if value is None or value != value:
        return None
    return float(value)
