"""Load a snapshot and create a meadow dataset.

The dataset has two tables:
- `eiu`: overall score (unrounded), rank and regime type for every edition, from a spreadsheet EIU provided to us. We
  don't use the spreadsheet's category scores.
- `eiu_reports`: the five category scores (and the overall score, to check against the spreadsheet), from Gapminder's
  compilation of EIU's yearly reports (2006-2020) and our transcriptions of the yearly reports (2021-2024).
"""

from owid.catalog import processing as pr
from owid.catalog.tables import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Series in the EIU spreadsheet that we use, and the columns we map them to.
XLSX_SERIES = {
    "Overall score": "democracy_eiu",
    "Rank": "rank_eiu",
    "Regime type": "regime_type_eiu",
}
# Series in the EIU spreadsheet that we don't use: the five category scores.
XLSX_SERIES_UNUSED = {
    "I Electoral process and pluralism",
    "II Functioning of government",
    "III Political participation",
    "IV Political culture",
    "V Civil liberties",
}


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve data from Gapminder
    snap = paths.load_snapshot("eiu_gapminder.csv")
    tb_gm = snap.read(safe_types=False)

    # Retrieve data from EIU (single year reports)
    shortnames = [
        "eiu_2021",
        "eiu_2022",
        "eiu_2023",
        "eiu_2024",
    ]
    tbs = []
    for name in shortnames:
        snap = paths.load_snapshot(f"{name}.csv")
        tb = snap.read(safe_types=False)
        tbs.append(tb)

    # Retrieve data from EIU (spreadsheet with all editions)
    snap = paths.load_snapshot("eiu.xlsx")
    tb = snap.read(safe_types=False)

    #
    # Process data.
    #
    # Correct data by Gapminder
    tb_gm = scale_indicators_gm(tb_gm)

    ## Add missing data in Gapminder
    tb_gm = add_datapoints(tb_gm)

    # Concatenate the yearly reports. Their ranks aren't used: the spreadsheet has ranks for every edition.
    tb_reports = pr.concat(tbs + [tb_gm], ignore_index=True, short_name="eiu_reports")
    tb_reports = tb_reports.drop(columns=["rank_eiu"]).rename(columns={"country_name": "country"})
    tb_reports = tb_reports.dropna(subset=["country"])

    # Reshape the EIU spreadsheet to one row per country-year.
    tb = reshape_xlsx(tb)

    # Ensure all columns are snake-case, set an appropriate index, and sort conveniently.
    tables = [
        tb.format(["country", "year"], short_name="eiu"),
        tb_reports.format(["country", "year"]),
    ]

    #
    # Save outputs.
    #
    # Create a new meadow dataset with the same metadata as the snapshot.
    ds_meadow = paths.create_dataset(
        tables=tables,
        check_variables_metadata=True,
        default_metadata=snap.metadata,
    )

    # Save changes in the new meadow dataset.
    ds_meadow.save()


def scale_indicators_gm(tb):
    """Gapminder multiplies all values by ten."""
    cols = [
        "democracy_eiu",
        "elect_freefair_eiu",
        "funct_gov_eiu",
        "pol_part_eiu",
        "dem_culture_eiu",
        "civlib_eiu",
    ]
    tb[cols] = tb[cols] / 10

    return tb


def add_datapoints(tb: Table) -> Table:
    """Add missing datapoints in Gapminder data."""
    # Define records
    records = [
        {
            "country_name": "Algeria",
            "democracy_eiu": 3.77,
            "elect_freefair_eiu": 3.08,
            "funct_gov_eiu": 2.5,
            "pol_part_eiu": 4.44,
            "dem_culture_eiu": 5,
            "civlib_eiu": 3.82,
        },
        {
            "country_name": "Iran",
            "democracy_eiu": 2.2,
            "elect_freefair_eiu": 0,
            "funct_gov_eiu": 2.5,
            "pol_part_eiu": 3.89,
            "dem_culture_eiu": 3.13,
            "civlib_eiu": 1.47,
        },
        {
            "country_name": "Lithuania",
            "democracy_eiu": 7.13,
            "elect_freefair_eiu": 9.58,
            "funct_gov_eiu": 6.07,
            "pol_part_eiu": 5.56,
            "dem_culture_eiu": 5.63,
            "civlib_eiu": 8.82,
        },
        {
            "country_name": "Ukraine",
            "democracy_eiu": 5.81,
            "elect_freefair_eiu": 8.25,
            "funct_gov_eiu": 2.71,
            "pol_part_eiu": 7.22,
            "dem_culture_eiu": 5,
            "civlib_eiu": 5.88,
        },
    ]
    tb_ext = pr.read_from_records(records).assign(year=2020)

    # Add to main table
    tb = pr.concat([tb, tb_ext], ignore_index=True, short_name=tb.m.short_name)

    return tb


def reshape_xlsx(tb: Table) -> Table:
    """Reshape the EIU spreadsheet (one row per country and series, one column per year) to one row per country-year."""
    # Check the spreadsheet still has the expected series.
    assert set(tb["Series"]) == set(XLSX_SERIES) | XLSX_SERIES_UNUSED, (
        f"Unexpected series in EIU spreadsheet: {set(tb['Series'])}"
    )
    tb = tb[tb["Series"].isin(XLSX_SERIES)]

    # Wide to long, then one column per series.
    year_columns = [col for col in tb.columns if str(col).isdigit()]
    tb = tb.melt(id_vars=["Country", "Series"], value_vars=year_columns, var_name="year", value_name="value")
    tb = tb.pivot(index=["Country", "year"], columns="Series", values="value").reset_index()
    tb.columns.name = None
    tb = tb.rename(columns={"Country": "country", **XLSX_SERIES})
    tb["year"] = tb["year"].astype(int)

    # Set types. EIU marks some tied ranks with "=" (e.g. "162=").
    tb["democracy_eiu"] = tb["democracy_eiu"].astype(float)
    rank = tb["rank_eiu"]
    tb["rank_eiu"] = rank.astype("string").str.rstrip("=").astype("UInt16")
    tb["rank_eiu"] = tb["rank_eiu"].copy_metadata(rank)
    tb["regime_type_eiu"] = tb["regime_type_eiu"].astype("string")

    return tb
