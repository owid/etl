"""Load the Eurostat pension snapshots and create a meadow dataset, with one table per snapshot."""

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Snapshots and the dimension columns of each (all but geo and year), in the order of Eurostat's key.
SNAPSHOTS = {
    "aggregate_replacement_ratio.gz": ["sex", "unit"],
    "work_situation_at_pension_start.gz": ["wsituat", "age", "sex", "unit"],
}


def run() -> None:
    #
    # Load inputs and process data.
    #
    tables = []
    for snapshot_name, dimensions in SNAPSHOTS.items():
        # Retrieve snapshot and parse it into a long table.
        snap = paths.load_snapshot(snapshot_name)
        tb = read_eurostat_tsv(snap.read_csv(sep=r",|\t", engine="python", compression="gzip"), dimensions)

        # Improve table format.
        tb = tb.format(["geo", "year"] + dimensions, short_name=snapshot_name.removesuffix(".gz"))
        tables.append(tb)

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=tables, default_metadata=snap.metadata)

    # Save meadow dataset.
    ds_meadow.save()


def read_eurostat_tsv(tb: Table, dimensions: list[str]) -> Table:
    """Reshape a compressed SDMX TSV from Eurostat to long format, splitting values from observation flags.

    The first column joins the dimension codes with commas (e.g. "A,F,PC,AT"), and each year is a column whose cells
    hold a value and an optional flag (e.g. "0.47 b", "17.6 u", or ": u" when there is no value).
    """
    # Remove the "\TIME_PERIOD" suffix from the geo column.
    tb = tb.rename(columns={column: column.replace("\\TIME_PERIOD", "") for column in tb.columns})
    assert list(tb.columns[: len(dimensions) + 2]) == ["freq"] + dimensions + ["geo"], (
        f"Unexpected dimensions: {list(tb.columns)}"
    )

    # Reshape to long format, with one row per combination of dimensions, country and year.
    tb = tb.melt(id_vars=["freq"] + dimensions + ["geo"], var_name="year", value_name="value")
    tb["year"] = tb["year"].str.strip().astype(int)

    # The data is annual only.
    assert set(tb["freq"]) == {"A"}, f"Unexpected frequencies: {set(tb['freq'])}"
    tb = tb.drop(columns=["freq"], errors="raise")

    # Split each cell into its value and Eurostat's observation flag (b: break in series, p: provisional, u: low
    # reliability).
    cells = tb["value"].astype(str).str.strip()
    tb["flag"] = cells.str.extract(r"([a-z]+)$", expand=False).fillna("")
    tb["flag"] = tb["flag"].copy_metadata(tb["value"])
    tb["value"] = pr.to_numeric(cells.str.replace(r"[a-z\s]+$", "", regex=True).replace(":", None)).copy_metadata(
        tb["value"]
    )

    # Drop cells without data (Eurostat leaves some estimates unpublished, such as the least reliable ones).
    tb = tb.dropna(subset=["value"]).reset_index(drop=True)

    # Use categoricals for the low-cardinality columns.
    for column in dimensions + ["geo", "flag"]:
        tb[column] = tb[column].astype("category")

    return tb
