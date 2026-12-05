"""Load the two Comtrade snapshots (trade with the world, and trade by partner) and create a meadow dataset."""

from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns to keep from each Comtrade API response, and their new names.
COLUMNS_COMMON = {
    "refYear": "year",
    "reporterDesc": "country",
    "reporterCode": "country_code",
    "flowDesc": "flow",
    "netWgt": "net_weight",
    "qty": "quantity",
    "qtyUnitAbbr": "quantity_unit",
    "primaryValue": "value",
}
COLUMNS_WORLD = {**COLUMNS_COMMON, "motDesc": "mode_of_transport"}
COLUMNS_BY_PARTNER = {**COLUMNS_COMMON, "partnerDesc": "partner", "partnerCode": "partner_code"}


def run() -> None:
    #
    # Load inputs.
    #
    # Retrieve snapshots and read their data.
    snap_world = paths.load_snapshot("plastic_waste_trade.csv")
    snap_by_partner = paths.load_snapshot("plastic_waste_trade_by_partner.csv")
    tb_world = snap_world.read()
    tb_by_partner = snap_by_partner.read()

    #
    # Process data.
    #
    # Check that each snapshot only holds what we asked the API for.
    for tb in [tb_world, tb_by_partner]:
        assert set(tb["cmdCode"]) == {3915}, "Unexpected commodity codes in the snapshot."
        assert set(tb["customsCode"]) == {"C00"}, "Unexpected customs procedure codes in the snapshot."
        assert set(tb["partner2Code"]) == {0}, "Unexpected second-partner codes in the snapshot."
    assert set(tb_world["partnerCode"]) == {0}, "The trade-with-the-world snapshot has partners other than World."
    assert set(tb_by_partner["motCode"]) == {0}, "The by-partner snapshot has modes of transport other than the total."

    # Keep relevant columns, rename them, and use categoricals for low-cardinality columns.
    tb_world = clean_table(tb_world, columns=COLUMNS_WORLD, index=["country", "year", "flow", "mode_of_transport"])
    tb_by_partner = clean_table(tb_by_partner, columns=COLUMNS_BY_PARTNER, index=["country", "partner", "year", "flow"])
    tb_world.metadata.short_name = "plastic_waste_trade"
    tb_by_partner.metadata.short_name = "plastic_waste_trade_by_partner"

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=[tb_world, tb_by_partner], default_metadata=snap_world.metadata)

    # Save meadow dataset.
    ds_meadow.save()


def clean_table(tb: Table, columns: dict[str, str], index: list[str]) -> Table:
    """Keep and rename the given columns, use categoricals for text columns, and set the index."""
    tb = tb[list(columns)].rename(columns=columns, errors="raise")
    for col in ["country", "partner", "flow", "mode_of_transport", "quantity_unit"]:
        if col in tb.columns:
            tb[col] = tb[col].astype("category")

    return tb.format(index)
