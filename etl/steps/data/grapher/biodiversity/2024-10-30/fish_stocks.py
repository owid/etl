"""Grapher step for the RAM Legacy fish stocks dataset."""

from owid.catalog import processing as pr

from etl.helpers import PathFinder

paths = PathFinder(__file__)


def run() -> None:
    ds_garden = paths.load_dataset("fish_stocks")
    tb = ds_garden.read("fish_stocks", reset_index=False)

    # TEST CHANGE (revert before merging): artificial data to exercise the data summary in chart-diff.
    # A new year 2019 (the 2018 values, 5% higher) and one revised data point.
    tb = tb.reset_index()
    tb_2019 = tb[tb["year"] == 2018].copy()
    tb_2019["year"] = 2019
    value_columns = [c for c in tb.columns if c not in ("country", "year")]
    metadata = {c: tb[c].metadata for c in value_columns}
    tb_2019[value_columns] = tb_2019[value_columns] * 1.05
    tb = pr.concat([tb, tb_2019], ignore_index=True)
    revised = (tb["country"] == "Atlantic cod Georges Bank") & (tb["year"] == 2010)
    tb.loc[revised, value_columns] = tb.loc[revised, value_columns] * 0.8
    # Arithmetic and concat drop some metadata fields (e.g. description_processing): keep the data change alone.
    for c in value_columns:
        tb[c].metadata = metadata[c]
    tb = tb.format(["country", "year"], short_name="fish_stocks")

    ds = paths.create_dataset(tables=[tb], default_metadata=ds_garden.metadata)
    ds.save()
