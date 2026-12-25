"""Load the Eurostat pension tables from meadow and create a garden dataset.

The dataset has two tables:
- aggregate_replacement_ratio: median pensions as a share of the median earnings of late-career workers (EU-SILC).
- work_situation_at_pension_start: what people did when they started receiving an old-age pension (EU-LFS, 2023).
"""

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Eurostat sex codes and the labels we use for the sex dimension.
SEX_LABELS = {"T": "both sexes", "M": "men", "F": "women"}

# Aggregate replacement ratio: euro area aggregates, which we drop because their membership changes over time (EA20,
# EA21) and the EU aggregate already covers the region.
ARR_EURO_AREA_CODES = ["EA20", "EA21"]
# Observation flags we know how to handle (empty: no flag; b: break in series; p: provisional).
ARR_EXPECTED_FLAGS = {"", "b", "p"}

# Work situation: Eurostat codes and the labels we use. TOTAL (100%) is only used to check the data.
WORK_SITUATION_LABELS = {
    "STOP_WRK": "Stopped working",
    "CN_WRK_NCHG": "Continued working without changes",
    "CN_WRK_WCHG": "Continued working with changes",
    "NWRK": "Not working",
}
# Label of the sum of the two "continued working" categories, which we calculate.
CONTINUED_WORKING = "Continued working"
# The module only covers people aged 50 to 74, so the age groups 15-74, 15+ and 50+ repeat the values of 50-74.
WORK_AGE_GROUP = "Y50-74"
# Euro area aggregate. We drop it: the EU aggregate already covers the region.
WORK_EURO_AREA_CODES = ["EA21"]
# Observation flags we know how to handle (empty: no flag; u: low reliability).
WORK_EXPECTED_FLAGS = {"", "u"}


def run() -> None:
    #
    # Load inputs.
    #
    # Load meadow dataset.
    ds_meadow = paths.load_dataset("pensions")

    # Read tables from meadow dataset.
    tb_arr = ds_meadow.read("aggregate_replacement_ratio")
    tb_work = ds_meadow.read("work_situation_at_pension_start")

    sanity_check_inputs_arr(tb_arr)
    sanity_check_inputs_work(tb_work)

    #
    # Process data.
    #
    tb_arr = process_aggregate_replacement_ratio(tb_arr)
    tb_work = process_work_situation(tb_work)

    sanity_check_outputs_arr(tb_arr)
    sanity_check_outputs_work(tb_work)

    #
    # Save outputs.
    #
    # Initialize a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb_arr, tb_work], default_metadata=ds_meadow.metadata)

    # Save garden dataset.
    ds_garden.save()


def process_aggregate_replacement_ratio(tb: Table) -> Table:
    # Drop the euro area aggregates.
    tb = tb[~tb["geo"].isin(ARR_EURO_AREA_CODES)].reset_index(drop=True)

    # Relabel sex codes, and drop columns that carry no information (one unit; flags are only checked).
    tb["sex"] = tb["sex"].astype(str).map(SEX_LABELS)
    tb = tb.drop(columns=["unit", "flag"], errors="raise")

    # Convert the ratio into a percentage (Eurostat labels the unit "Percentage", but the values are ratios like 0.60).
    tb = tb.rename(columns={"geo": "country", "value": "aggregate_replacement_ratio"}, errors="raise")
    # Round to undo the float noise of the stored ratios (Eurostat publishes two decimals, so whole percentages).
    tb["aggregate_replacement_ratio"] = (tb["aggregate_replacement_ratio"] * 100).round(1)

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb=tb)

    # Drop known broken series (see the .corrections.yml file).
    tb = paths.apply_corrections(tb)

    # Improve table format.
    return tb.format(["country", "year", "sex"], short_name="aggregate_replacement_ratio")


def process_work_situation(tb: Table) -> Table:
    # Keep everyone the module covers (people aged 50 to 74 who receive an old-age pension), and drop the euro area.
    tb = tb[(tb["age"] == WORK_AGE_GROUP) & ~tb["geo"].isin(WORK_EURO_AREA_CODES)].reset_index(drop=True)

    # Drop the estimates that Eurostat flags as having low reliability.
    tb = tb[tb["flag"] != "u"].reset_index(drop=True)

    # Drop the total (100%), and the series that miss a situation, so that every series adds up to 100%.
    tb = drop_total_and_incomplete_series(tb)

    # Relabel codes, and drop columns that carry no information (one age group and one unit; flags are only checked).
    tb["sex"] = tb["sex"].astype(str).map(SEX_LABELS)
    tb["work_situation"] = tb["wsituat"].astype(str).map(WORK_SITUATION_LABELS)
    tb = tb.drop(columns=["wsituat", "age", "unit", "flag"], errors="raise")
    tb = tb.rename(columns={"geo": "country", "value": "share"}, errors="raise")

    # Add everyone who continued working, with or without changes (Eurostat's headline figure).
    tb = add_continued_working(tb)

    # Harmonize country names.
    tb = paths.regions.harmonize_names(tb=tb)

    # Improve table format.
    return tb.format(["country", "year", "sex", "work_situation"], short_name="work_situation_at_pension_start")


def add_continued_working(tb: Table) -> Table:
    """Sum the shares of people who continued working with and without changes."""
    continued = [WORK_SITUATION_LABELS["CN_WRK_NCHG"], WORK_SITUATION_LABELS["CN_WRK_WCHG"]]
    tb_continued = tb[tb["work_situation"].isin(continued)]
    tb_continued = tb_continued.groupby(["country", "year", "sex"], as_index=False, observed=True)["share"].sum()
    tb_continued["work_situation"] = CONTINUED_WORKING
    return pr.concat([tb, tb_continued], ignore_index=True)


def drop_total_and_incomplete_series(tb: Table) -> Table:
    """Drop the total (100%), and every series (country and sex) that misses one of the four work situations.

    A series misses a situation when Eurostat doesn't publish it, or when it has low reliability and we drop it. Its
    shares then add up to less than 100%.
    """
    totals = tb[tb["wsituat"] == "TOTAL"]["value"]
    assert (totals == 100).all(), f"Unexpected totals: {set(totals)}"
    tb = tb[tb["wsituat"] != "TOTAL"].reset_index(drop=True)

    # Count and add up the situations of each series.
    keys = ["geo", "year", "sex"]
    sums = tb.groupby(keys, observed=True)["value"].agg(["sum", "count"]).reset_index()
    complete = sums[sums["count"] == len(WORK_SITUATION_LABELS)]
    assert complete["sum"].between(99.5, 100.5).all(), (
        f"Shares don't add up to 100%: {complete[~complete['sum'].between(99.5, 100.5)]}"
    )
    incomplete = sums[sums["count"] < len(WORK_SITUATION_LABELS)]
    # In the 2023 data, 16 series (country and sex) miss a situation, 3 of them for both sexes.
    assert len(incomplete) <= 16, f"More incomplete series than expected: {incomplete}"

    # Drop the incomplete series.
    return pr.merge(tb, complete[keys], on=keys, how="inner")


def sanity_check_inputs_arr(tb: Table) -> None:
    assert set(tb["sex"]) == set(SEX_LABELS), f"Unexpected sex codes: {set(tb['sex'])}"
    assert set(tb["unit"]) == {"PC"}, f"Unexpected units: {set(tb['unit'])}"
    assert set(tb["flag"]) <= ARR_EXPECTED_FLAGS, (
        f"New observation flags to handle: {set(tb['flag']) - ARR_EXPECTED_FLAGS}"
    )
    assert not tb.duplicated(subset=["geo", "sex", "year"]).any(), "Duplicate (geo, sex, year) rows."
    assert (tb["value"] >= 0).all(), "Negative ratios in the source data."
    # The values are ratios, not percentages: the EU ratio has been between 0.5 and 0.7 in every year.
    eu = tb[(tb["geo"] == "EU27_2020")]
    assert eu["value"].between(0.5, 0.7).all(), f"EU ratio out of the expected range: {eu['value'].tolist()}"
    assert set(ARR_EURO_AREA_CODES) <= set(tb["geo"]), "Euro area codes changed: update ARR_EURO_AREA_CODES."


def sanity_check_inputs_work(tb: Table) -> None:
    assert set(tb["wsituat"]) == set(WORK_SITUATION_LABELS) | {"TOTAL"}, (
        f"Unexpected work situations: {set(tb['wsituat'])}"
    )
    assert set(tb["sex"]) == set(SEX_LABELS), f"Unexpected sex codes: {set(tb['sex'])}"
    assert set(tb["unit"]) == {"PC"}, f"Unexpected units: {set(tb['unit'])}"
    assert set(tb["year"]) == {2023}, f"Unexpected years: {set(tb['year'])}"
    assert set(tb["flag"]) <= WORK_EXPECTED_FLAGS, (
        f"New observation flags to handle: {set(tb['flag']) - WORK_EXPECTED_FLAGS}"
    )
    assert WORK_AGE_GROUP in set(tb["age"]), f"Age group {WORK_AGE_GROUP} is missing."
    assert set(WORK_EURO_AREA_CODES) <= set(tb["geo"]), "Euro area codes changed: update WORK_EURO_AREA_CODES."
    assert tb["value"].between(0, 100).all(), "Shares outside 0-100%."
    # The module only covers people aged 50 to 74, so the age group 15-74 should repeat the values of 50-74.
    keys = ["geo", "year", "wsituat", "sex"]
    tb_50 = tb[tb["age"] == WORK_AGE_GROUP][keys + ["value"]]
    tb_15 = tb[tb["age"] == "Y15-74"][keys + ["value"]]
    tb_both = pr.merge(tb_50, tb_15, on=keys, how="outer", suffixes=("_50", "_15"))
    assert ((tb_both["value_50"] - tb_both["value_15"]).abs() < 1e-6).all(), "Ages 15-74 and 50-74 differ."


def sanity_check_outputs_arr(tb: Table) -> None:
    tb = tb.reset_index()
    column = "aggregate_replacement_ratio"
    # Magnitude: the ratio is now in percent, so the EU value should be between 50% and 70%.
    eu = tb[tb["country"] == "European Union (27)"]
    assert eu[column].between(50, 70).all(), f"EU value out of the expected range: {eu[column].tolist()}"
    assert set(eu["sex"]) == set(SEX_LABELS.values()), "EU aggregate is missing a sex breakdown."
    # Pensions don't exceed about 1.1 times earnings (Turkey, whose ratio is far above that, is dropped).
    assert tb[column].between(10, 110).all(), (
        f"Implausible values: {tb[~tb[column].between(10, 110)][['country', 'year', 'sex', column]]}"
    )
    assert not tb[column].isna().any(), "Missing values in the output."
    assert tb["year"].min() == 2010, f"Unexpected first year: {tb['year'].min()}"
    # Coverage shouldn't shrink: 36 countries plus the EU in the 2026-10-20 release, without Turkey.
    assert tb["country"].nunique() >= 37, f"Fewer countries than expected: {tb['country'].nunique()}"


def sanity_check_outputs_work(tb: Table) -> None:
    tb = tb.reset_index()
    assert set(tb["work_situation"]) == set(WORK_SITUATION_LABELS.values()) | {CONTINUED_WORKING}, (
        f"Unexpected work situations: {set(tb['work_situation'])}"
    )
    assert tb["share"].between(0, 100).all(), "Shares outside 0-100%."
    assert not tb["share"].isna().any(), "Missing values in the output."
    # The EU figures that Eurostat highlights: 64.7% stopped working, 22.4% weren't working, and 13.0% continued.
    eu = tb[(tb["country"] == "European Union (27)") & (tb["sex"] == "both sexes")].set_index("work_situation")["share"]
    assert abs(eu["Stopped working"] - 64.7) < 0.05, f"EU share who stopped working: {eu['Stopped working']}"
    assert abs(eu["Not working"] - 22.4) < 0.05, f"EU share not working: {eu['Not working']}"
    assert abs(eu[CONTINUED_WORKING] - 12.9) < 0.15, f"EU share who continued working: {eu[CONTINUED_WORKING]}"
    # Coverage shouldn't shrink: of the 27 EU countries, Iceland, Norway, Switzerland, and the EU, all but Croatia,
    # Latvia and Slovenia keep every situation for both sexes after dropping the low-reliability estimates.
    assert tb["country"].nunique() >= 28, f"Fewer countries than expected: {tb['country'].nunique()}"
