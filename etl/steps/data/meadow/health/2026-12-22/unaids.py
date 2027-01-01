"""Load a snapshot and create a meadow dataset."""

from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# The country code tells countries apart from places with the same name (e.g. Niger, and Niger State in Nigeria).
column_index = ["country", "country_id", "year", "indicator", "dimension"]


# Labels that UNAIDS gives instead of a number (categorical answers, and '...' for estimates it doesn't publish).
VALUES_ROUNDED_EXPECTED_NAN_VALUES = {
    "epi": {
        "...",
    },
    "gam": {
        "1-Low-income",
        "2-Lower-middle-income",
        "3-Upper-middle-income",
        "4-High-income",
        "Asia and Pacific",
        "Caribbean",
        "Compulsory detention for drug offences",
        "Death penalty",
        "Deport, prohibit short- and/or long-stay and require HIV testing or disclosure for some permits",
        "East and Southern Africa",
        "Eastern Europe and Central Asia",
        "Imprisonment or no penalty specified",
        "Latin America",
        "Latin America and the Caribbean",
        "Laws penalizing same-sex sexual acts have been decriminalized or never existed",
        "Middle East and North Africa",
        "No",
        "Possession of drugs for personal use or drug use and/or consumption are specified as criminal offences",
        "Possession of drugs for personal use or drug use and/or consumption are specified as non-criminal offences",
        "Possession of drugs for personal use or drug use or consumption are not punished by laws or regulations",
        "Prohibit short- and/or long-stay and require HIV testing or disclosure for some permits",
        "Require HIV testing or disclosure for some permits",
        "West and Central Africa",
        "Western and Central Europe and North America",
        "Yes",
        "Yes, for adolescents younger than 12 years",
        "Yes, for adolescents younger than 16 years",
        "Yes, for adolescents younger than 18 years",
    },
    "kpa": {
        "Any criminalization or punitive regulation of sex work",
        "Deport, prohibit short- and/or long-stay and require HIV testing or disclosure for some permits",
        "Laws penalizing same-sex sexual acts have been decriminalized or never existed",
        "No",
        "No restrictions",
        "No specific legislation",
        "No, but prosecutions exist based on general criminal laws",
        "Prohibit short- and/or long-stay and require HIV testing or disclosure for some permits",
        "Require HIV testing or disclosure for some permits",
        "Sex work is not subject to punitive regulations or is not criminalized",
        "Yes",
        "Yes, death penalty",
        "Yes, imprisonment (14 years - life)",
        "Yes, imprisonment (up to 14 years)",
        "Yes, no penalty specified",
    },
}

# Source of the estimates of the current round. Other sources of the epidemic indicators are left over from earlier rounds.
SOURCE_CURRENT_ESTIMATES = "UNAIDS_Estimates_"
# Indicators where the file mixes UNAIDS estimates with figures reported by countries, which aren't comparable.
INDICATORS_ONLY_ESTIMATES = ["COVERAGE_MOTHERS_RECEIVING_ARV", "MOTHERS_NEEDING_ARV_FOR_PMTCT", "MTCT_RATE"]
# Source of the resource needs of the 2021-2026 strategy (US$29 billion in 2025). The file mixes them with an earlier series.
SOURCE_RESOURCE_NEEDS = "UNAIDS_estimates2021"
# Condom use at last high-risk sex in Uganda in 2011, from the DHS.
CONDOM_USE_UGANDA_DHS_2011 = {
    "FEMALES_15_19": 54.3,
    "FEMALES_20_24": 51.6,
    "FEMALES_15_24": 53.2,
    "FEMALES_15_49": 47.4,
    "MALES_15_19": 58.1,
    "MALES_20_24": 69.6,
    "MALES_15_24": 64.2,
    "MALES_15_49": 64.0,
}


def run() -> None:
    #
    # Load inputs.
    #
    short_names = [
        "epi",
        "gam",
        "kpa",
        # "ncpi",
    ]
    tables = []
    for name in short_names:
        paths.log.info(name)
        # Retrieve snapshot.
        short_name = f"unaids_{name}.zip"
        snap = paths.load_snapshot(short_name)

        # Load data from snapshot.
        tb = snap.read_csv()

        #
        # Process data.
        #
        tb = clean_table(tb, name)
        # Format table
        tb = tb.format(column_index, short_name=name)

        # Append current table to list of tables.
        tables.append(tb)

    #
    # Save outputs.
    #
    # Initialize a new meadow dataset.
    ds_meadow = paths.create_dataset(tables=tables)

    # Save meadow dataset.
    ds_meadow.save()


def keep_only_estimates(tb):
    """Remove the figures reported by countries from the indicators that mix them with UNAIDS estimates."""
    mask_estimates = tb["source"] == SOURCE_CURRENT_ESTIMATES
    for indicator_id in INDICATORS_ONLY_ESTIMATES:
        mask = tb["indicator_id"] == indicator_id
        assert (mask & mask_estimates).any(), f"No UNAIDS estimates found for {indicator_id}."
        assert (mask & ~mask_estimates).any(), f"{indicator_id} has only UNAIDS estimates. Is this fix still needed?"
    return tb[~tb["indicator_id"].isin(INDICATORS_ONLY_ESTIMATES) | mask_estimates]


def fix_conflicting_rows_gam(tb):
    """Choose between rows that give different values for the same data point, in no fixed order."""
    # Condom use: the rows with a footnote starting with "Source:" disagree with the surveys they cite (checked against
    # the DHS API), so sort them last.
    mask = (tb["indicator_id"] == "CONDOM_USE") & tb["footnote"].astype("string").str.startswith("Source:").fillna(
        False
    )
    assert mask.any(), "No condom use rows with a 'Source:' footnote. Check if this fix is still needed."
    tb = pr.concat([tb[~mask], tb[mask]], ignore_index=True)

    # Condom use in Uganda in 2011: the file labels two surveys as "2011 DHS" (the DHS and the AIDS Indicator Survey).
    # Keep the values of the DHS (checked against the DHS API).
    mask = (tb["indicator_id"] == "CONDOM_USE") & (tb["country"] == "Uganda") & (tb["year"].astype(int) == 2011)
    for dimension_id, value in CONDOM_USE_UGANDA_DHS_2011.items():
        mask_dimension = mask & (tb["dimension_id"] == dimension_id)
        mask_dhs = mask_dimension & ((tb["value"].astype(float) - value).abs() < 0.01)
        assert mask_dhs.sum() == 1, f"Expected one DHS value of condom use in Uganda in 2011 for {dimension_id}"
        tb = tb[~mask_dimension | mask_dhs]
        mask = mask.loc[tb.index]

    # Resource needs: keep a single series.
    mask = tb["indicator_id"] == "RESOURCE_NEEDS_FT"
    assert (tb.loc[mask, "source"] == SOURCE_RESOURCE_NEEDS).any(), "Series of resource needs not found."
    tb = tb[~mask | (tb["source"] == SOURCE_RESOURCE_NEEDS)]

    # People on ART who started TB preventive treatment: in 2024 the file mixes up to three measures under this name
    # (people on ART, those who started the treatment, and those who started it among people new to ART). Remove 2024.
    mask_2024 = (tb["indicator_id"] == "NUM_ART_INIT_TPT") & (tb["year"].astype(int) == 2024)
    columns = ["country_id", "year", "dimension_id"]
    assert tb.loc[mask_2024, columns].duplicated().any(), "NUM_ART_INIT_TPT has one value per country in 2024. Keep it?"
    tb = tb[~mask_2024]
    assert not tb.loc[tb["indicator_id"] == "NUM_ART_INIT_TPT", columns].duplicated().any(), (
        "NUM_ART_INIT_TPT has several values per country in other years."
    )
    return tb


def clean_table(tb, name):
    """Minor table cleaning."""
    paths.log.info(f"Formatting table {tb.m.short_name}")

    # Rename columns, only keep relevant
    columns = {
        "Indicator": "indicator",
        "Indicator_GId": "indicator_id",
        "Unit": "unit",
        "Subgroup": "dimension",
        "Subgroup_Val_GId": "dimension_id",
        "Area": "country",
        "Area ID": "country_id",
        "Time Period": "year",
        "Source": "source",
        "Data value": "value",
        "Formatted": "value_rounded",
        "Data_Denominator": "data_denominator",
        "Footnote": "footnote",
    }
    tb = tb.rename(columns=columns)[columns.values()]

    # Some codes come with a trailing line break.
    tb["dimension_id"] = tb["dimension_id"].str.strip().copy_metadata(tb["dimension_id"])

    # Sanity check: only one code per indicator
    assert tb.groupby("indicator")["indicator_id"].nunique().max() == 1
    assert tb.groupby("indicator_id")["indicator"].nunique().max() == 1

    # Drop duplicates. The file repeats some rows with the values of earlier rounds, in no fixed order, so sort the
    # current estimates first (also when they are missing: UNAIDS then no longer publishes that estimate).
    tb = tb.sort_values("source", key=lambda s: s != SOURCE_CURRENT_ESTIMATES, kind="stable")
    if name == "epi":
        tb = keep_only_estimates(tb)
    if name == "gam":
        tb = fix_conflicting_rows_gam(tb)
    tb = tb.drop_duplicates(subset=column_index, keep="first")

    # Check NaN values: Check that only expected indicators have NaNs
    # We do this check because we are dropping all NaN values.
    # Note: Some non-NaN values are categorical indicators, whose values are captured in value_rounded.
    labels = set(tb.loc[tb["value"].isna(), "value_rounded"].dropna())
    labels_unexpected = labels - VALUES_ROUNDED_EXPECTED_NAN_VALUES[name]
    assert not labels_unexpected, f"Unexpected labels in rows without a value: {labels_unexpected}"
    tb = tb.dropna(subset=["value"])

    return tb
