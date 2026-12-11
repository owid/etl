"""Load the NCD-RisC meadow dataset and create a garden dataset, with one table per risk factor."""

import json

from owid.catalog import Table
from owid.catalog import processing as pr

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Columns to keep from each meadow table, and their new names. Uncertainty intervals and standard errors are left out:
# only the central estimates are needed.
COLUMNS = {
    "bmi_adults": {
        "prevalence_of_bmi_lt_18_5_kg_m2__underweight": "share_underweight",
        "prevalence_of_bmi_18_5_kg_m2_to__lt_20_kg_m2": "share_bmi_18_5_to_20",
        "prevalence_of_bmi_20_kg_m2_to__lt_25_kg_m2": "share_bmi_20_to_25",
        "prevalence_of_bmi_25_kg_m2_to__lt_30_kg_m2": "share_overweight_not_obese",
        "prevalence_of_bmi_gt__30_kg_m2__obesity": "share_obese",
        "prevalence_of_bmi_30_kg_m2_to__lt_35_kg_m2": "share_bmi_30_to_35",
        "prevalence_of_bmi_35_kg_m2_to__lt_40_kg_m2": "share_bmi_35_to_40",
        "prevalence_of_bmi__gt__40_kg_m2__morbid_obesity": "share_morbidly_obese",
    },
    "bmi_children_and_adolescents": {
        "prevalence_of_bmi__lt__2sd__thinness": "share_thin",
        "prevalence_of__2sd__lt__bmi__lt__1sd": "share_bmi_minus_2_to_minus_1_sd",
        "prevalence_of__1sd__lt__bmi__lt__1sd": "share_bmi_minus_1_to_1_sd",
        "prevalence_of_1sd__lt__bmi__lt__2sd": "share_bmi_1_to_2_sd",
        "prevalence_of_bmi__gt__2sd__obesity": "share_obese",
    },
    "height_children_and_adolescents": {
        "mean_height": "mean_height",
    },
    "diabetes": {
        "prevalence_of_diabetes__18plus_years": "share_diabetes",
        "proportion_of_people_with_diabetes_who_were_treated__30plus_years": "share_diabetes_treated",
    },
    "blood_pressure": {
        "mean_systolic_blood_pressure__mmhg": "mean_systolic_blood_pressure",
        "mean_diastolic_blood_pressure__mmhg": "mean_diastolic_blood_pressure",
        "prevalence_of_raised_blood_pressure": "share_raised_blood_pressure",
    },
    "hypertension": {
        "prevalence_of_hypertension": "share_hypertension",
        "proportion_of_diagnosed_hypertension_among_all_hypertension": "share_hypertension_diagnosed",
        "proportion_of_treated_hypertension_among_all_hypertension": "share_hypertension_treated",
        "proportion_of_controlled_hypertension_among_all_hypertension": "share_hypertension_controlled",
        "proportion_of_untreated_stage_2_hypertension_among_all_hypertension": "share_hypertension_untreated_stage_2",
    },
    "cholesterol": {
        "mean_total_cholesterol__mmol_l": "mean_total_cholesterol",
        "mean_non_hdl_cholesterol__mmol_l": "mean_non_hdl_cholesterol",
        "mean_hdl_cholesterol__mmol_l": "mean_hdl_cholesterol",
    },
}

# The source labels sex as men/women for adults and boys/girls for children.
SEX = {"Men": "male", "Women": "female", "Boys": "male", "Girls": "female"}

# Plausible ranges for the indicators that aren't shares (in cm, mmHg, and mmol/L).
RANGES = {
    "mean_height": (80, 200),
    "mean_systolic_blood_pressure": (90, 170),
    "mean_diastolic_blood_pressure": (55, 110),
    "mean_total_cholesterol": (2.5, 7.5),
    "mean_non_hdl_cholesterol": (1.5, 6),
    "mean_hdl_cholesterol": (0.5, 2.5),
}

# Each country appears for every year and sex (and every age, for height): 200 countries in each file.
N_COUNTRIES = 200


def run() -> None:
    #
    # Load inputs.
    #
    ds_meadow = paths.load_dataset("ncd_risc")
    countries = json.loads(paths.country_mapping_path.read_text())

    tables = []
    for table_name, columns in COLUMNS.items():
        tb = ds_meadow.read(table_name)
        sanity_check_inputs(tb, table_name=table_name)

        #
        # Process data.
        #
        # Add the global estimates, where NCD-RisC publishes them in the same form as the country estimates.
        if f"{table_name}_world" in ds_meadow.table_names:
            tb = add_world(tb, tb_world=ds_meadow.read(f"{table_name}_world"), table_name=table_name)

        # Keep the central estimates, with readable names.
        keys = ["country", "year", "sex"] + (["age"] if table_name == "height_children_and_adolescents" else [])
        tb = tb.rename(columns={"age_group": "age", **columns}, errors="ignore")[keys + list(columns.values())]

        # Use the same sex labels in every table.
        tb["sex"] = tb["sex"].astype(str).map(SEX)

        # Harmonize country names. Each table uses only some of the spellings in the mapping, so unused entries are expected.
        tb = paths.regions.harmonize_names(tb, warn_on_unused_countries=False)
        assert set(tb["country"]) <= set(countries.values()), f"{table_name}: some countries weren't harmonized."
        if f"{table_name}_world" in ds_meadow.table_names:
            assert tb["country"].nunique() == N_COUNTRIES + 1, (
                f"{table_name}: expected {N_COUNTRIES} countries and World."
            )

        # The source gives shares as fractions: convert them to percentages.
        for column in [c for c in tb.columns if c.startswith("share_")]:
            tb[column] *= 100

        if table_name == "bmi_adults":
            tb = add_adult_weight_groups(tb)

        sanity_check_outputs(tb, table_name=table_name)
        tables.append(tb.format(keys, short_name=table_name))

    #
    # Save outputs.
    #
    ds_garden = paths.create_dataset(tables=tables, default_metadata=ds_meadow.metadata)
    ds_garden.save()


def add_world(tb: Table, tb_world: Table, table_name: str) -> Table:
    """Append the global rows to the country table, keeping a single origin per column."""
    assert set(tb_world["country"].astype(str)) <= {"World", "Global"}, (
        f"{table_name}: unexpected entities in the world file."
    )
    assert set(tb_world["year"]) == set(tb["year"]), f"{table_name}: the world file covers different years."
    origins = {column: tb[column].metadata.origins for column in COLUMNS[table_name]}
    tb = pr.concat([tb, tb_world], ignore_index=True)
    # Both files come from the same paper, so keep only the country file's origin, to avoid citing the paper twice.
    for column, column_origins in origins.items():
        tb[column].metadata.origins = column_origins
    return tb


def add_adult_weight_groups(tb: Table) -> Table:
    """Add the shares with a healthy weight (BMI 18.5 to below 25) and with overweight or obesity (BMI 25 or above)."""
    tb["share_healthy_weight"] = tb["share_bmi_18_5_to_20"] + tb["share_bmi_20_to_25"]
    tb["share_overweight_or_obese"] = tb["share_overweight_not_obese"] + tb["share_obese"]
    return tb


def sanity_check_inputs(tb: Table, table_name: str) -> None:
    assert tb["country"].nunique() == N_COUNTRIES, f"{table_name}: expected {N_COUNTRIES} countries."
    assert set(tb["sex"].astype(str)) <= set(SEX), f"{table_name}: unexpected sex labels {set(tb['sex'].astype(str))}."
    missing = set(COLUMNS[table_name]) - set(tb.columns)
    assert not missing, f"{table_name}: columns missing from the source, it may have changed: {missing}"
    assert tb[list(COLUMNS[table_name])].notna().all().all(), f"{table_name}: missing values in the central estimates."
    # The diabetes and hypertension files carry a single age label, so dropping that column loses nothing.
    if "age" in tb.columns:
        assert tb["age"].nunique() == 1, f"{table_name}: expected a single age-standardized age group."


def sanity_check_outputs(tb: Table, table_name: str) -> None:
    keys = [c for c in ["country", "year", "sex", "age"] if c in tb.columns]
    assert not tb.duplicated(subset=keys).any(), f"{table_name}: duplicate rows after harmonizing countries."
    assert set(tb["sex"]) == {"female", "male"}, f"{table_name}: expected both sexes."
    for column in tb.columns.drop(keys):
        if column.startswith("share_"):
            assert tb[column].between(0, 100).all(), f"{table_name}: {column} is outside 0-100%."
        else:
            low, high = RANGES[column]
            assert tb[column].between(low, high).all(), f"{table_name}: {column} is outside {low}-{high}."

    # BMI categories that don't overlap must cover everyone.
    groups = {
        "bmi_adults": [
            "share_underweight",
            "share_bmi_18_5_to_20",
            "share_bmi_20_to_25",
            "share_overweight_not_obese",
            "share_obese",
        ],
        "bmi_children_and_adolescents": [
            "share_thin",
            "share_bmi_minus_2_to_minus_1_sd",
            "share_bmi_minus_1_to_1_sd",
            "share_bmi_1_to_2_sd",
            "share_obese",
        ],
    }
    if table_name in groups:
        total = tb[groups[table_name]].sum(axis=1)
        assert ((total - 100).abs() < 0.5).all(), (
            f"{table_name}: BMI categories don't add up to 100% ({total.min()}-{total.max()})."
        )
    if table_name == "bmi_adults":
        obese = tb[["share_bmi_30_to_35", "share_bmi_35_to_40", "share_morbidly_obese"]].sum(axis=1)
        assert ((obese - tb["share_obese"]).abs() < 0.5).all(), (
            "bmi_adults: obesity subgroups don't add up to the obesity share."
        )
