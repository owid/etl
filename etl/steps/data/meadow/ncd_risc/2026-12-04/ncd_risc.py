"""Load the NCD-RisC snapshots and create a meadow dataset, with one table per snapshot."""

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Age-standardized country estimates, one file per NCD-RisC paper (the two BMI files share a paper).
CSV_SNAPSHOTS = [
    "bmi_adults.csv",
    "bmi_children_and_adolescents.csv",
    "diabetes.csv",
    "blood_pressure.csv",
    "hypertension.csv",
    "cholesterol.csv",
    # Global estimates, in the same format as the country files.
    "bmi_adults_world.csv",
    "diabetes_world.csv",
    "blood_pressure_world.csv",
    "hypertension_world.csv",
    "cholesterol_world.csv",
]
# Height comes as a zip holding a single CSV, by single year of age (5 to 19).
HEIGHT_SNAPSHOT = "height_children_and_adolescents.zip"
HEIGHT_FILE = "NCD_RisC_Lancet_2020_height_child_adolescent_country.csv"
# Global height estimates, by single year of age. This file has no country column.
HEIGHT_WORLD_SNAPSHOT = "height_children_and_adolescents_world.csv"


def run() -> None:
    #
    # Load inputs and process data.
    #
    tables = []
    for snapshot_name in CSV_SNAPSHOTS:
        snap = paths.load_snapshot(snapshot_name)
        # The BMI files start with a byte order mark, which "utf-8-sig" strips from the first column name.
        tb = snap.read_csv(encoding="utf-8-sig")
        tb = tb.rename(columns={"Country/Region/World": "country"}, errors="raise")
        tables.append(format_table(tb, keys=["country", "year", "sex"], short_name=snap.metadata.short_name))

    snap = paths.load_snapshot(HEIGHT_SNAPSHOT)
    with snap.extracted() as archive:
        tb = archive.read(HEIGHT_FILE)
    tb = tb.rename(columns={"Country": "country"}, errors="raise")
    tables.append(format_table(tb, keys=["country", "year", "sex", "age_group"], short_name=snap.metadata.short_name))

    snap = paths.load_snapshot(HEIGHT_WORLD_SNAPSHOT)
    tb = snap.read_csv()
    # Name the entity, so the table has the same keys as the country table.
    tb["country"] = "World"
    tables.append(format_table(tb, keys=["country", "year", "sex", "age_group"], short_name=snap.metadata.short_name))

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=tables)
    ds_meadow.save()


def format_table(tb, keys: list[str], short_name: str):
    """Underscore column names, store low-cardinality labels as categories, and set the index."""
    tb = tb.underscore()
    for column in ["country", "sex"]:
        tb[column] = tb[column].astype("category")
    return tb.format(keys, short_name=short_name)
