"""Load a snapshot and create a meadow dataset.

The snapshot has one row per day of age at death, as returned by CDC WONDER. This step turns WONDER's text (thousands
separators, and markers for hidden or unreliable numbers) into numeric columns.
"""

from owid.catalog import processing as pr

from etl.helpers import PathFinder

paths = PathFinder(__file__)

# Numeric columns. WONDER may add "(Unreliable)" after a rate based on fewer than 20 deaths, or show "Suppressed"
# instead of a count below 10. Neither appears when enough years are combined, so this step expects only numbers.
NUMERIC_COLUMNS = ["deaths", "births", "death_rate"]


def run() -> None:
    #
    # Load inputs.
    #
    snap = paths.load_snapshot("infant_deaths_by_day_of_life.csv")
    tb = snap.read_csv(dtype=str)

    #
    # Process data.
    #
    # Convert numbers.
    for column in NUMERIC_COLUMNS:
        not_numeric = set(tb.loc[~tb[column].str.fullmatch(r"[\d,]+(\.\d+)?"), column])
        assert not not_numeric, f"Unexpected values in {column}: {not_numeric}"
        tb[column] = pr.to_numeric(tb[column].str.replace(",", "", regex=False)).copy_metadata(tb["age_at_death"])

    tb = tb.format(["years", "age_at_death"], short_name=paths.short_name)

    #
    # Save outputs.
    #
    ds_meadow = paths.create_dataset(tables=[tb], default_metadata=snap.metadata)
    ds_meadow.save()
