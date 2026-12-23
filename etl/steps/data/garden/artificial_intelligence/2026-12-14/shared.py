from owid.catalog import Table


def preprocess_data(tb: Table, index_columns: list, pivot_column: str, value_column: str) -> Table:
    """
    Preprocesses the input data by creating a pivot table and renaming group entries.

    Args:
        tb (Table): The input table containing the data to preprocess.
        index_columns (list): A list of column names to use as the index in the pivot table.
        pivot_column (str): The column name to pivot on.
        value_column (str): The column name containing the values for the pivot table.

    Returns:
        Table: A preprocessed table with a pivot table format and renamed group entries.
    """
    # Create a pivot table for each demographic group
    pivot_tb = tb.pivot(
        index=index_columns,
        columns=pivot_column,
        values=value_column,
    ).reset_index()

    pivot_tb = pivot_tb.rename_axis(None, axis=1)
    rename_entries = {
        "18-29": "Ages 18-29",
        "30-44": "Ages 30-44",
        "45-64": "Ages 45-64",
        "65+": "Ages 65+",
        "Male": "Men",
        "Female": "Women",
        "2-year": "2-year post-secondary education",
        "4-year": "4-year post-secondary education",
        "High school graduate": "High school graduates",
        "No HS": "No high school education",
        "Post-grad": "Post-graduate education",
    }
    pivot_tb["group"] = pivot_tb["group"].replace(rename_entries)

    return pivot_tb


def sanity_check_outputs(tb: Table, expected_groups: set, expected_columns: set) -> None:
    """Check the pivoted survey table: the expected groups and answers, complete waves, and shares that add up to 100%."""
    groups = set(tb["group"])
    assert groups == expected_groups, f"Unexpected groups: {groups ^ expected_groups}"
    columns = set(tb.columns) - {"group", "date"}
    assert columns == expected_columns, f"Unexpected answer columns: {columns ^ expected_columns}"
    values = tb[sorted(expected_columns)]
    assert values.notna().all().all(), "Some group-waves are missing an answer share."
    assert ((values >= 0) & (values <= 100)).all().all(), "Answer shares outside [0, 100]."
    sums = values.sum(axis=1)
    assert ((sums - 100).abs() < 0.01).all(), (
        f"Shares don't add up to 100% in {int(((sums - 100).abs() >= 0.01).sum())} rows."
    )
    # Every group has the same waves.
    waves = tb.groupby("group")["date"].nunique()
    assert waves.nunique() == 1, f"Groups cover different numbers of waves: {waves.to_dict()}"
