import pandas as pd
import pytest

from apps.wizard.app_pages.chart_diff.data_changes import format_value, summarize_data_change

ENTITIES = {1: "France", 2: "Norway", 3: "Kosovo"}


def _data(points):
    """Indicator API data from (entity id, year, value) points."""
    return {
        "entities": [e for e, _, _ in points],
        "years": [y for _, y, _ in points],
        "values": [v for _, _, v in points],
    }


def _metadata(**display):
    return {
        "dimensions": {"entities": {"values": [{"id": i, "name": name} for i, name in ENTITIES.items()]}},
        "display": display,
    }


def _summary(old, new):
    return summarize_data_change(_data(old), _metadata(), _data(new), _metadata())


def test_new_year_new_entity_and_revision():
    old = [(1, 2000, 10.0), (1, 2001, 20.0), (2, 2000, 5.0), (2, 2001, 8.0)]
    new = [(1, 2000, 10.0), (1, 2001, 22.0), (2, 2000, 4.0), (2, 2001, 8.0), (1, 2002, 30.0), (3, 2002, 1.0)]
    change = _summary(old, new)
    assert (change.years_old, change.years_new) == ((2000, 2001), (2000, 2002))
    assert change.has_new_years
    assert change.entities_added == ["Kosovo"] and change.entities_removed == []
    assert change.entities_in_new_years == ["France", "Kosovo"]
    assert (change.n_common, change.n_revised, change.n_added, change.n_removed) == (4, 2, 2, 0)
    # Norway's change is an eighth of its largest value, and France's a fifteenth.
    assert [(r.entity, r.year) for r in change.largest_revisions] == [("Norway", 2000), ("France", 2001)]
    assert change.describe() == (
        "Years 2000–2001 → 2000–2002 · Entities 2 → 3 (+Kosovo)"
        " · 2 of 4 values revised, largest in Norway 2000: 5 → 4 (−20%) · 2 new values"
    )


def test_largest_revision_is_the_one_that_moves_the_chart_the_most():
    # Norway's value went up fiftyfold, but from almost nothing: on a chart, only France's line moves.
    old = [(1, 2000, 100.0), (1, 2001, 80.0), (2, 2000, 0.001), (2, 2001, 100.0)]
    new = [(1, 2000, 100.0), (1, 2001, 60.0), (2, 2000, 0.05), (2, 2001, 100.0)]
    change = _summary(old, new)
    assert [(r.entity, r.year) for r in change.largest_revisions] == [("France", 2001), ("Norway", 2000)]
    assert [r.value_range for r in change.largest_revisions] == [(60.0, 100.0), (0.001, 100.0)]
    assert (change.n_revised, change.n_revised_notably) == (2, 1)
    assert [r.n_revised for r in change.largest_revisions] == [1, 1]


def test_every_entity_with_revisions_is_listed_with_how_many_it_has():
    old = [(i, year, 10.0) for i in range(1, 9) for year in (2000, 2001, 2002)]
    # Entity 1 has a revision, entity 2 has two... and the last ones have all of them
    new = [(i, year, 10.0 + (i if year - 2000 < i else 0)) for i, year, _ in old]
    change = _summary(old, new)
    assert [r.n_revised for r in change.largest_revisions] == [3, 3, 3, 3, 3, 3, 2, 1]


def test_float_noise_is_not_a_revision():
    change = _summary([(1, 2000, 0.1 + 0.2)], [(1, 2000, 0.3)])
    assert not change.has_changes
    assert change.describe() == "Same values as in production."


def test_removed_points_and_entities():
    old = [(1, 2000, 1.0), (1, 2001, 1.0), (2, 2000, 2.0)]
    change = _summary(old, [(1, 2000, 1.0)])
    assert change.entities_removed == ["Norway"]
    assert (change.n_removed, change.n_removed_in_kept_entities) == (2, 1)
    assert not change.has_new_years
    assert change.describe() == "Years 2000–2001 → 2000 · Entities 2 → 1 (−Norway) · 2 values removed"


def test_revisions_without_a_relative_change():
    # From zero, more than tenfold, and categorical values: a percentage would say little or nothing.
    change = _summary([(1, 2000, 0.0)], [(1, 2000, 3.0)])
    assert change.describe() == "1 of 1 value revised, largest in France 2000: 0 → 3"
    change = _summary([(1, 2000, 0.1)], [(1, 2000, 30.0)])
    assert change.describe() == "1 of 1 value revised, largest in France 2000: 0.1 → 30 (×300)"
    change = _summary([(1, 2000, "low")], [(1, 2000, "high")])
    assert change.describe() == "1 of 1 value revised, largest in France 2000: low → high"
    assert change.largest_revisions[0].value_range is None


def test_many_new_entities_are_counted():
    old = [(1, 2000, 1.0)]
    new = old + [(100 + i, 2000, 1.0) for i in range(8)]
    assert "(+100, +101, +102, +103, +104 and 3 more)" in _summary(old, new).describe()


def test_dates_are_compared_as_dates():
    # Points are stored as days since the first date of each version, so the same number is a different day.
    old = _data([(1, 0, 5.0), (1, 31, 6.0)])  # Feb and Mar 2020
    new = _data([(1, 0, 4.0), (1, 31, 5.0), (1, 60, 7.0)])  # Jan, Feb and Mar 2020
    change = summarize_data_change(
        old,
        _metadata(timeInterval="month", zeroDay="2020-02-01"),
        new,
        _metadata(timeInterval="month", zeroDay="2020-01-01"),
    )
    assert change.years_new == (pd.Timestamp("2020-01-01"), pd.Timestamp("2020-03-01"))
    assert (change.n_common, change.n_revised, change.n_added) == (1, 0, 2)
    assert change.describe().startswith("Dates Feb 2020 to Mar 2020 → Jan 2020 to Mar 2020 · ")


def test_no_data():
    change = _summary([], [(1, 2000, 1.0)])
    assert (change.years_old, change.years_new) == (None, (2000, 2000))
    assert change.describe() == "Years none → 2000 · Entities 0 → 1 (+France) · 1 new value"


@pytest.mark.parametrize(
    "value, text",
    [(1234567.4, "1,234,567"), (4.10000001, "4.1"), (0.000123456, "0.000123"), (0, "0"), (-12.345, "-12.3")],
)
def test_format_value(value, text):
    assert format_value(value) == text


@pytest.mark.parametrize(
    "old, new, shown",
    [
        (125.69, 97.21, ("126", "97.2")),
        (1000.12, 1000.18, ("1,000.12", "1,000.18")),
        # Not 49.2 and 49.3, which is five times the difference
        (49.24, 49.26, ("49.24", "49.26")),
        ("High", 3, ("High", "3")),
    ],
)
def test_values_get_enough_digits_to_see_how_much_they_differ(old, new, shown):
    change = _summary([(1, 2000, old)], [(1, 2000, new)])
    assert change.largest is not None
    assert change.largest.describe_values() == shown
