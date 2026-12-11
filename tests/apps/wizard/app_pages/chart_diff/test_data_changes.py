from apps.wizard.app_pages.chart_diff.data_changes import summarize_data_change

ENTITIES = {1: "France", 2: "Norway", 3: "Kosovo"}


def _data(points):
    """Indicator API data from (entity id, year, value) points."""
    return {
        "entities": [e for e, _, _ in points],
        "years": [y for _, y, _ in points],
        "values": [v for _, _, v in points],
    }


def _summary(old, new):
    return summarize_data_change(_data(old), ENTITIES, _data(new), ENTITIES)


def test_new_year_new_entity_and_revision():
    old = [(1, 2000, 10.0), (1, 2001, 20.0), (2, 2000, 5.0), (2, 2001, 8.0)]
    new = [(1, 2000, 10.0), (1, 2001, 22.0), (2, 2000, 4.0), (2, 2001, 8.0), (1, 2002, 30.0), (3, 2002, 1.0)]
    change = _summary(old, new)
    assert (change.years_old, change.years_new) == ((2000, 2001), (2000, 2002))
    assert change.entities_added == ["Kosovo"] and change.entities_removed == []
    assert (change.n_common, change.n_revised, change.n_added, change.n_removed) == (4, 2, 2, 0)
    # Norway's -20% beats France's +10%.
    assert change.largest is not None and (change.largest.entity, change.largest.year) == ("Norway", 2000)
    assert change.describe() == (
        "Years 2000–2001 → 2000–2002 · Entities 2 → 3 (+Kosovo) · 2 of 4 values revised, largest −20% (Norway 2000)"
        " · 2 new values"
    )


def test_float_noise_is_not_a_revision():
    change = _summary([(1, 2000, 0.1 + 0.2)], [(1, 2000, 0.3)])
    assert not change.has_changes
    assert change.describe() == "Same values as in production."


def test_removed_points_and_entities():
    change = _summary([(1, 2000, 1.0), (2, 2000, 2.0)], [(1, 2000, 1.0)])
    assert change.entities_removed == ["Norway"]
    assert change.describe() == "Entities 2 → 1 (−Norway) · 1 value removed"


def test_revisions_without_a_relative_change():
    # From zero, and categorical values: no percentage, show the values instead.
    change = _summary([(1, 2000, 0.0)], [(1, 2000, 3.0)])
    assert change.describe() == "1 of 1 value revised, e.g. 0.0 → 3.0 (France 2000)"
    change = _summary([(1, 2000, "low")], [(1, 2000, "high")])
    assert change.describe() == "1 of 1 value revised, e.g. low → high (France 2000)"


def test_many_new_entities_are_counted():
    old = [(1, 2000, 1.0)]
    new = old + [(100 + i, 2000, 1.0) for i in range(8)]
    assert "(+100, +101, +102, +103, +104 and 3 more)" in _summary(old, new).describe()
