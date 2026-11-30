from apps.wizard.app_pages.chart_diff.masked_edits import EtlLayers, masked_etl_edits


def _etl(indicator_config=None, chart_config=None, description_short=None):
    return EtlLayers(
        indicator_config=indicator_config or {}, chart_config=chart_config or {}, description_short=description_short
    )


def test_etl_edit_hidden_by_admin_override():
    admin_patch = {"$schema": "x", "id": 1, "slug": "s", "version": 3, "title": "Admin title"}
    before = _etl({"title": "Old ETL title"})
    after = _etl({"title": "New ETL title"})
    assert masked_etl_edits(admin_patch, before, after, inheritance_enabled=True) == ["`title` (set in the admin)"]

    # The admin overrides the title, but ETL didn't change it: an old override, not reported.
    assert masked_etl_edits(admin_patch, after, after, inheritance_enabled=True) == []

    # ETL changed a field the admin doesn't touch: it shows.
    assert masked_etl_edits(admin_patch, _etl({"note": "a"}), _etl({"note": "b"}), inheritance_enabled=True) == []


def test_nested_fields_and_chart_etl_layer():
    admin_patch = {"map": {"colorScale": {"baseColorScheme": "Reds"}}}
    # Different corners of `map`: the ETL edit shows.
    before = _etl(chart_config={"map": {"time": 2020}})
    after = _etl(chart_config={"map": {"time": 2021}})
    assert masked_etl_edits(admin_patch, before, after, inheritance_enabled=True) == []
    # Same leaf, in the chart's own ETL layer.
    before = _etl(chart_config={"map": {"colorScale": {"baseColorScheme": "Blues"}}})
    after = _etl(chart_config={"map": {"colorScale": {"baseColorScheme": "Greens"}}})
    assert masked_etl_edits(admin_patch, before, after, inheritance_enabled=True) == [
        "`map.colorScale.baseColorScheme` (set in the admin)"
    ]


def test_description_short_hidden_by_admin_subtitle():
    before = _etl(description_short="Old.")
    after = _etl(description_short="New.")
    assert masked_etl_edits({"subtitle": "Admin."}, before, after, inheritance_enabled=True) == [
        "`description_short` (the chart sets its own `subtitle` in the admin)"
    ]
    assert masked_etl_edits({}, before, after, inheritance_enabled=True) == []


def test_inheritance_off_hides_indicator_config():
    before = _etl({"note": "Old."})
    after = _etl({"note": "New."})
    assert masked_etl_edits({}, before, after, inheritance_enabled=False) == [
        "`note` (inheritance is off for this chart)"
    ]
    assert masked_etl_edits({}, before, after, inheritance_enabled=True) == []


def test_admin_value_equal_to_new_etl_value_hides_nothing():
    # The same edit made in the admin and in ETL: the chart shows the new value either way.
    before = _etl({"title": "Old."}, description_short="Old.")
    after = _etl({"title": "New."}, description_short="New.")
    assert masked_etl_edits({"title": "New.", "subtitle": "New."}, before, after, inheritance_enabled=True) == []
    assert masked_etl_edits({"title": "New."}, before, after, inheritance_enabled=False) == []


def test_new_chart_reports_only_its_own_etl_layer():
    # No production chart: the indicator's ETL values aren't edits, so a new admin chart with its own title and
    # subtitle isn't flagged.
    after = _etl({"title": "Indicator title"}, description_short="Indicator description.")
    admin_patch = {"title": "Admin title", "subtitle": "Admin subtitle."}
    assert masked_etl_edits(admin_patch, None, after, inheritance_enabled=True) == []
    # The chart's own ETL layer is new, so an admin override of it hides it.
    after = _etl(chart_config={"title": "ETL title", "note": "ETL note"})
    assert masked_etl_edits({"title": "Admin title"}, None, after, inheritance_enabled=True) == [
        "`title` (set in the admin)"
    ]
