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


def test_inheritance_off_shows_field_set_by_chart_etl_layer():
    # An admin chart adopted into ETL: in production the ETL value is the indicator's, on staging the chart's own ETL
    # layer sets it. That layer applies with inheritance off, so the chart shows the new value.
    before = _etl({"selectedEntityNames": ["Africa", "Americas"]})
    after = _etl(
        {"selectedEntityNames": ["Africa", "Americas"]}, chart_config={"selectedEntityNames": ["World", "Americas"]}
    )
    assert masked_etl_edits({}, before, after, inheritance_enabled=False) == []
    # An admin override of the same field still hides it.
    assert masked_etl_edits({"selectedEntityNames": ["Asia"]}, before, after, inheritance_enabled=False) == [
        "`selectedEntityNames` (set in the admin)"
    ]


def test_inheritance_off_still_hides_indicator_only_edit():
    # The chart has its own ETL layer, but it doesn't set the field the indicator's config changed.
    before = _etl({"note": "Old."}, chart_config={"title": "Chart title"})
    after = _etl({"note": "New."}, chart_config={"title": "Chart title"})
    assert masked_etl_edits({}, before, after, inheritance_enabled=False) == [
        "`note` (inheritance is off for this chart)"
    ]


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
