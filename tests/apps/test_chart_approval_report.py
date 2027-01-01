"""`etl approve --report`: what changed in each chart, and whether a reader sees it when the chart opens."""

import datetime as dt
import json
import time
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from apps.chart_approval import cli, config_utils, report
from apps.chart_approval.report import HIDDEN, UNCHANGED, VISIBLE, ChartReport, compare_chart, describe

SCHEMA = {
    "properties": {
        "tab": {"default": "chart"},
        "chartTypes": {"default": ["LineChart", "DiscreteBar"]},
        "hasMapTab": {"default": False},
        "minTime": {"default": "earliest"},
        "maxTime": {"default": "latest"},
    }
}
CODES = {"Atlantis": "ATL", "Borduria": "BRD", "Syldavia": "SYL", "All countries": None}


class FakeAPI:
    """One environment's indicators: {id: (rows of (entity, year, value), extra metadata)}."""

    def __init__(self, name, indicators):
        self.name = name
        self.indicators = indicators

    def indicator_data_url(self, variable_id):
        return f"https://{self.name}.example/{variable_id}.data.json"

    def indicator_metadata_url(self, variable_id):
        return f"https://{self.name}.example/{variable_id}.metadata.json"


@pytest.fixture
def compare(monkeypatch):
    """Compare a chart between a fictional staging and production."""

    def run(staging, production, new, old, undecided=()):
        apis = {"staging": FakeAPI("staging", new), "production": FakeAPI("production", old)}

        def get(url, **_):
            host, name = url.removeprefix("https://").split("/")
            rows, metadata = apis[host.split(".")[0]].indicators[int(name.split(".")[0])]
            entities = sorted({e for e, _, _ in rows})
            if name.endswith(".data.json"):
                body = {
                    "entities": [entities.index(e) for e, _, _ in rows],
                    "years": [y for _, y, _ in rows],
                    "values": [v for _, _, v in rows],
                }
            else:
                values = [{"id": i, "name": e, "code": CODES.get(e)} for i, e in enumerate(entities)]
                body = {"name": "Output", "dimensions": {"entities": {"values": values}}} | metadata
            return SimpleNamespace(raise_for_status=lambda: None, json=lambda: body)

        fake = SimpleNamespace(get=get)
        monkeypatch.setattr(report, "http_session", fake)
        monkeypatch.setattr(config_utils, "http_session", fake)
        monkeypatch.setattr(config_utils, "_schema", lambda url: SCHEMA)
        config_utils.get_indicator_metadata.cache_clear()
        report.load_indicator.cache_clear()
        empty = ChartReport(chart_id=1, slug="output", title="Output", draft=False, undecided=list(undecided))
        return compare_chart(empty, staging, production, apis["staging"], apis["production"])  # ty: ignore

    return run


def chart(variable_ids, **config):
    """A chart config with the given y indicators (or (property, id) pairs)."""
    pairs = [v if isinstance(v, tuple) else ("y", v) for v in variable_ids]
    return {
        "$schema": "https://schema.example/013.json",
        "subtitle": "Output per year.",
        "selectedEntityNames": ["Atlantis"],
        "dimensions": [{"property": p, "variableId": v} for p, v in pairs],
    } | config


def test_new_ids_with_the_same_data_are_unchanged(compare):
    rows = [("Atlantis", 2020, 10.0), ("Atlantis", 2021, 11.0)]
    r = compare(chart([2]), chart([1]), {2: (rows, {})}, {1: (rows, {})})
    assert (r.status, r.settings, r.values) == (UNCHANGED, [], [])


def test_a_line_chart_shows_only_the_selected_entities(compare):
    old = [("Atlantis", 2020, 10.0), ("Borduria", 2020, 20.0)]
    r = compare(chart([2]), chart([1]), {2: ([old[0], ("Borduria", 2020, 25.0)], {})}, {1: (old, {})})
    assert r.status == HIDDEN
    assert describe(r) == ["Borduria 2020: +25%"]

    r = compare(chart([2]), chart([1]), {2: ([("Atlantis", 2020, 12.0), old[1]], {})}, {1: (old, {})})
    assert r.status == VISIBLE
    assert [(v.entity, v.largest_pct, v.in_view) for v in r.values] == [("Atlantis", pytest.approx(20), True)]


def test_years_outside_the_opening_range_are_hidden(compare):
    old = [("Atlantis", y, 10.0) for y in (2000, 2001, 2002, 2010)]
    new = [("Atlantis", 2010, 10.0)]
    r = compare(chart([2], minTime=2010), chart([1], minTime=2010), {2: (new, {})}, {1: (old, {})})
    assert r.status == HIDDEN
    assert [(v.kind, v.years, v.n) for v in r.values] == [("removed", "2000 to 2002", 3)]


@pytest.mark.parametrize(("chart_type", "status"), [("StackedBar", HIDDEN), ("LineChart", VISIBLE)])
def test_a_stack_does_not_draw_a_year_that_lacks_a_part(compare, chart_type, status):
    """The new year has only one of the two parts: a stack leaves it out, and a line chart draws it."""
    first, second = [("Atlantis", 2020, 10.0)], [("Atlantis", 2020, 20.0)]
    config = {"chartTypes": [chart_type]}
    r = compare(
        chart([3, 4], **config),
        chart([1, 2], **config),
        {3: ([*first, ("Atlantis", 2021, 11.0)], {}), 4: (second, {})},
        {1: (first, {}), 2: (second, {})},
    )
    assert r.status == status


def test_a_stacked_area_fills_gaps_inside_a_series(compare):
    part = [("Atlantis", y, 5.0) for y in (2020, 2022)]
    whole = [("Atlantis", y, 10.0) for y in (2020, 2021, 2022)]
    changed = [*whole[:1], ("Atlantis", 2021, 13.0), *whole[2:]]
    for chart_type, status in (("StackedArea", VISIBLE), ("StackedBar", HIDDEN)):
        config = {"chartTypes": [chart_type]}
        r = compare(
            chart([3, 4], **config),
            chart([1, 2], **config),
            {3: (changed, {}), 4: (part, {})},
            {1: (whole, {}), 2: (part, {})},
        )
        assert r.status == status, chart_type


def test_a_stack_of_long_daily_series_is_quick():
    days = range(5000)
    drawn = {i: {("Atlantis", t): 1.0 for t in days if t >= i} for i in range(3)}
    # CPU time, so that a busy CI machine doesn't fail the test
    start = time.process_time()
    complete = report._complete_stacks(drawn, interpolated=True)
    # Scanning a series again for each of its points takes many seconds
    assert time.process_time() - start < 1
    assert all(min(t for _, t in points) == 2 for points in complete.values())


def test_bars_show_only_the_latest_year_within_the_tolerance(compare):
    config = {"chartTypes": ["DiscreteBar"], "selectedEntityNames": ["Atlantis", "Borduria"]}
    metadata = {"display": {"tolerance": 1}}
    old = [("Atlantis", 2020, 1.0), ("Atlantis", 2022, 10.0), ("Borduria", 2021, 20.0), ("Syldavia", 2023, 5.0)]
    # An earlier year changes, and Borduria gets a value of its own for the year shown
    new = [
        ("Atlantis", 2020, 2.0),
        ("Atlantis", 2022, 10.0),
        ("Borduria", 2021, 20.0),
        ("Borduria", 2022, 22.0),
        old[3],
    ]
    r = compare(chart([2], **config), chart([1], **config), {2: (new, metadata)}, {1: (old, metadata)})
    assert r.status == VISIBLE
    assert [(v.entity, v.years, v.in_view) for v in r.values] == [
        ("Borduria", "2022 (was 2021)", True),
        ("Atlantis", "2020", False),
    ]


def test_a_new_latest_year_moves_a_view_of_one_year(compare):
    config = {"chartTypes": ["DiscreteBar"]}
    old = [("Atlantis", 2021, 10.0)]
    r = compare(
        chart([2], **config), chart([1], **config), {2: ([*old, ("Atlantis", 2022, 10.05)], {})}, {1: (old, {})}
    )
    assert r.opens_on == "2022 instead of 2021"
    assert r.status == VISIBLE and not r.is_small


MAP = {
    "tab": "map",
    "hasMapTab": True,
    "map": {"colorScale": {"binningStrategy": "manual", "customNumericValues": [0, 10, 20, 1]}},
}


def test_a_map_shows_every_country_at_one_time_and_no_aggregate(compare):
    old = [("Borduria", 2020, 5.0), ("Borduria", 2021, 5.0), ("Syldavia", 2021, 9.0), ("All countries", 2021, 14.0)]
    hidden = [("Borduria", 2020, 6.0), *old[1:3], ("All countries", 2021, 19.0)]
    r = compare(chart([2], **MAP), chart([1], **MAP), {2: (hidden, {})}, {1: (old, {})})
    assert r.status == HIDDEN

    r = compare(
        chart([2], **MAP), chart([1], **MAP), {2: ([*old[:2], ("Syldavia", 2021, 11.0), old[3]], {})}, {1: (old, {})}
    )
    assert r.status == VISIBLE
    assert r.map_color_changes == ["Syldavia"]
    assert "1 countries change color: Syldavia" in describe(r)

    r = compare(
        chart([2], **MAP), chart([1], **MAP), {2: ([*old[:2], ("Syldavia", 2021, 9.05), old[3]], {})}, {1: (old, {})}
    )
    assert r.map_color_changes == [] and r.is_small
    assert "No country changes color" in describe(r)


def test_a_map_draws_the_indicator_its_settings_name(compare):
    """`map.columnSlug` names it by its id, which an update changes."""

    def mapped(ids, position):
        return chart(ids, **MAP | {"map": {**MAP["map"], "columnSlug": str(ids[position])}})  # ty: ignore

    first, second = [("Syldavia", 2021, 9.0)], [("Borduria", 2021, 5.0)]
    old = {1: (first, {}), 2: (second, {})}
    r = compare(mapped([3, 4], 1), mapped([1, 2], 1), {3: (first, {}), 4: (second, {})}, old)
    assert r.status == UNCHANGED
    r = compare(mapped([3, 4], 1), mapped([1, 2], 1), {3: (first, {}), 4: ([("Borduria", 2021, 15.0)], {})}, old)
    assert r.status == VISIBLE and r.map_color_changes == ["Borduria"]
    r = compare(mapped([3, 4], 1), mapped([1, 2], 1), {3: ([("Syldavia", 2021, 15.0)], {}), 4: (second, {})}, old)
    assert r.status == HIDDEN and r.map_color_changes == []
    # The map moved to the other indicator, which `etl approve` compares too, with the same cleaned config
    r = compare(mapped([3, 4], 0), mapped([1, 2], 1), {3: (first, {}), 4: (second, {})}, old)
    assert r.status == VISIBLE and [s.field for s in r.settings] == ["map.indicatorPosition"]


@pytest.mark.parametrize("edges", [[0, 10, 20, 30], [0, 10, 20, 1]])
def test_the_outer_color_bins_take_the_values_beyond_their_edges(edges):
    """The last edge can be a placeholder, below the others."""
    settings = {"colorScale": {"binningStrategy": "manual", "customNumericValues": edges}}
    assert [report.map_bin(v, settings) for v in (-5, 0.5, 10, 15, 25, 500)] == [0, 0, 0, 1, 2, 2]
    assert report.map_bin("High", settings) == "High"


def test_automatic_map_bins_cannot_be_told(compare):
    """The bins follow from every value, so a change outside the opening view can still recolor it."""
    automatic = MAP | {"map": {}}
    old = [("Borduria", 2020, 5.0), ("Borduria", 2021, 5.0)]
    r = compare(
        chart([2], **automatic), chart([1], **automatic), {2: ([("Borduria", 2020, 500.0), old[1]], {})}, {1: (old, {})}
    )
    assert r.status == VISIBLE
    assert r.undecided == ["the map's color bins are automatic, so a change in any value can move them"]


def test_a_scatter_plot_opens_on_the_last_year_with_both_axes(compare):
    config = {"chartTypes": ["ScatterPlot"], "minTime": "latest"}
    x = ([("Borduria", y, 100.0) for y in (2019, 2020, 2021)], {})
    old = [("Borduria", 2019, 1.0), ("Borduria", 2020, 2.0)]
    charts = chart([("y", 2), ("x", 3)], **config), chart([("y", 1), ("x", 3)], **config)
    r = compare(*charts, {2: ([old[0], ("Borduria", 2020, 3.0)], {}), 3: x}, {1: (old, {}), 3: x})
    assert r.status == VISIBLE
    r = compare(*charts, {2: ([("Borduria", 2019, 4.0), old[1]], {}), 3: x}, {1: (old, {}), 3: x})
    assert r.status == HIDDEN


def test_a_scatter_plot_over_time_leaves_out_the_years_before_it(compare):
    config = {"chartTypes": ["ScatterPlot"], "minTime": 2019}
    x = ([("Borduria", y, 100.0) for y in (2010, 2019, 2020)], {})
    old = [("Borduria", y, 1.0) for y in (2010, 2019, 2020)]
    charts = chart([("y", 2), ("x", 3)], **config), chart([("y", 1), ("x", 3)], **config)
    for year, status in ((2010, HIDDEN), (2019, VISIBLE)):
        new = [(e, y, 2.0 if y == year else v) for e, y, v in old]
        assert compare(*charts, {2: (new, {}), 3: x}, {1: (old, {}), 3: x}).status == status


def test_an_undecided_opening_view_counts_as_visible_only_when_something_changed(compare):
    config = {"selectedEntityNames": []}
    old = [("Atlantis", 2020, 10.0)]
    r = compare(chart([2], **config), chart([1], **config), {2: ([("Atlantis", 2020, 11.0)], {})}, {1: (old, {})})
    assert r.status == VISIBLE
    assert [v.in_view for v in r.values] == [None]
    assert describe(r)[0].startswith("Can't tell what it shows: no entity is selected")
    r = compare(chart([2], **config), chart([1], **config), {2: (old, {})}, {1: (old, {})})
    assert r.status == UNCHANGED


def test_a_chart_published_on_one_side_only_is_not_called_unchanged(compare):
    rows = ([("Atlantis", 2020, 10.0)], {})
    r = compare(chart([2]), chart([1]), {2: rows}, {1: rows}, undecided=[cli.PUBLICATION_DIFFERS])
    assert r.status == VISIBLE and r.undecided == [cli.PUBLICATION_DIFFERS]
    assert report.to_json([r], "staging", "production", True, [])["unchanged"] == []


def test_a_different_set_of_indicators_is_not_called_unchanged(compare):
    rows = ([("Atlantis", 2020, 10.0)], {})
    r = compare(chart([2, 3]), chart([1]), {2: rows, 3: rows}, {1: rows})
    assert r.status == VISIBLE and r.undecided


def test_settings_and_texts(compare):
    rows = ([("Atlantis", 2020, 10.0)], {})
    r = compare(chart([2], originUrl="/new"), chart([1], originUrl="/old"), {2: rows}, {1: rows})
    assert r.status == HIDDEN
    r = compare(chart([2], note="New note"), chart([1]), {2: rows}, {1: rows})
    assert r.status == VISIBLE
    assert describe(r) == ["note: (not set) → New note"]
    # A map's settings don't show in a chart that opens as a line
    r = compare(chart([2], map={"time": 2019}), chart([1]), {2: rows}, {1: rows})
    assert r.status == HIDDEN


def test_the_unit_comes_from_the_indicator(compare):
    rows = [("Atlantis", 2020, 10.0)]
    r = compare(
        chart([2]), chart([1]), {2: (rows, {"unit": "constant 2024 US$"})}, {1: (rows, {"unit": "constant 2023 US$"})}
    )
    assert [(s.field, s.old, s.new) for s in r.settings] == [
        ("dimensions[0].display.unit", "constant 2023 US$", "constant 2024 US$")
    ]


def test_days_are_shown_as_dates(compare):
    """Each indicator counts days from its own day zero, and chart settings from Grapher's."""
    old = {"display": {"yearIsDay": True, "zeroDay": "2021-01-01"}}
    new = {"display": {"yearIsDay": True, "zeroDay": "2021-01-02"}}
    r = compare(chart([2]), chart([1]), {2: ([("Atlantis", 0, 11.0)], new)}, {1: ([("Atlantis", 1, 10.0)], old)})
    assert [(v.entity, v.kind, v.years) for v in r.values] == [("Atlantis", "changed", "2021-01-02")]


def test_a_long_list_says_what_it_leaves_out(compare):
    entities = [f"Land {i}" for i in range(9)]
    old, new = ([(e, 2020, v) for e in entities] for v in (10.0, 11.0))
    r = compare(
        chart([2], selectedEntityNames=entities),
        chart([1], selectedEntityNames=entities),
        {2: (new, {})},
        {1: (old, {})},
    )
    assert describe(r)[-1] == "And 5 more changes, in 5 entities (all in the JSON file)"


# The report as a whole


def diff(chart_id, relevance=0.0, draft=False, change_types=("config",), error=None, reviewed=False):
    chart = SimpleNamespace(config={"title": f"Chart {chart_id}"}, slug=f"chart-{chart_id}", published=not draft)
    return SimpleNamespace(
        chart_id=chart_id,
        slug=chart.slug,
        source_chart=chart,
        target_chart=chart,
        is_draft=draft,
        is_new=False,
        is_reviewed=reviewed,
        change_types=list(change_types),
        masked_etl_edits=[],
        error=error,
        in_conflict=False,
        publication_edited=False,
        tags_edited=False,
        latest_update=dt.datetime(2030, 1, chart_id),
        scores=SimpleNamespace(relevance=relevance, chart_views=relevance * 10, num_articles=0),
    )


@pytest.fixture
def run_report(monkeypatch, tmp_path):
    def run(diffs, status=UNCHANGED, is_copy=False, live=None):
        target = SimpleNamespace(
            env=SimpleNamespace(engine=None), api=None, is_copy=is_copy, fallback_reason="locked" if is_copy else None
        )
        monkeypatch.setattr(cli, "get_target", lambda _: target)
        monkeypatch.setattr(cli, "OWID_ENV", SimpleNamespace(engine=None, name="staging-site-test"))
        monkeypatch.setattr(cli, "get_chart_diffs_from_grapher", lambda *_: {d.chart_id: d for d in diffs})
        monkeypatch.setattr(cli, "check_live_config", lambda config, slug, published: live)

        def fake_compare(chart_report, *args, **kwargs):
            chart_report.status = status
            return chart_report

        monkeypatch.setattr(cli, "compare_chart", fake_compare)
        path = tmp_path / "charts.md"
        result = CliRunner().invoke(cli.cli, ["--report", str(path)], catch_exceptions=False)
        assert result.exit_code == 0, result.output
        return path.read_text(), json.loads(path.with_suffix(".json").read_text())

    return run


def test_charts_come_in_the_order_of_chart_diff(run_report):
    diffs = [
        diff(1, draft=True, error="broken"),
        diff(2, relevance=0.2),
        diff(3, relevance=0.9),
        diff(4, draft=True),
        diff(5, relevance=1.0, change_types=["data"]),
        diff(6, relevance=1.0, reviewed=True),
    ]
    text, data = run_report(diffs)
    # By relevance, then drafts (the one with an error first), and last what the page hides by default
    assert [c["chart_id"] for c in data["charts"]] == [3, 2, 1, 4, 5]
    assert data["order_is_exact"] and "approximate" not in text
    assert "Chart Diff hides these by default, since only their data or metadata changed: chart-5." in text


def test_the_order_is_called_approximate_without_scores(run_report):
    text, data = run_report([diff(1), diff(2)])
    assert not data["order_is_exact"]
    assert "**The order is approximate**" in text


def test_only_unchanged_charts_current_on_production_can_be_approved(run_report):
    _, data = run_report([diff(1), diff(2)], status=HIDDEN)
    assert data["unchanged"] == []
    _, data = run_report([diff(1), diff(2)])
    assert sorted(data["unchanged"]) == [1, 2]
    unchecked = cli.LiveCheck(None, "not checked against the live site: timeout")
    text, data = run_report([diff(1), diff(2)], is_copy=True, live=unchecked)
    assert data["unchanged"] == []
    assert "a copy of production" in text and "not checked against the live site: timeout" in text


def test_from_report_approves_only_its_unchanged_charts(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(cli, "approve_identical_chart_diffs", lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr(cli, "OWID_ENV", SimpleNamespace(name="staging-site-test"))
    path = tmp_path / "charts.json"
    path.write_text(json.dumps({"staging": "staging-site-test", "unchanged": [4, 5]}))
    run = CliRunner().invoke
    run(cli.cli, ["--from-report", str(path)], catch_exceptions=False)
    run(cli.cli, ["--from-report", str(path), "--chart-id", "5", "--chart-id", "9"], catch_exceptions=False)
    assert [c["chart_ids"] for c in calls] == [[4, 5], [5]]

    # No unchanged chart must not turn into "every pending chart"
    path.write_text(json.dumps({"staging": "staging-site-test", "unchanged": []}))
    run(cli.cli, ["--from-report", str(path)], catch_exceptions=False)
    # A report about another branch's server
    path.write_text(json.dumps({"staging": "staging-site-other", "unchanged": [4]}))
    assert run(cli.cli, ["--from-report", str(path)]).exit_code != 0
    assert len(calls) == 2


def test_report_never_approves(monkeypatch, run_report):
    monkeypatch.setattr(cli, "approve_identical_chart_diffs", lambda **_: pytest.fail("the report approved charts"))
    run_report([diff(1)])
