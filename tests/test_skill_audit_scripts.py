"""Guards for the audit scripts of `check-hardcoded-years`, `check-empty-entities` and `babysit-pr`, and the sweep
helpers they share in `find-chart-references`.

Nothing under `.claude/` is collected by CI, so these tests pin the rules each script carries: a pin is graded against
the right indicator, a projection series is never told to track "latest", a dead selection on a scatter isn't a
finding, legacy `+` URLs resolve multi-word entities, a failed metadata fetch is unknown, and a bare 👍 names no
commit. They use fictional configs and API payloads, with no database or network.
"""

import importlib.util
import sys
from pathlib import Path

import pytest


def _root() -> Path:
    for directory in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
        if (directory / ".claude/skills").is_dir():
            return directory
    raise AssertionError("could not locate the repository root")


ROOT = _root()
sys.path.insert(0, str(ROOT / ".claude/skills/find-chart-references/scripts"))


def _load(relative: str, name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses look their module up while the class is built
    spec.loader.exec_module(module)
    return module


availability = importlib.import_module("indicator_availability")
sweep = importlib.import_module("sweep_configs")
pins = _load(".claude/skills/check-hardcoded-years/scripts/audit_pins.py", "audit_pins")
entities = _load(".claude/skills/check-empty-entities/scripts/audit_entities.py", "audit_entities")
status = _load(".claude/skills/babysit-pr/scripts/pr_status.py", "pr_status")


class FakeAvailability:
    def __init__(self, data):
        self.data = data

    def get(self, variable_id):
        return self.data.get(int(variable_id))


def indicator(entities_=(), times=(), zero_day=None):
    return availability.Indicator(entities=set(entities_), times=list(times), zero_day=zero_day)


# indicator_availability


def test_a_failed_fetch_is_unknown_not_empty():
    class Session:
        def get(self, url, timeout):
            ok = "/1.metadata.json" in url
            payload = {
                "dimensions": {"entities": {"values": [{"name": "France"}]}, "years": {"values": [{"id": 2020}]}}
            }
            return type("R", (), {"ok": ok, "json": lambda self: payload})()

    lookup = availability.Availability("https://api.example/v1/indicators/", session=Session())
    lookup.fetch([1, 2])
    assert lookup.get(1).entities == {"France"} and lookup.get(1).latest == 2020
    assert lookup.get(2) is None and lookup.failed() == [2]


# sweep_configs


def test_subject_variables_resolve_an_mdim_through_its_views():
    configs = {
        ("mdim view", 1): ({"dimensions": [{"property": "y", "variableId": 10}]}, "gini-lis:view=a"),
        ("mdim view", 2): ({"dimensions": [{"property": "y", "variableId": 11}]}, "gini-lis:view=b"),
        ("chart", 3): (
            {"dimensions": [{"property": "y", "variableId": 12}, {"property": "x", "variableId": 13}]},
            "chart-a",
        ),
    }
    refs = [
        {"surface": "gdoc", "subject_type": "mdim", "subject": "gini-lis", "subject_id": 6675},
        {"surface": "gdoc", "subject_type": "indicator", "subject": "99", "subject_id": 99},
    ]
    caveats = []
    found = sweep.subject_variables(refs, configs, caveats=caveats)
    assert found[("mdim", "gini-lis", "")] == [10, 11]  # never the MDim's own id taken as a variable
    assert found[("indicator", "99", "")] == [99]
    assert caveats and "wasn't resolved" in caveats[0]


# audit_pins


def test_map_pins_count_only_where_the_map_is_exposed_and_quoted_numbers_count():
    cfg = {"maxTime": "2020", "minTime": "earliest", "map": {"time": 2019}}
    assert pins.pins(cfg) == [("maxTime", 2020.0)]
    assert ("map.time", 2019) in pins.pins({**cfg, "hasMapTab": True})


@pytest.mark.parametrize(
    "field, value, latest, day_axis, severity",
    [
        ("maxTime", 2020, 2024, False, "🔴"),
        ("maxTime", 2024, 2024, False, "🟡"),
        ("minTime", 1990, 2024, False, "ℹ️"),
        ("map.time", 2023, 2100, False, "ℹ️ projection"),
        ("maxTime", 600, 900, True, "🔴"),  # a day axis is never a projection, whatever the offset
    ],
)
def test_grade(field, value, latest, day_axis, severity):
    assert pins.grade(field, value, latest, day_axis, current_year=2026) == severity


def test_a_map_pin_is_graded_against_the_maps_own_indicator():
    cfg = {
        "hasMapTab": True,
        "map": {"time": 2022, "columnSlug": "2"},
        "dimensions": [{"property": "y", "variableId": 1}, {"property": "y", "variableId": 2}],
    }
    lookup = FakeAvailability({1: indicator(times=[2024]), 2: indicator(times=[2022])})
    (finding,) = pins.grade_config("chart", 7, "a-chart", cfg, lookup, current_year=2026)
    assert finding["latest"] == 2022 and finding["severity"] == "🟡"


def test_a_year_in_the_text_marks_the_pin_as_coupled():
    cfg = {"maxTime": 2020, "title": "Deaths in 2020", "dimensions": [{"property": "y", "variableId": 1}]}
    (finding,) = pins.grade_config("chart", 7, "deaths", cfg, FakeAvailability({1: indicator(times=[2024])}), 2026)
    assert finding["severity"] == "ℹ️ coupled"


def test_time_components_parse_ranges_and_skip_placeholders():
    assert pins.time_components("?time=earliest..2017&country=FRA") == [("end", "2017")]
    assert pins.time_components("time=1990..2020") == [("start", "1990"), ("end", "2020")]
    assert pins.time_components("time=$time") == []
    assert pins.to_time("2020-01-11", "2020-01-01") == 10.0 and pins.to_time("2020-01-11", None) is None


def test_repo_pins_find_nested_map_blocks():
    data = {
        "tables": {
            "t": {
                "variables": {"v": {"presentation": {"grapher_config": {"map": {"time": 2019}, "maxTime": "latest"}}}}
            }
        }
    }
    found = list(pins.walk_pins(data))
    assert found == [("tables/t/variables/v/presentation/grapher_config", "map.time", 2019)]


# audit_entities


def test_a_dead_pin_on_a_line_chart_is_a_finding_with_a_gated_candidate():
    cfg = {
        "selectedEntityNames": ["France", "Low income countries (WB)"],
        "dimensions": [{"property": "y", "variableId": 1}],
    }
    lookup = FakeAvailability({1: indicator(entities_=["France", "Low-income countries", "Nigeria"])})
    (finding,) = entities.check_config("chart", 7, "a-chart", cfg, lookup, excluded=set())
    assert finding["kind"] == "dead selection" and finding["dead"] == ["Low income countries (WB)"]
    assert finding["suggestions"] == {"Low income countries (WB)": "Low-income countries"}


def test_scatters_and_map_only_charts_skip_the_selection_but_an_empty_indicator_is_always_a_finding():
    lookup = FakeAvailability({1: indicator(entities_=["France"]), 2: indicator()})
    scatter = {
        "selectedEntityNames": ["Atlantis"],
        "dimensions": [{"property": "y", "variableId": 1}, {"property": "x", "variableId": 1}],
    }
    map_only = {
        "chartTypes": [],
        "hasMapTab": True,
        "selectedEntityNames": ["Atlantis"],
        "dimensions": [{"property": "y", "variableId": 1}],
    }
    assert entities.check_config("chart", 1, "s", scatter, lookup, set()) == []
    assert entities.check_config("chart", 2, "m", map_only, lookup, set()) == []
    broken = {"chartTypes": ["ScatterPlot"], "dimensions": [{"property": "y", "variableId": 2}]}
    assert [f["kind"] for f in entities.check_config("chart", 3, "b", broken, lookup, set())] == [
        "indicator with no entity"
    ]


def test_a_map_column_slug_must_name_one_of_the_charts_variables():
    cfg = {"hasMapTab": True, "map": {"columnSlug": "999"}, "dimensions": [{"property": "y", "variableId": 1}]}
    lookup = FakeAvailability({1: indicator(entities_=["France"])})
    assert [f["kind"] for f in entities.check_config("chart", 1, "c", cfg, lookup, set())] == [
        "map columnSlug outside the chart"
    ]
    cfg["map"] = {}
    assert entities.check_config("chart", 1, "c", cfg, lookup, set()) == []  # an absent columnSlug is valid


def test_an_unknown_variable_is_never_graded():
    cfg = {"selectedEntityNames": ["Atlantis"], "dimensions": [{"property": "y", "variableId": 1}]}
    assert entities.check_config("chart", 1, "c", cfg, FakeAvailability({1: None}), set()) == []


def test_an_excluded_entity_gets_a_drop_not_a_rename():
    found = entities.suggestions(["IDA only"], ["IDA only"], {"IDA total"}, excluded={"IDA only"})
    assert found["IDA only"].startswith("(drop")


def test_legacy_plus_urls_resolve_multi_word_entities_and_codes():
    tokens = entities.country_tokens("?country=South+Asia+France~USA~$entityCode")
    assert tokens == ["South Asia France", "USA"]
    resolved = entities.resolve_tokens(tokens, {"South Asia", "France", "United States"}, {"USA": "United States"})
    assert resolved == [("South Asia", "South Asia"), ("France", "France"), ("USA", "United States")]


def test_views_losing_the_same_entities_collapse_into_one_row():
    rows = [
        {
            "surface": "mdim view",
            "id": i,
            "name": f"poverty-lis:view={i}",
            "kind": "dead selection",
            "dead": ["Chile"],
            "grade": "x",
        }
        for i in range(3)
    ]
    collapsed = entities.collapse(rows)
    assert len(collapsed) == 1 and collapsed[0][1] == 3


# pr_status


BOT = {"login": "chatgpt-codex-connector[bot]"}


def test_a_findings_review_wins_and_reports_the_newest_reviewed_commit():
    reviews = [
        {
            "id": 1,
            "user": BOT,
            "submitted_at": "2026-01-01T10:05:00Z",
            "state": "COMMENTED",
            "body": "**Reviewed commit:** `aaaaaaa`",
        },
        {
            "id": 2,
            "user": BOT,
            "submitted_at": "2026-01-01T11:05:00Z",
            "state": "COMMENTED",
            "body": "**Reviewed commit:** `bbbbbbb`",
        },
    ]
    result = status.summarize("2026-01-01T10:00:00Z", reviews, [], [], [])
    assert result["verdict"] == "findings" and result["covers"] == "bbbbbbb"


def test_the_summary_state_gives_a_clean_pass_with_its_commit():
    body = 'x <!-- codex-review-state:v1 {"code_review": {"status": "completed", "has_any_findings": false}, "commit_sha": "ccc"} -->'
    comments = [{"id": 5, "user": BOT, "created_at": "2026-01-01T09:00:00Z", "body": body}]
    result = status.summarize("2026-01-01T08:00:00Z", [], [], comments, [])
    assert result["verdict"] == "clean" and result["covers"] == "ccc"


def test_a_bare_thumbs_up_is_clean_but_names_no_commit_and_a_humans_counts_for_nothing():
    human = {"user": {"login": "someone"}, "content": "+1", "created_at": "2026-01-01T10:10:00Z"}
    bot = {"user": BOT, "content": "+1", "created_at": "2026-01-01T10:10:00Z"}
    assert status.summarize("2026-01-01T10:00:00Z", [], [], [], [human])["verdict"] == "none yet"
    result = status.summarize("2026-01-01T10:00:00Z", [], [], [], [bot])
    assert result["verdict"] == "clean" and result["covers"] is None


def test_eyes_mean_running_and_old_activity_is_ignored():
    eyes = {"user": BOT, "content": "eyes", "created_at": "2026-01-01T10:01:00Z"}
    old_review = {"id": 1, "user": BOT, "submitted_at": "2026-01-01T09:00:00Z", "state": "COMMENTED", "body": ""}
    assert status.summarize("2026-01-01T10:00:00Z", [old_review], [], [], [eyes])["verdict"] == "running"


def test_a_candidate_already_in_the_selection_is_never_proposed():
    # The target is already pinned: the dead name is a leftover to drop, and renaming it would duplicate the entity.
    found = entities.suggestions(
        ["Sub-Saharan Africa"], ["Sub-Saharan Africa", "Sub-Saharan Africa (WB)"], {"Sub-Saharan Africa (WB)"}, set()
    )
    assert found == {}


def test_a_summary_left_from_an_earlier_round_is_not_this_rounds_verdict():
    body = 'x <!-- codex-review-state:v1 {"code_review": {"status": "completed", "has_any_findings": false}, "commit_sha": "old"} -->'
    summary = {
        "id": 5,
        "user": BOT,
        "created_at": "2026-01-01T08:00:00Z",
        "updated_at": "2026-01-01T09:00:00Z",
        "body": body,
    }
    eyes = {"user": BOT, "content": "eyes", "created_at": "2026-01-01T10:01:00Z"}
    assert status.summarize("2026-01-01T10:00:00Z", [], [], [summary], [eyes])["verdict"] == "running"
    edited = {**summary, "updated_at": "2026-01-01T10:05:00Z"}
    assert status.summarize("2026-01-01T10:00:00Z", [], [], [edited], [])["verdict"] == "clean"


def test_every_view_of_an_explorer_is_loaded():
    import pandas as pd

    class Env:
        def read_sql(self, sql, params):
            return pd.DataFrame(
                [
                    {"id": "c1", "slug": None, "config": '{"selectedEntityNames": ["A"]}'},
                    {"id": "c2", "slug": None, "config": '{"selectedEntityNames": ["B"]}'},
                ]
            )

    refs = [
        {"surface": "explorer view", "surface_id": "co2", "config_id": "c1", "where": "co2:view=a"},
        {"surface": "explorer view", "surface_id": "co2", "config_id": "c2", "where": "co2:view=b"},
    ]
    configs = sweep.load_configs(Env(), refs, [])
    assert sorted(name for _, name in configs.values()) == ["co2:view=a", "co2:view=b"]


def test_a_map_pin_is_not_graded_when_its_own_indicator_is_unknown():
    cfg = {
        "hasMapTab": True,
        "map": {"time": 2020, "columnSlug": "2"},
        "dimensions": [{"property": "y", "variableId": 1}, {"property": "y", "variableId": 2}],
    }
    lookup = FakeAvailability({1: indicator(times=[2024]), 2: None})
    assert pins.grade_config("chart", 7, "a-chart", cfg, lookup, current_year=2026) == []


def test_raw_url_article_links_count_as_articles():
    assert "gdoc (url link)" in sweep.ARTICLE_SURFACES
    assert pins.FIX_ROUTE["gdoc (url link)"].startswith("content follow-up")


def test_an_article_on_a_renamed_chart_resolves_through_the_chart_id():
    configs = {("chart", 257): ({"dimensions": [{"property": "y", "variableId": 10}]}, "new-slug")}
    refs = [{"surface": "gdoc (url link)", "subject_type": "chart", "subject": "old-slug", "subject_id": 257}]
    assert sweep.subject_variables(refs, configs) == {("chart", "old-slug", ""): [10]}


def test_codes_inside_a_legacy_plus_chunk_resolve():
    tokens = entities.country_tokens("?country=USA+GBR")
    resolved = entities.resolve_tokens(
        tokens, {"United States", "United Kingdom"}, {"USA": "United States", "GBR": "United Kingdom"}
    )
    assert resolved == [("USA", "United States"), ("GBR", "United Kingdom")]


def test_an_article_link_resolves_to_the_mdim_view_it_selects():
    mdims = {
        "gini-lis": {
            "choices": {"welfare_type": ["dhi", "mi"], "period": ["year", "day"]},
            "views": {
                frozenset({"welfare_type": "dhi", "period": "year"}.items()): {
                    "dimensions": [{"property": "y", "variableId": 10}]
                },
                frozenset({"welfare_type": "mi", "period": "year"}.items()): {
                    "dimensions": [{"property": "y", "variableId": 11}]
                },
            },
        }
    }
    configs = {("mdim view", 1): ({"dimensions": [{"property": "y", "variableId": 10}]}, "gini-lis:a")}
    refs = [
        {
            "surface": "gdoc",
            "subject_type": "mdim",
            "subject": "gini-lis",
            "query_string": "?welfare_type=mi&country=~USA",
        },
        {"surface": "gdoc", "subject_type": "mdim", "subject": "gini-lis", "query_string": "?country=~USA"},
    ]
    found = sweep.subject_variables(refs, configs, mdims)
    assert found[("mdim", "gini-lis", "?welfare_type=mi&country=~USA")] == [11]  # the linked view only
    assert found[("mdim", "gini-lis", "?country=~USA")] == [10]  # unspecified dimensions take their first choice


def test_an_article_embedding_a_narrative_chart_resolves_through_its_id():
    configs = {("narrative chart", 42): ({"dimensions": [{"property": "y", "variableId": 10}]}, "lis-gini-story")}
    refs = [
        {
            "surface": "gdoc (narrative chart)",
            "subject_type": "narrative chart",
            "subject": "lis-gini-story",
            "subject_id": 42,
            "query_string": "?country=~USA",
        }
    ]
    assert sweep.subject_variables(refs, configs) == {("narrative chart", "lis-gini-story", "?country=~USA"): [10]}


def test_omitted_mdim_choices_take_the_stored_default_view():
    mdim = {
        "choices": {"crop": ["barley", "maize"]},  # sorted alphabetically for the dropdown
        "default": {"crop": "maize"},  # the default view, stored first
        "views": {frozenset({"crop": "barley"}.items()): {"id": 1}, frozenset({"crop": "maize"}.items()): {"id": 2}},
    }
    assert sweep.mdim_view_configs(mdim, "") == ([{"id": 2}], True)
    assert sweep.mdim_view_configs(mdim, "?crop=barley") == ([{"id": 1}], True)


def test_a_map_tab_link_is_checked_against_the_maps_own_indicator():
    cfg = {
        "map": {"columnSlug": "7"},
        "dimensions": [{"property": "y", "variableId": 5}, {"property": "y", "variableId": 7}],
    }
    configs = {("chart", 3): (cfg, "a-chart")}
    refs = [
        {
            "surface": "gdoc",
            "subject_type": "chart",
            "subject": "a-chart",
            "subject_id": 3,
            "query_string": "?tab=map&time=2020",
        },
        {
            "surface": "gdoc",
            "subject_type": "chart",
            "subject": "a-chart",
            "subject_id": 3,
            "query_string": "?time=2020",
        },
    ]
    found = sweep.subject_variables(refs, configs)
    assert found[("chart", "a-chart", "?tab=map&time=2020")] == [7]
    assert found[("chart", "a-chart", "?time=2020")] == [5, 7]


def test_chart_wide_pins_wait_for_every_y_variable_but_a_known_map_is_still_graded():
    cfg = {
        "maxTime": 2020,
        "hasMapTab": True,
        "map": {"time": 2020, "columnSlug": "1"},
        "dimensions": [{"property": "y", "variableId": 1}, {"property": "y", "variableId": 2}],
    }
    lookup = FakeAvailability({1: indicator(times=[2020]), 2: None})
    found = pins.grade_config("chart", 7, "a-chart", cfg, lookup, current_year=2026)
    assert [(f["field"], f["severity"]) for f in found] == [("map.time", "🟡")]


def test_a_multi_word_entity_with_no_data_stays_whole():
    tokens = entities.country_tokens("?country=South+Africa~USA")
    resolved = entities.resolve_tokens(
        tokens, {"Africa", "United States"}, {"USA": "United States"}, {"South Africa", "Africa"}
    )
    assert resolved == [("South Africa", None), ("USA", "United States")]


def test_article_time_pins_wait_for_every_rendered_variable():
    ref = {"surface": "gdoc", "subject_type": "chart", "subject": "c", "where": "post", "query_string": "?time=2020"}
    caveats = []
    found = pins.grade_article(
        ref, FakeAvailability({1: indicator(times=[2020]), 2: None}), {pins.ref_key(ref): [1, 2]}, caveats
    )
    assert found == [] and "couldn't be fetched" in caveats[0]


def test_a_link_without_a_tab_opens_the_configs_default_tab():
    opens_on_map = {
        "tab": "map",
        "map": {"columnSlug": "7"},
        "dimensions": [{"property": "y", "variableId": 5}, {"property": "y", "variableId": 7}],
    }
    assert sweep.rendered_variables(opens_on_map, "?time=2020") == [7]
    assert sweep.rendered_variables(opens_on_map, "?tab=chart&time=2020") == [5, 7]


def test_a_day_axis_pin_is_graded_on_the_charts_epoch_not_the_indicators_zero_day():
    # The chart pins maxTime to 2178 days after grapher's 2020-01-21 (2026-01-07). The indicator counts from its own
    # zeroDay, 2021-01-14, so its latest wave, 2026-07-08, is day 2001 there: compared raw, the pin looks newer than the
    # data and harmless; on the chart's axis the latest wave is day 2360, and the pin hides it.
    cfg = {"maxTime": 2178, "dimensions": [{"property": "y", "variableId": 1}]}
    lookup = FakeAvailability({1: indicator(times=[1500, 2001], zero_day="2021-01-14")})
    (finding,) = pins.grade_config("chart", 6985, "worry-automation", cfg, lookup, current_year=2026)
    assert finding["latest"] == 2360 and finding["severity"] == "🔴"
    assert pins.as_date(2178) == "2026-01-07" and pins.as_date(2360) == "2026-07-08"
    assert "(2026-01-07)" in pins.render([finding], [], type("Env", (), {"chart_site": lambda self, s: s})())


def test_a_pin_at_the_last_period_every_series_reaches_may_be_a_guard():
    cfg = {
        "timelineMaxTime": 2024,
        "dimensions": [{"property": "y", "variableId": 1}, {"property": "y", "variableId": 2}],
    }
    # One component already has 2025, the other stops at 2024: without the pin the bar would mix periods.
    partial = FakeAvailability({1: indicator(times=[2023, 2024, 2025]), 2: indicator(times=[2023, 2024])})
    (finding,) = pins.grade_config("chart", 7, "aid-by-type", cfg, partial, current_year=2026)
    assert finding["severity"] == pins.PARTIAL and finding["fix"] == pins.PARTIAL_FIX
    assert "end at different times (2024 to 2025)" in finding["notes"][0]
    # When every series reaches 2025, the same pin hides the update.
    complete = FakeAvailability({1: indicator(times=[2025]), 2: indicator(times=[2025])})
    (finding,) = pins.grade_config("chart", 7, "aid-by-type", cfg, complete, current_year=2026)
    assert finding["severity"] == "🔴"
    # A pin below the last complete period hides data all series have.
    (finding,) = pins.grade_config("chart", 7, "aid-by-type", {**cfg, "timelineMaxTime": 2023}, partial, 2026)
    assert finding["severity"] == "🔴"


def test_the_entity_audit_says_how_much_it_checked():
    configs = {
        ("chart", 1): ({"selectedEntityNames": ["France", "Chad"]}, "a"),
        ("chart", 2): ({}, "b"),
        ("mdim view", 3): ({"selectedEntityNames": ["World"]}, "c"),
    }
    refs = [{"surface": "gdoc", "query_string": "?country=FRA~TCD"}, {"surface": "gdoc", "query_string": ""}]
    checked = entities.coverage_counts(configs, refs)
    assert checked == {"chart": 2, "pinned entities": 3, "mdim view": 1, "article links with country=": 1}
    report = entities.render([], [], env=None, checked=checked)
    assert "Checked: chart: 2, pinned entities: 3, mdim view: 1, article links with country=: 1." in report
