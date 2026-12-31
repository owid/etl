"""Tests for the AI summaries of what changed in a chart. None of them calls a model."""

import json
import time
from threading import Event
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool


@pytest.fixture
def ai():
    # Imported here for the reason given in `test_chart_diff.py`
    from apps.wizard.app_pages.chart_diff import ai_summaries

    return ai_summaries


def _env(name: str) -> SimpleNamespace:
    return SimpleNamespace(indicator_admin_site=lambda i: f"https://{name}/{i}")


def _request(ai, settings=(), indicators=(), other_changes=()):
    from apps.wizard.app_pages.chart_diff.chart_changes import ChartComparison

    diff = SimpleNamespace(chart_id=1, slug="deaths", source_chart=SimpleNamespace(config={"title": "Deaths"}))
    comparison = ChartComparison(list(settings), list(indicators))
    return ai.summary_request(diff, comparison, list(other_changes), _env("staging"), _env("production"))


def _indicator(id_: int, **kwargs):
    """An indicator with a new version, on production (`id_`) and on staging (`id_ + 100`)."""
    from apps.wizard.app_pages.chart_diff.chart_changes import Indicator, IndicatorComparison, IndicatorPair

    old = Indicator(id_, f"Indicator {id_}", f"grapher/un/2022/deaths/deaths#i{id_}")
    new = Indicator(id_ + 100, f"Indicator {id_}", f"grapher/un/2024/deaths/deaths#i{id_}")
    return IndicatorComparison(IndicatorPair("y", old, new), **kwargs)


def _setting(label: str, old, new, indicators=()):
    from apps.wizard.app_pages.chart_diff.chart_changes import SettingChange

    return SettingChange(label, label, old, new, indicators)


def test_nothing_to_sum_up(ai):
    from apps.wizard.app_pages.chart_diff.chart_changes import Indicator, IndicatorComparison, IndicatorPair

    same = Indicator(1, "Deaths")
    unchanged = IndicatorComparison(IndicatorPair("y", same, same, data_changed=False, metadata_changed=False))
    assert _request(ai, indicators=[unchanged]) is None


def test_the_model_gets_all_changes_with_their_ids(ai):
    from apps.wizard.app_pages.chart_diff.data_changes import DataChange, Revision

    data = DataChange((2000, 2020), (2000, 2022), 2, 2, n_common=40, n_revised=3, n_revised_notably=1, n_added=4)
    data.largest_revisions = [Revision("Norway", 2015, 4.1, 3.6)]
    source = _setting("Source", "UN (2022)", "UN (2024)")
    request = _request(
        ai,
        settings=[_setting("Subtitle", "Old", "New")],
        indicators=[_indicator(1, data=data, metadata=[source]), _indicator(2, metadata=[source])],
        other_changes=[_setting("Topic tags", ["Health"], ["Poverty"])],
    )
    changes = json.loads(request.prompt)
    assert [(s["id"], s["setting"], s["production"], s["staging"]) for s in changes["changes in settings"]] == [
        ("s1", "Topic tags", ["Health"], ["Poverty"]),
        ("s2", "Subtitle", "Old", "New"),
    ]
    first, second = changes["changes in indicators and their data"]
    assert (first["id"], second["id"]) == ("i1", "i2")
    assert first["data"] == "Years 2000–2020 → 2000–2022 · 3 of 40 values revised · 4 new values"
    assert first["largest revisions"] == [
        {"country": "Norway", "time": "2015", "production": "4.1", "staging": "3.6", "change": "−12%"}
    ]
    # The same change in several indicators is there once
    (metadata,) = changes["changes in the metadata of indicators"]
    assert metadata["indicators"] == ["Indicator 1", "Indicator 2"]

    assert set(request.references) == {"s1", "s2", "i1", "i2", "m1"}
    assert request.references["i1"] == ai.Reference(
        "Indicator 1", "https://staging/101", "grapher/un/2024/deaths/deaths#i1"
    )
    assert request.references["m1"] == ai.Reference("Source", None, "2 indicators")


def test_the_model_gets_only_the_largest_revisions(ai):
    from apps.wizard.app_pages.chart_diff.data_changes import DataChange, Revision

    revisions = [Revision(f"Country {i}", 2015, 4.1, 3.6) for i in range(20)]
    data = DataChange((2000, 2020), (2000, 2020), 20, 20, n_common=40, n_revised=20, largest_revisions=revisions)
    (indicator,) = json.loads(_request(ai, indicators=[_indicator(1, data=data)]).prompt)["changes in indicators and their data"]  # fmt: skip
    assert [r["country"] for r in indicator["largest revisions"]] == [f"Country {i}" for i in range(ai.MAX_REVISIONS)]


def test_the_model_knows_which_indicators_a_setting_is_about(ai):
    request = _request(ai, settings=[_setting("Title", "Old", "New"), _setting("Unit", "%", "people", ("Births",))])
    title, unit = json.loads(request.prompt)["changes in settings"]
    assert "indicators" not in title and unit["indicators"] == ["Births"]
    assert (request.references["s1"].note, request.references["s2"].note) == (None, "Births")


def test_a_summary_belongs_to_the_changes_it_was_written_from(ai):
    one, same, other = (_request(ai, settings=[_setting("Title", "Old", new)]) for new in ("New", "New", "Newer"))
    assert one.hash == same.hash != other.hash


@pytest.fixture
def summaries(ai):
    return ai.Summaries(create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}))


def _wait(summaries, request) -> None:
    for _ in range(500):
        if not summaries.is_running(request):
            return
        time.sleep(0.01)
    raise TimeoutError


def test_a_summary_is_written_once_and_kept(ai, summaries, monkeypatch):
    request, other = (_request(ai, settings=[_setting("Title", "Old", new)]) for new in ("New", "Newer"))
    may_finish, asked = Event(), []

    def _ask_for(answer_type, model, system, user, **kwargs):
        asked.append(user)
        may_finish.wait(5)
        return ai.Summary(headline=f"Headline {len(asked)}", details=[], to_check=[]), 0.02

    monkeypatch.setattr("apps.utils.llms.claude.ask_for", _ask_for)
    assert summaries.get(request) is None and not summaries.is_running(request)
    summaries.write(request)
    # Someone else asks for it at the same time
    summaries.write(request)
    assert summaries.is_running(request) and summaries.get(request) is None
    may_finish.set()
    _wait(summaries, request)
    assert asked == [request.prompt]
    assert summaries.get(request).summary.headline == "Headline 1"
    assert summaries.get(request).cost == 0.02
    assert summaries.get(other) is None

    summaries.write(request)
    _wait(summaries, request)
    assert summaries.get(request).summary.headline == "Headline 2"


def test_a_failed_summary_can_be_tried_again(ai, summaries, monkeypatch):
    request = _request(ai, settings=[_setting("Title", "Old", "New")])

    def _fail(*args, **kwargs):
        raise RuntimeError("Overloaded")

    monkeypatch.setattr("apps.utils.llms.claude.ask_for", _fail)
    summaries.write(request)
    _wait(summaries, request)
    assert summaries.error(request) == "Overloaded"
    assert summaries.get(request) is None

    answer = ai.Summary(headline="Now", details=[], to_check=[])
    monkeypatch.setattr("apps.utils.llms.claude.ask_for", lambda *args, **kwargs: (answer, None))
    summaries.write(request)
    _wait(summaries, request)
    assert summaries.error(request) is None
    assert summaries.get(request) == (answer, None)


def test_links_come_from_the_changes(ai):
    from apps.wizard.app_pages.chart_diff.what_changed import summary_html

    references = {
        "i1": ai.Reference("Deaths <all>", "https://staging/1", 'path "1"'),
        "s1": ai.Reference("Subtitle"),
    }
    summary = ai.Summary(
        headline="Not repeated here",
        details=[ai.Point(text="5 < 6", about=["i1", "s1", "i1", "i9"])],
        to_check=[],
    )
    shown = summary_html(summary, references)
    assert "5 &lt; 6" in shown and "Not repeated here" not in shown and "Worth checking" not in shown
    # Once each, without the one that doesn't exist
    link = '<a href="https://staging/1" target="_blank" title="path &quot;1&quot;">Deaths &lt;all&gt;</a>'
    assert f'<span class="about">{link} · <span>Subtitle</span></span>' in shown
    assert summary_html(ai.Summary(headline="All there is", details=[], to_check=[]), references) == ""
