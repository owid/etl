"""Tests for comparing indicators in the background."""

from dataclasses import replace
from threading import Event
from types import SimpleNamespace

import pytest


def _env(name: str) -> SimpleNamespace:
    return SimpleNamespace(
        indicator_data_url=lambda i: f"{name}/{i}.data", indicator_metadata_url=lambda i: f"{name}/{i}.metadata"
    )


@pytest.fixture
def files(monkeypatch) -> dict:
    """What the indicator API serves, by URL. The URLs requested are kept in `requested`."""
    # Imported here for the reason given in `test_chart_diff.py`
    from apps.wizard.app_pages.chart_diff import comparisons

    files, requested = {}, []

    def _get(url: str) -> dict:
        requested.append(url)
        content = files[url]
        if isinstance(content, Exception):
            raise content
        return content() if callable(content) else content

    monkeypatch.setattr(comparisons, "_get_json", _get)
    monkeypatch.setattr(comparisons, "get_indicator_metadata", _get)
    monkeypatch.setattr("apps.chart_approval.config_utils.get_indicator_metadata", _get)
    files["requested"] = requested
    return files


@pytest.fixture
def comparisons():
    from apps.wizard.app_pages.chart_diff.comparisons import Comparisons

    return Comparisons(source=_env("staging"), target=_env("production"))  # ty: ignore


def _metadata(description: str = "People", **kwargs) -> dict:
    return {
        "descriptionShort": description,
        "dimensions": {"entities": {"values": [{"id": 1, "name": "France"}]}},
        **kwargs,
    }


def _values(value: int) -> dict:
    return {"years": [2000], "entities": [1], "values": [value]}


def _chart(change_types: list[str], ids: tuple[int, int] = (1, 1), **pair_kwargs):
    """A chart without a subtitle, and with one indicator. The ids are those in production and on staging."""
    from apps.wizard.app_pages.chart_diff.chart_changes import ChartChanges, Indicator, IndicatorPair

    old, new = ({"dimensions": [{"property": "y", "variableId": i}]} for i in ids)
    diff = SimpleNamespace(
        change_types=change_types, target_chart=SimpleNamespace(config=old), source_chart=SimpleNamespace(config=new)
    )
    pair = IndicatorPair("y", Indicator(ids[0], "Population", "a/2022"), Indicator(ids[1], "Population", "a/2024"), **pair_kwargs)  # fmt: skip
    return diff, ChartChanges(indicators=[pair])


def test_new_version_of_an_indicator(files, comparisons):
    files.update(
        {
            "production/1.metadata": _metadata("People", unit="people"),
            "production/1.data": _values(10),
            "staging/2.metadata": _metadata("Persons", unit="people"),
            "staging/2.data": _values(12),
        }
    )
    comparison = comparisons.get(*_chart(["config"], ids=(1, 2)), timeout=30)
    [indicator] = comparison.indicators
    assert indicator.data.describe() == "1 of 1 value revised, largest in France 2000: 10 → 12 (+20%)"
    assert [change.label for change in indicator.metadata] == ["Short description"]
    # The subtitle comes from the indicator
    assert [(c.label, c.old, c.new) for c in comparison.settings] == [("Subtitle", "People", "Persons")]


def test_only_what_changed_is_downloaded(files, comparisons):
    files.update({"production/1.metadata": _metadata(), "staging/1.metadata": _metadata()})
    comparison = comparisons.get(*_chart(["config"], data_changed=False, metadata_changed=False), timeout=30)
    assert comparison.indicators[0].data is None
    assert not [url for url in files["requested"] if url.endswith(".data")]


def test_indicator_used_twice_is_compared_once(files, comparisons):
    files.update({"production/1.metadata": _metadata(), "staging/1.metadata": _metadata("Persons")})
    diff, changes = _chart(["config"], data_changed=False)
    changes.indicators.append(replace(changes.indicators[0], property="color"))
    assert len(comparisons.get(diff, changes, timeout=30).indicators) == 1


def test_metadata_that_only_changed_in_production(files, comparisons):
    """Production is ahead of staging, which isn't a change that the reviewer has to look at."""
    files.update({"production/1.metadata": _metadata("Newer text"), "staging/1.metadata": _metadata("Text")})
    comparison = comparisons.get(*_chart(["config"], data_changed=False, metadata_changed=False), timeout=30)
    assert comparison.settings == []

    # Unlike the same difference in an indicator that was edited on staging, even if the chart wasn't
    comparison = comparisons.get(*_chart(["metadata"], data_changed=False, metadata_changed=True), timeout=30)
    assert [(c.label, c.old, c.new) for c in comparison.settings] == [("Subtitle", "Newer text", "Text")]


def test_results_are_kept(files, comparisons):
    is_served = Event()
    files.update(
        {
            "production/1.metadata": _metadata(),
            "staging/1.metadata": lambda: _metadata() if is_served.wait(5) else {},
        }
    )
    diff, changes = _chart(["config"], data_changed=False)
    assert comparisons.start([changes]) == 1
    assert comparisons.get(diff, changes) is None
    is_served.set()
    assert comparisons.get(diff, changes, timeout=30) is not None
    n_requested = len(files["requested"])
    assert comparisons.start([changes], retry=True) == 0
    assert len(files["requested"]) == n_requested


def test_failed_comparisons_can_be_retried(files, comparisons):
    files.update({"production/1.metadata": _metadata(), "staging/1.metadata": ConnectionError("offline")})
    diff, changes = _chart(["config"], data_changed=False)
    with pytest.raises(ConnectionError):
        comparisons.get(diff, changes, timeout=30)

    files["staging/1.metadata"] = _metadata()
    with pytest.raises(ConnectionError):
        comparisons.get(diff, changes, timeout=30)
    comparisons.start([changes], retry=True)
    assert comparisons.get(diff, changes, timeout=30) is not None
