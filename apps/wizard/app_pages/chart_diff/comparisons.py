"""Compare the indicators of changed charts in the background, so that the page doesn't wait for their data.

No Streamlit here. Each comparison downloads the data and metadata of two versions of an indicator, which takes from
tenths of a second to seconds. `Comparisons` runs several at a time and keeps the results, because the same indicators
come up again for every reviewer and every time the page loads.
"""

from collections.abc import Iterable
from concurrent.futures import Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from threading import Lock
from typing import Any

from apps.chart_approval.config_utils import get_indicator_metadata
from apps.wizard.app_pages.chart_diff.chart_changes import (
    NOT_COMPARED,
    ChartChanges,
    ChartComparison,
    Indicator,
    IndicatorComparison,
    IndicatorPair,
    SettingChange,
    Tag,
    change_tags,
    metadata_changes,
    setting_changes,
    unique_pairs,
)
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff
from apps.wizard.app_pages.chart_diff.data_changes import DataChange, summarize_data_change
from etl.config import OWIDEnv
from etl.http import session as http_session

# Comparisons running at the same time
WORKERS = 8

# Results to keep. Each one is small: a summary, not the data.
MAX_RESULTS = 5000

# Seconds to wait for the indicator API
REQUEST_TIMEOUT = 60


@dataclass(frozen=True)
class IndicatorFiles:
    """Where to get the data and metadata of the indicators in a chart config, by the id that the config has.

    The URLs contain the checksum of what they point to, so that a cached copy of an earlier version is never used.
    """

    indicators: dict[int, tuple[OWIDEnv, Indicator]]

    def indicator_data_url(self, variable_id: int) -> str:
        env, indicator = self.indicators[variable_id]
        return _with_checksum(env.indicator_data_url(indicator.id), indicator.data_checksum)

    def indicator_metadata_url(self, variable_id: int) -> str:
        env, indicator = self.indicators[variable_id]
        return _with_checksum(env.indicator_metadata_url(indicator.id), indicator.metadata_checksum)


def _with_checksum(url: str, checksum: str | None) -> str:
    return f"{url}?checksum={checksum}" if checksum else url


class Comparisons:
    """Comparisons between the indicators of two environments: the ones running, and the results so far."""

    def __init__(self, source: OWIDEnv, target: OWIDEnv):
        self.source = source
        self.target = target
        self._executor = ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="chart-diff-comparison")
        self._futures: dict[Any, Future[IndicatorComparison]] = {}
        self._lock = Lock()

    def start(self, charts: Iterable[ChartChanges], retry: bool = False) -> int:
        """Compare the indicators of some charts, in order, and return how many comparisons are still running.

        Those already compared aren't compared again, unless they failed and `retry` is set.
        """
        futures = [self._submit(pair, retry) for changes in charts for pair in unique_pairs(changes.indicators)]
        return sum(not future.done() for future in futures)

    def get(self, diff: ChartDiff, changes: ChartChanges, timeout: float = 0) -> ChartComparison | None:
        """What changed in a chart, or None if its indicators aren't compared within `timeout` seconds.

        Raises an exception if one of the comparisons failed.
        """
        assert diff.target_chart is not None, "A new chart has nothing to be compared with."
        if changes.comparison is not None:
            return changes.comparison
        futures = [self._submit(pair) for pair in unique_pairs(changes.indicators)]
        _, running = wait(futures, timeout=timeout)
        if running:
            return None
        changes.comparison = ChartComparison(
            indicators=[future.result() for future in futures], settings=self._setting_changes(diff, changes)
        )
        return changes.comparison

    def tags(self, diff: ChartDiff, changes: ChartChanges) -> list[Tag]:
        """Tags with what changed in a chart, as far as it's known by now."""
        try:
            comparison = self.get(diff, changes) if diff.target_chart is not None else None
        except Exception:
            return change_tags(diff, changes, None, NOT_COMPARED)
        return change_tags(diff, changes, comparison)

    def _setting_changes(self, diff: ChartDiff, changes: ChartChanges) -> list[SettingChange]:
        """The settings that changed, with the texts and units that each version takes from its indicators.

        The comparisons left the metadata of the indicators in the cache, so there's nothing to download here.
        """
        assert diff.target_chart is not None
        old_config, new_config, pairs = diff.target_chart.config, diff.source_chart.config, changes.indicators
        if "config" not in diff.change_types:
            if "metadata" not in diff.change_types:
                return []
            # Only the indicators changed: both versions have the same config, with different texts in it
            old_config, pairs = new_config, [replace(pair, old=pair.new) for pair in pairs]
            old = {pair.new.id: (self.target, pair.old) for pair in changes.indicators if pair.old and pair.new}
        else:
            old = {pair.old.id: (self.target, pair.old) for pair in pairs if pair.old}
        # Metadata that didn't change on staging may still differ, because production is ahead. It isn't a change then.
        new = {
            pair.new.id: (self.target, pair.old)
            if pair.old and pair.metadata_changed is False
            else (self.source, pair.new)
            for pair in changes.indicators
            if pair.new
        }
        return setting_changes(old_config, new_config, pairs, IndicatorFiles(old), IndicatorFiles(new))

    def _submit(self, pair: IndicatorPair, retry: bool = False) -> Future[IndicatorComparison]:
        with self._lock:
            future = self._futures.get(pair)
            if future is None or (retry and future.done() and future.exception() is not None):
                future = self._executor.submit(compare_indicators, pair, self.source, self.target)
                self._futures[pair] = future
                if len(self._futures) > MAX_RESULTS:
                    del self._futures[next(iter(self._futures))]
            return future


def compare_indicators(pair: IndicatorPair, source: OWIDEnv, target: OWIDEnv) -> IndicatorComparison:
    """Download the data and metadata of two versions of an indicator, where they differ, and compare them.

    The metadata is always downloaded, even if there's nothing to compare it with, because the settings of the chart
    depend on it (see `Comparisons.get`).
    """
    old_metadata, new_metadata = {}, {}
    if pair.old is not None:
        old = IndicatorFiles({pair.old.id: (target, pair.old)})
        old_metadata = get_indicator_metadata(old.indicator_metadata_url(pair.old.id))
    if pair.new is not None:
        new = IndicatorFiles({pair.new.id: (source, pair.new)})
        new_metadata = get_indicator_metadata(new.indicator_metadata_url(pair.new.id))

    factors = [
        (metadata.get("display") or {}).get("conversionFactor") or 1 for metadata in (old_metadata, new_metadata)
    ]
    comparison = IndicatorComparison(pair, conversion_factors=(factors[0], factors[1]))
    if pair.old is None or pair.new is None:
        return comparison
    is_new_version = pair.old.catalog_path != pair.new.catalog_path
    if pair.metadata_changed is not False:
        comparison.metadata = metadata_changes(old_metadata, new_metadata, is_new_version)
    if pair.data_changed is not False:
        if pair.old.data_checksum and pair.old.data_checksum == pair.new.data_checksum:
            comparison.data = DataChange(None, None, 0, 0)
        else:
            old_data = _get_json(old.indicator_data_url(pair.old.id))
            new_data = _get_json(new.indicator_data_url(pair.new.id))
            comparison.data = summarize_data_change(old_data, old_metadata, new_data, new_metadata)
    return comparison


def load_indicator(env: OWIDEnv, indicator_id: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """The current data and metadata of an indicator, as served by the indicator API of an environment."""
    return _get_json(env.indicator_data_url(indicator_id)), _get_json(env.indicator_metadata_url(indicator_id))


def _get_json(url: str) -> dict[str, Any]:
    response = http_session.get(url, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()
