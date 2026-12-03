#
#  owid.catalog.api.popularity
#
#  Popularity scores that search results are ranked by.
#
from __future__ import annotations

import io
import threading
import warnings
from typing import Literal, get_args

import pandas as pd
import pyarrow as pa
import requests

from owid.catalog.api.utils import session

POPULARITY_URL = "https://files.ourworldindata.org/analytics_popularity.parquet"
DEFAULT_TIMEOUT = 10

PopularityType = Literal["indicator", "dataset", "chart"]
_VALID_TYPES: tuple[str, ...] = get_args(PopularityType)

# Scores by URL, shared by every Client in the process: the quick search() helper creates a
# new Client per call, and the file (~0.4 MB) changes only once a day.
_scores: dict[str, dict[str, dict[str, float]]] = {}
_lock = threading.Lock()


def _check_type(type: str) -> None:
    # Literal only constrains static analysis
    if type not in _VALID_TYPES:
        raise ValueError(f"Invalid type: {type!r}. Must be one of {_VALID_TYPES}")


class PopularityAPI:
    """Popularity scores (0.0 to 1.0) of charts, indicators and datasets, based on views.

    The scores are published daily as a Parquet file of (type, slug, popularity) rows. The
    file is downloaded on first use and kept for the rest of the process.
    """

    def __init__(self, url: str = POPULARITY_URL, timeout: int = DEFAULT_TIMEOUT) -> None:
        self.url = url
        self.timeout = timeout

    def fetch_popularity(
        self,
        slugs: list[str],
        type: PopularityType,
        timeout: int | None = None,
    ) -> dict[str, float]:
        """Fetch popularity scores for given slugs.

        Args:
            slugs: Slugs to look up: catalog paths for indicators, `namespace/version/dataset`
                for datasets, grapher URLs for charts.
            type: Type of the slugs ("indicator", "dataset" or "chart").
            timeout: Optional timeout override for the download.

        Returns:
            Dict mapping slug to popularity score (0.0 to 1.0). Slugs without a score are
            left out. If the scores can't be downloaded, returns an empty dict and warns, so
            a search still returns its results, unranked.
        """
        _check_type(type)
        if not slugs:
            return {}

        try:
            scores = self._load(timeout).get(type, {})
        except (requests.RequestException, pa.ArrowException) as e:
            warnings.warn(
                f"Couldn't load popularity scores from {self.url} ({e}); results are not ranked by popularity.",
                stacklevel=3,
            )
            return {}
        return {slug: scores[slug] for slug in slugs if slug in scores}

    def scores(self, type: PopularityType, timeout: int | None = None) -> dict[str, float]:
        """All popularity scores of one type, as a dict mapping slug to score.

        The dict is a copy, so changing it doesn't affect the scores searches rank by.

        Raises:
            requests.RequestException: If the file can't be downloaded.
            pyarrow.ArrowException: If the download isn't the expected Parquet file.
        """
        _check_type(type)
        return dict(self._load(timeout).get(type, {}))

    def _load(self, timeout: int | None) -> dict[str, dict[str, float]]:
        """The scores by type, downloaded on first use and shared by the whole process."""
        with _lock:
            if self.url not in _scores:
                resp = session.get(self.url, timeout=timeout or self.timeout)
                resp.raise_for_status()
                df = pd.read_parquet(io.BytesIO(resp.content), columns=["type", "slug", "popularity"])
                _scores[self.url] = {
                    str(t): dict(zip(group["slug"], group["popularity"].astype(float)))
                    for t, group in df[df["type"].isin(_VALID_TYPES)].groupby("type")
                }
            return _scores[self.url]

    def __repr__(self) -> str:
        return f"PopularityAPI(url={self.url!r})"
