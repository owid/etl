"""What data an indicator has, from the indicators API: shared by the audits that read the reference sweep
(`check-empty-entities`, `check-hardcoded-years`).

An indicator's entities and times live outside MySQL, in `<indicators_url>/<id>.metadata.json`
(`dimensions.entities.values[].name`, `dimensions.years.values[].id`, `display.zeroDay` on day axes). Staging's prefix
comes from `OWIDEnv.from_staging(branch).indicators_url`, never a hand-built `staging-site-<branch>`: branch names get
normalized and cut to 28 characters, and a wrong prefix can serve another environment instead of failing. Production
is `https://api.ourworldindata.org/v1/indicators`.

A failed fetch is unknown availability, never an empty set: `get()` returns None for it, and callers report it as a
coverage caveat instead of grading on it.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

PRODUCTION = "https://api.ourworldindata.org/v1/indicators"


@dataclass
class Indicator:
    entities: set[str]
    times: list[int]
    zero_day: str | None  # set on day axes: times are day offsets from this date

    @property
    def latest(self) -> int | None:
        return max(self.times) if self.times else None


class Availability:
    """Cached, parallel lookups against one indicators API prefix."""

    def __init__(self, prefix: str, session=None, workers: int = 16):
        if session is None:
            from etl.http import session
        self.prefix = prefix.rstrip("/")
        self.session = session
        self.workers = workers
        self.cache: dict[int, Indicator | None] = {}

    def fetch(self, ids) -> None:
        missing = sorted({int(i) for i in ids} - set(self.cache))
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for variable_id, indicator in zip(missing, pool.map(self._fetch_one, missing)):
                self.cache[variable_id] = indicator

    def get(self, variable_id) -> Indicator | None:
        variable_id = int(variable_id)
        if variable_id not in self.cache:
            self.fetch([variable_id])
        return self.cache[variable_id]

    def failed(self) -> list[int]:
        return sorted(i for i, indicator in self.cache.items() if indicator is None)

    def _fetch_one(self, variable_id: int) -> Indicator | None:
        try:
            response = self.session.get(f"{self.prefix}/{variable_id}.metadata.json", timeout=60)
            if not response.ok:
                return None
            return parse_metadata(response.json())
        except Exception:
            return None


def parse_metadata(meta: dict) -> Indicator:
    dims = meta.get("dimensions") or {}
    entities = {e["name"] for e in (dims.get("entities") or {}).get("values") or []}
    times = [v["id"] for v in (dims.get("years") or {}).get("values") or []]
    return Indicator(entities=entities, times=times, zero_day=(meta.get("display") or {}).get("zeroDay"))
