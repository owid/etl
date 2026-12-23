"""What staging charts are compared against: production, or a copy of it when production's database can't be read."""

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import requests
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from structlog import get_logger

from apps.wizard.app_pages.chart_diff.chart_diff import CONFIG_KEYS_IGNORE
from etl.config import OWIDEnv
from etl.exceptions import StagingServerUnavailable
from etl.http import session as http_session

log = get_logger()

PRODUCTION_SITE = "https://ourworldindata.org"
# Fields `Chart.config` adds from the `charts` table, and the schema version: the public config has its own.
NOT_IN_LIVE_CONFIG = {*CONFIG_KEYS_IGNORE, "isInheritanceEnabled", "forceDatapage"}


class IndicatorAPI(Protocol):
    """Where an environment serves its indicators' data and metadata (`OWIDEnv` has both methods)."""

    def indicator_data_url(self, variable_id: int) -> str: ...

    def indicator_metadata_url(self, variable_id: int) -> str: ...


class ProductionAPI:
    """Production's public data API, which needs no credentials."""

    url = "https://api.ourworldindata.org/v1/indicators"

    def indicator_data_url(self, variable_id: int) -> str:
        return f"{self.url}/{variable_id}.data.json"

    def indicator_metadata_url(self, variable_id: int) -> str:
        return f"{self.url}/{variable_id}.metadata.json"


@dataclass
class Target:
    """The environment whose charts count as production's."""

    env: OWIDEnv
    api: IndicatorAPI
    # Why production's database wasn't used, or None when it was
    fallback_reason: str | None = None

    @property
    def is_copy(self) -> bool:
        return self.fallback_reason is not None


def get_target(env_file_prod: str | Path | None) -> Target:
    """Production, or `staging-site-master` (a copy of it) when there is no working connection to its database.

    The copy only stands in for the chart configs. The indicators keep production's ids in it, so their data is read
    from production's public API, which is always current.
    """
    if env_file_prod is None:
        reason = "ENV_FILE_PROD isn't set"
    else:
        env = OWIDEnv.from_env_file(str(env_file_prod))
        try:
            with env.engine.connect() as connection:
                connection.execute(text("SELECT 1"))
            return Target(env=env, api=env)
        except (SQLAlchemyError, StagingServerUnavailable) as e:
            # The driver's own message, without the SQL and the link SQLAlchemy adds
            reason = f"the connection failed: {getattr(e, 'orig', None) or e}"
    log.warning(f"No connection to production ({reason}). Comparing against `staging-site-master`, a copy of it.")
    return Target(env=OWIDEnv.from_staging("master"), api=ProductionAPI(), fallback_reason=reason)


@dataclass
class LiveCheck:
    """Whether a chart on production is still the one in the copy."""

    # The live config, when it could be read
    config: dict[str, Any] | None
    # Why the chart can't be approved against the copy, or None when the copy is current
    problem: str | None


def check_live_config(copy: dict[str, Any], slug: str | None, published: bool) -> LiveCheck:
    """Compare a chart of the copy with the config the live site serves, to catch edits made after the copy."""
    if not published or not slug:
        return LiveCheck(None, "not checked against the live site: it isn't published there")
    url = f"{PRODUCTION_SITE}/grapher/{slug}.config.json"
    try:
        # A value no earlier request used, so that no cache answers with an older config
        response = http_session.get(url, params={"nocache": str(time.time_ns())}, timeout=60)
        response.raise_for_status()
        live = response.json()
    except (requests.RequestException, ValueError) as e:
        return LiveCheck(None, f"not checked against the live site: {e}")
    if live.get("id") != copy.get("id"):
        return LiveCheck(None, f"not checked against the live site: {url} now serves chart {live.get('id')}")
    if _comparable(live) != _comparable(copy):
        fields = sorted(
            k for k in {*live, *copy} - NOT_IN_LIVE_CONFIG if _comparable(live).get(k) != _comparable(copy).get(k)
        )
        return LiveCheck(live, f"edited on production since the copy was made ({', '.join(fields)})")
    return LiveCheck(live, None)


def _comparable(config: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in config.items() if k not in NOT_IN_LIVE_CONFIG}
