import functools
import os
import warnings
from typing import Any, NoReturn
from urllib.parse import quote

import pandas as pd
import pymysql
import structlog
from deprecated import deprecated
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError, PendingRollbackError
from sqlalchemy.orm import Session

from etl import config
from etl.exceptions import StagingServerUnavailable

log = structlog.get_logger()


def _handle_connection_error(e: OperationalError) -> NoReturn:
    """Handle database connection errors and raise more informative exceptions."""
    error_msg = str(e)

    # Check if it's a staging server connection issue
    if "Can't connect to MySQL server" in error_msg or "Temporary failure in name resolution" in error_msg:
        # Extract the host from config
        host = config.DB_HOST

        # Check if it's a staging server
        if host and host.startswith("staging-site-"):
            raise StagingServerUnavailable(
                f"Cannot connect to staging server '{host}'.\n\n"
                f"This usually happens when:\n"
                f"  • The PR is old and the staging server has been stopped/removed\n"
                f"  • The staging server hasn't been provisioned yet\n"
                f"  • There are network connectivity issues\n\n"
                f"Original error: {error_msg}"
            ) from e

    # Re-raise the original error if it's not a staging server issue
    raise e


def can_connect(conf: dict[str, Any] | None = None) -> bool:
    try:
        get_connection(conf=conf)
        return True
    except pymysql.OperationalError:
        return False


@deprecated("This function is deprecated. Instead, look at using etl.db.read_sql function.")
def get_connection(conf: dict[str, Any] | None = None) -> pymysql.Connection:
    "Connect to the Grapher database."
    cf: Any = dict_to_object(conf) if conf else config
    return pymysql.connect(
        db=cf.DB_NAME,
        host=cf.DB_HOST,
        port=cf.DB_PORT,
        user=cf.DB_USER,
        password=cf.DB_PASS,
        charset="utf8mb4",
        autocommit=True,
    )


def get_session(**kwargs) -> Session:
    """Get session with defaults."""
    return Session(get_engine(**kwargs))


@functools.cache
def _get_engine_cached(user: str, password: str, host: str, port: str, db_name: str, pid: int) -> Engine:
    return create_engine(
        f"mysql+pymysql://{user}:{quote(password)}@{host}:{port}/{db_name}",
        pool_size=30,  # Increase the pool size to allow higher GRAPHER_WORKERS
        max_overflow=30,  # Increase the max overflow limit to allow higher GRAPHER_WORKERS
        # MySQL closes connections that were idle for 8 hours. Replace those instead of failing on the first query of a
        # long-running process, such as the Wizard on a staging server that nobody opened since yesterday.
        pool_pre_ping=True,
    )


def get_engine(conf: dict[str, Any] | None = None) -> Engine:
    cf: Any = dict_to_object(d=conf) if conf else config
    # Memoize on the connection parameters, not on `cf`: `dict_to_object` returns a new object on every call, so
    # keying on it created (and kept alive forever) a new Engine, with its own pool of open connections, per call.
    # pid in memoization makes sure every process gets its own Engine
    pid = os.getpid()
    return _get_engine_cached(cf.DB_USER, cf.DB_PASS, cf.DB_HOST, str(cf.DB_PORT), cf.DB_NAME, pid)


def dict_to_object(d):
    return type("DynamicObject", (object,), d)()


def read_sql(sql: str, engine: Engine | Session | None = None, *args, **kwargs) -> pd.DataFrame:
    """Wrapper around pd.read_sql that creates a connection and closes it after reading the data.
    This adds overhead, so if you need performance, reuse the same connection and cursor.

    Text columns come back as object with None for NULL, as in pandas 2. pandas 3 reads them as `str` with
    NaN, which is truthy, so `row.get("title") or ""` and `if row["title"]` would treat NULL as text.
    """
    df = _read_sql(sql, engine, *args, **kwargs)
    if isinstance(df, pd.DataFrame):
        for col in df.columns[df.dtypes == "str"]:
            df[col] = df[col].astype(object).where(df[col].notna(), None)
    return df


def _read_sql(sql: str, engine: Engine | Session | None = None, *args, **kwargs) -> pd.DataFrame:
    engine = engine or get_engine()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        try:
            if isinstance(engine, Engine):
                with engine.connect() as con:
                    try:
                        return pd.read_sql(sql, con, *args, **kwargs)
                    except PendingRollbackError as e:
                        # Rollback and retry
                        log.error("PendingRollbackError occurred", error=str(e))
                        con.rollback()
                        return pd.read_sql(sql, con, *args, **kwargs)
            elif isinstance(engine, Session):
                try:
                    return pd.read_sql(sql, engine.bind, *args, **kwargs)
                except PendingRollbackError as e:
                    # Rollback and retry
                    log.error("PendingRollbackError occurred", error=str(e))
                    engine.rollback()
                    return pd.read_sql(sql, engine.bind, *args, **kwargs)
            else:
                raise ValueError(f"Unsupported engine type {type(engine)}")
        except OperationalError as e:
            _handle_connection_error(e)


def to_sql(df: pd.DataFrame, name: str, engine: Engine | Session | None = None, *args, **kwargs):
    """Wrapper around pd.to_sql that creates a connection and closes it after reading the data.
    This adds overhead, so if you need performance, reuse the same connection and cursor.
    """
    engine = engine or get_engine()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        try:
            if isinstance(engine, Engine):
                with engine.connect() as con:
                    return df.to_sql(name, con, *args, **kwargs)
            elif isinstance(engine, Session):
                return df.to_sql(name, engine.bind, *args, **kwargs)
            else:
                raise ValueError(f"Unsupported engine type {type(engine)}")
        except OperationalError as e:
            _handle_connection_error(e)


def production_or_master_env() -> config.OWIDEnv:
    """Return the production environment if available, otherwise staging-site-master."""
    if config.OWID_ENV.env_remote == "production":
        return config.OWID_ENV
    elif config.ENV_FILE_PROD:
        return config.OWIDEnv.from_env_file(config.ENV_FILE_PROD)
    else:
        log.warning("ENV file doesn't connect to production DB, comparing against staging-site-master")
        return config.OWIDEnv.from_staging("master")


def production_or_master_engine() -> Engine:
    """Return the production engine if available, otherwise connect to staging-site-master."""
    return production_or_master_env().get_engine()
