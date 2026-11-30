#!/usr/bin/env python3
"""Fetch Definitions on Demand (DoDs) for the DoD Syntax VS Code extension.

Usage:
    fetch_dod.py <name> [<name> ...]   the definitions of these DoDs
    fetch_dod.py --names               every DoD name, for autocomplete

Prints exactly one line of JSON to stdout. Everything else, ETL log lines included, goes to stderr, so the
extension can parse stdout.

Production text comes from the first of these sources that answers:
1. The internal Datasette, over Tailscale: a copy of production, up to a few days behind.
2. The production MySQL database, when an env file points at it (ENV_FILE_PROD, `.env.prod`, or a `.env` with
   DB_NAME=live_grapher).
3. The public `dods.json` that is baked with the site.
When the Datasette answers, the DoDs it lacks or whose text differs from staging are read again from the next source,
and `--names` adds the names that source has, so the Datasette's lag doesn't make a DoD look missing from production.
If no later source answers, the hover says that production couldn't be confirmed.

DoDs are edited on staging first and synced to production later. So when `STAGING` resolves to a branch, that
branch's staging server is read too, and a DoD whose staging text differs from production is reported with both
texts, so the hover can say which one is not on production yet.
"""

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

# Keep stdout for the JSON reply only: ETL modules log to stdout, and a log line there breaks the extension's parsing.
_STDOUT = sys.stdout
sys.stdout = sys.stderr

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

PUBLIC_DODS_URL = "https://ourworldindata.org/dods.json"
# Seconds to wait for a connection, so an unreachable source (off the tailnet, a dead tunnel) fails fast.
CONNECT_TIMEOUT = 4
READ_TIMEOUT = 20
DATASETTE_PAGE_SIZE = 1000

DOD_COLUMNS = "d.name, d.content, d.updatedAt, u.fullName AS lastUpdatedBy"
DOD_FROM = "FROM dods d LEFT JOIN users u ON d.lastUpdatedUserId = u.id"

USAGE = "Usage: fetch_dod.py --names | fetch_dod.py <dod_name> [<dod_name> ...]"


def main() -> None:
    args = sys.argv[1:]
    try:
        if not args:
            result = {"success": False, "error": USAGE}
        elif args == ["--names"]:
            result = fetch_all_dod_names()
        else:
            result = fetch_dods(args)
    except Exception as e:
        result = {"success": False, "error": f"{type(e).__name__}: {e}"}
    _STDOUT.write(json.dumps(result, default=str) + "\n")
    _STDOUT.flush()


def fetch_dods(names: list[str]) -> dict[str, Any]:
    """Return each DoD's text, flagging DoDs whose staging text is not on production yet."""
    branch = _staging_branch()
    staging: dict[str, dict] | None = None
    staging_error = None
    if branch:
        try:
            staging = _query_mysql(_staging_conf(branch), names)
        except Exception as e:
            staging_error = _short_error(e)
    production, production_labels, unconfirmed, production_errors = _read_production(names, staging)

    if production is None and staging is None:
        errors = production_errors + ([f"staging-site-{branch}: {staging_error}"] if branch else [])
        return {"success": False, "error": "Couldn't read DoDs from any source. " + "; ".join(errors)}

    staging_label = f"staging-site-{branch}"
    dods = {}
    for name in names:
        dod = _resolve(
            name,
            production=None if production is None else production.get(name),
            production_label=production_labels.get(name),
            staging=None if staging is None else staging.get(name),
            staging_label=staging_label,
        )
        if production is None:
            dod["production_error"] = (
                f"Couldn't read production, so its text may differ from this one ({'; '.join(production_errors)})."
            )
        elif name in unconfirmed:
            # The lagging Datasette copy disagrees with staging (or lacks the DoD), and no live source answered.
            dod["production_error"] = (
                "The production text comes from the internal Datasette copy, which can be a few days behind, and no "
                f"live source answered to confirm it ({'; '.join(production_errors)})."
            )
            if not dod["success"]:
                dod["error"] += f" {dod['production_error']}"
        if staging_error and _is_unknown_host(staging_error):
            dod["staging_error"] = f"No {staging_label} server found, so staging edits aren't shown."
        elif staging_error:
            dod["staging_error"] = f"Couldn't reach {staging_label}, so staging edits aren't shown ({staging_error})."
        dods[name] = dod
    return {"success": True, "dods": dods}


def fetch_all_dod_names() -> dict[str, Any]:
    """Return every DoD name on production, plus any that exist only on the branch's staging server."""
    names: set[str] = set()
    errors = []
    # Read sources until one that doesn't lag answers, so DoDs too new for the Datasette copy are listed too.
    for label, read, lags in _production_sources():
        try:
            names |= set(read(None))
        except Exception as e:
            errors.append(f"{label}: {_short_error(e)}")
            continue
        if not lags:
            break

    branch = _staging_branch()
    if branch:
        try:
            names |= set(_query_mysql(_staging_conf(branch), None))
        except Exception as e:
            errors.append(f"staging-site-{branch}: {_short_error(e)}")

    if not names:
        return {"success": False, "error": "Couldn't read DoD names from any source. " + "; ".join(errors)}
    return {"success": True, "dod_names": sorted(names)}


def _resolve(
    name: str,
    production: dict | None,
    production_label: str | None,
    staging: dict | None,
    staging_label: str,
) -> dict[str, Any]:
    """Pick the text to show for one DoD and say how staging and production relate.

    On a branch with a staging server, the staging text comes first: it is what that server's charts show. When
    production's text differs, it is attached, and the status says which of the two is newer.
    """
    if production is None and staging is None:
        return {"success": False, "dod_name": name, "error": f"DoD '{name}' not found."}

    if staging is None:
        assert production is not None
        return {"success": True, **production, "source": production_label}

    if production is None:
        return {"success": True, **staging, "source": staging_label, "staging_status": "staging_only"}

    if not _text_differs(staging, production):
        return {"success": True, **staging, "source": f"{staging_label} (same as {production_label})"}

    # Staging servers start from a copy of production, so a staging text older than production's is a stale copy,
    # not an edit. Without both dates (the public dods.json has none), which one is newer is unknown.
    if not (production.get("updatedAt") and staging.get("updatedAt")):
        status = "differs_from_production"
    elif staging["updatedAt"] < production["updatedAt"]:
        status = "production_newer"
    else:
        status = "edited_on_staging"
    return {
        "success": True,
        **staging,
        "source": staging_label,
        "staging_status": status,
        "production": {**production, "source": production_label},
    }


def _read_production(
    names: list[str], staging: dict[str, dict] | None
) -> tuple[dict[str, dict] | None, dict[str, str], list[str], list[str]]:
    """Read the DoDs from the first production source that answers.

    Returns the records, the source each came from, the names that couldn't be confirmed, and the errors.

    The Datasette copy can be a few days behind, so the DoDs it lacks, or whose text differs from staging, are read
    again from the next source that answers. Otherwise a DoD synced to production in the last few days would be
    reported as not on production yet. If no such source answers, those names are returned as unconfirmed.
    """
    errors: list[str] = []
    records: dict[str, dict] | None = None
    labels: dict[str, str] = {}
    unconfirmed: list[str] = []
    for label, read, lags in _production_sources():
        to_read = names if records is None else unconfirmed
        if not to_read:
            break
        try:
            found = read(to_read)
        except Exception as e:
            errors.append(f"{label}: {_short_error(e)}")
            continue
        if records is None:
            records = found
            labels = {name: label for name in found}
            if lags:
                unconfirmed = _unconfirmed(names, records, staging)
                continue
        else:
            for name, record in found.items():
                if name not in records or _text_differs(record, records[name]):
                    records[name] = record
                    labels[name] = label
            unconfirmed = []
        break
    return records, labels, unconfirmed, errors


def _unconfirmed(names: list[str], production: dict[str, dict], staging: dict[str, dict] | None) -> list[str]:
    """Names that a lagging production copy lacks, or whose text differs from the staging text."""
    return [
        name
        for name in names
        if name not in production
        or (staging is not None and name in staging and _text_differs(staging[name], production[name]))
    ]


def _text_differs(a: dict, b: dict) -> bool:
    return a["content"].strip() != b["content"].strip()


def _production_sources():
    """Yield (label, reader, lags behind production) for each production source, in order of preference."""
    yield "production (internal Datasette, via Tailscale)", _query_datasette, True
    for conf in _production_mysql_confs():
        yield f"production (MySQL at {conf.DB_HOST})", lambda names, conf=conf: _query_mysql(conf, names), False
    yield "production (public dods.json)", _read_public_json, False


def _query_datasette(names: list[str] | None) -> dict[str, dict]:
    """Read DoDs from the internal Datasette's copy of production. It is reachable only over Tailscale."""
    from etl.analytics.config import OWID_DATASETTE_JSON_URL
    from etl.http import session

    params: dict[str, str] = {"_shape": "objects"}
    where = ""
    if names is not None:
        placeholders = ", ".join(f":p{i}" for i in range(len(names)))
        where = f"WHERE d.name IN ({placeholders})"
        params |= {f"p{i}": n for i, n in enumerate(names)}

    rows: list[dict] = []
    # Datasette returns at most 1,000 rows per query, so page through it.
    while True:
        sql = f"SELECT {DOD_COLUMNS} {DOD_FROM} {where} ORDER BY d.name LIMIT {DATASETTE_PAGE_SIZE} OFFSET {len(rows)}"
        response = session.get(
            OWID_DATASETTE_JSON_URL, params={**params, "sql": sql}, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)
        )
        data = response.json()
        # A failed query comes back as JSON with `rows: []`, so check the error flag, not just the rows.
        if not response.ok or data.get("ok") is False or data.get("error"):
            raise RuntimeError(f"query failed: {data.get('error') or response.status_code}")
        rows.extend(data["rows"])
        if len(data["rows"]) < DATASETTE_PAGE_SIZE:
            break
    return {row["name"]: _record(row) for row in rows}


def _read_public_json(names: list[str] | None) -> dict[str, dict]:
    """Read DoDs from the public dods.json baked with the site. It has the text only: no dates or authors."""
    from etl.http import session

    response = session.get(PUBLIC_DODS_URL, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
    response.raise_for_status()
    dods = response.json()
    wanted = dods if names is None else [n for n in names if n in dods]
    return {name: {"name": name, "content": dods[name]["text"]} for name in wanted}


def _query_mysql(conf: Any, names: list[str] | None) -> dict[str, dict]:
    """Read DoDs from a grapher MySQL database."""
    import pymysql

    sql = f"SELECT {DOD_COLUMNS} {DOD_FROM}"
    if names is not None:
        sql += f" WHERE d.name IN ({', '.join(['%s'] * len(names))})"
    connection = pymysql.connect(
        host=conf.DB_HOST,
        port=int(conf.DB_PORT),
        user=conf.DB_USER,
        password=conf.DB_PASS,
        database=conf.DB_NAME,
        charset="utf8mb4",
        connect_timeout=CONNECT_TIMEOUT,
        read_timeout=READ_TIMEOUT,
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, names)
            rows = cursor.fetchall()
    finally:
        connection.close()
    return {row["name"]: _record(row) for row in rows}


def _production_mysql_confs() -> list[Any]:
    """Return the configs of the production MySQL databases that env files point at, without duplicates."""
    from dotenv import dotenv_values

    from etl.config import ENV_FILE_PROD, OWIDEnv

    env_files = []
    if ENV_FILE_PROD and Path(ENV_FILE_PROD).exists():
        env_files.append(Path(ENV_FILE_PROD))
    if (REPO_ROOT / ".env.prod").exists():
        env_files.append(REPO_ROOT / ".env.prod")
    # Read `.env` raw, bypassing the STAGING override applied to OWID_ENV.
    if (REPO_ROOT / ".env").exists() and dotenv_values(REPO_ROOT / ".env").get("DB_NAME") == "live_grapher":
        env_files.append(REPO_ROOT / ".env")

    confs = []
    for env_file in env_files:
        conf = OWIDEnv.from_env_file(str(env_file)).conf
        if not any((c.DB_HOST, c.DB_PORT, c.DB_NAME) == (conf.DB_HOST, conf.DB_PORT, conf.DB_NAME) for c in confs):
            confs.append(conf)
    return confs


def _staging_branch() -> str | None:
    """Return the branch whose staging server holds in-progress DoD edits, if `STAGING` points at one."""
    from etl.config import STAGING

    return STAGING or None


def _staging_conf(branch: str) -> Any:
    from etl.config import OWIDEnv

    return OWIDEnv.from_staging(branch).conf


def _record(row: dict) -> dict[str, Any]:
    """Keep the fields the hover shows, with the date as an ISO string so sources compare."""
    updated_at = row.get("updatedAt")
    if isinstance(updated_at, datetime):
        updated_at = updated_at.isoformat()
    return {
        "name": row["name"],
        "content": row["content"],
        "updatedAt": updated_at,
        "lastUpdatedBy": row.get("lastUpdatedBy"),
    }


def _is_unknown_host(error: str) -> bool:
    """Whether a connection error means the host name doesn't resolve, e.g. a branch without a staging server."""
    return any(s in error for s in ("nodename nor servname", "Name or service not known", "Errno -2", "Errno 8"))


def _short_error(e: Exception) -> str:
    """First line of an exception's message, which is what matters in a hover."""
    message = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
    return message[:300]


if __name__ == "__main__":
    main()
