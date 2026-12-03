import os
from contextlib import asynccontextmanager
from typing import Any, Iterator, Optional

import anyio.to_thread
from fastapi import FastAPI
from psycopg2.pool import ThreadedConnectionPool

TIMESCALEDB_DEV_DBNAME = "dashboardeelmobiliteit-timescaledb-dev"

pgpool: Optional[ThreadedConnectionPool] = None
timescaledb_pgpool: Optional[ThreadedConnectionPool] = None


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _session_options() -> str:
    options = []
    statement_timeout = _env_int("DB_STATEMENT_TIMEOUT_MS", 120_000)
    idle_timeout = _env_int("DB_IDLE_IN_TRANSACTION_TIMEOUT_MS", 60_000)
    if statement_timeout > 0:
        options.append("-c statement_timeout={}".format(statement_timeout))
    if idle_timeout > 0:
        options.append(
            "-c idle_in_transaction_session_timeout={}".format(idle_timeout)
        )
    return " ".join(options)


def _connection_params(
    dbname: Optional[str],
    env_keys: tuple[tuple[str, str], ...],
    application_name: str,
) -> dict[str, Any]:
    params: dict[str, Any] = {}
    if dbname:
        params["dbname"] = dbname
    for env_key, option in env_keys:
        value = os.getenv(env_key)
        if value:
            params[option] = value
    params.setdefault("application_name", application_name)
    params.setdefault("connect_timeout", str(_env_int("DB_CONNECT_TIMEOUT", 5)))
    params.setdefault("keepalives_idle", str(_env_int("DB_KEEPALIVES_IDLE", 30)))
    session_options = _session_options()
    if session_options:
        params.setdefault("options", session_options)
    return params


def build_main_conn_params() -> dict[str, Any]:
    return _connection_params(
        dbname=os.getenv("DB_NAME"),
        env_keys=(
            ("DB_HOST", "host"),
            ("DB_USER", "user"),
            ("DB_PASSWORD", "password"),
            ("DB_PORT", "port"),
        ),
        application_name="dashboard-api",
    )


def build_timescaledb_conn_params() -> dict[str, Any]:
    dbname = (
        TIMESCALEDB_DEV_DBNAME
        if os.getenv("DEV") == "true"
        else os.getenv("TIMESCALEDB_NAME")
    )
    return _connection_params(
        dbname=dbname,
        env_keys=(
            ("TIMESCALE_DB_HOST", "host"),
            ("TIMESCALE_DB_USER", "user"),
            ("TIMESCALE_DB_PASSWORD", "password"),
            ("TIMESCALE_DB_PORT", "port"),
        ),
        application_name="dashboard-api-timescaledb",
    )


def _pool_limits(prefix: str) -> tuple[int, int]:
    minconn = max(1, _env_int("{}_POOL_MIN".format(prefix), 4))
    maxconn = max(1, _env_int("{}_POOL_MAX".format(prefix), 10))
    return minconn, max(minconn, maxconn)


def _configure_thread_limiter() -> None:
    # Requests run in Starlette's threadpool. Keep that pool no larger than the
    # database pools, otherwise extra threads just block on (or exhaust) the
    # connections instead of queueing.
    default_limit = max(
        _env_int("DB_POOL_MAX", 10),
        _env_int("TIMESCALE_DB_POOL_MAX", 10),
    )
    limit = _env_int("WEB_THREADS", default_limit)
    if limit > 0:
        anyio.to_thread.current_default_thread_limiter().total_tokens = limit


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pgpool, timescaledb_pgpool
    pgpool = ThreadedConnectionPool(
        *_pool_limits("DB"), **build_main_conn_params()
    )
    timescaledb_pgpool = ThreadedConnectionPool(
        *_pool_limits("TIMESCALE_DB"), **build_timescaledb_conn_params()
    )
    _configure_thread_limiter()
    try:
        yield
    finally:
        if pgpool is not None:
            pgpool.closeall()
            pgpool = None
        if timescaledb_pgpool is not None:
            timescaledb_pgpool.closeall()
            timescaledb_pgpool = None


def get_conn() -> Iterator[Any]:
    if pgpool is None:
        raise RuntimeError("Main database pool is not initialized")
    conn = pgpool.getconn()
    try:
        # The API is read-heavy and its writes are single statements, so no
        # transaction is needed. Autocommit avoids a COMMIT/ROLLBACK round trip
        # per request and keeps connections from idling in a transaction.
        conn.autocommit = True
        yield conn
    finally:
        pgpool.putconn(conn)


def get_timescaledb_conn() -> Iterator[Any]:
    if timescaledb_pgpool is None:
        raise RuntimeError("TimescaleDB pool is not initialized")
    conn = timescaledb_pgpool.getconn()
    try:
        conn.autocommit = True
        yield conn
    finally:
        timescaledb_pgpool.putconn(conn)
