"""Shared client constructors."""

from typing import Any

import clickhouse_connect
import redis
from clickhouse_connect.driver.client import Client as CHClient
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from pulsegrid.common.settings import Settings


def clickhouse(s: Settings) -> CHClient:
    # No session: the client is shared across threads, and ClickHouse rejects
    # concurrent queries in one session.
    return clickhouse_connect.get_client(
        host=s.clickhouse_host,
        port=s.clickhouse_port,
        username=s.clickhouse_user,
        password=s.clickhouse_password,
        database=s.clickhouse_db,
        autogenerate_session_id=False,
    )


def postgres_pool(s: Settings, max_size: int = 10) -> ConnectionPool:
    kwargs: dict[str, Any] = {"row_factory": dict_row}
    pool = ConnectionPool(s.postgres_dsn, min_size=1, max_size=max_size, kwargs=kwargs, open=False)
    pool.open(wait=True, timeout=30)
    return pool


def redis_client(s: Settings) -> redis.Redis:
    return redis.Redis.from_url(s.redis_url, decode_responses=True)
