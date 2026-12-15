"""Database access helpers for the OLTP source and the OLAP star schema."""
from __future__ import annotations

import contextlib
from typing import Any, Iterable, Sequence

import pandas as pd
import pymysql

import config


@contextlib.contextmanager
def olap_connection(autocommit: bool = False):
    """Connection to the star schema target database."""
    connection = pymysql.connect(
        host=config.OLAP_HOST,
        port=config.OLAP_PORT,
        user=config.OLAP_USER,
        password=config.OLAP_PASSWORD,
        database=config.OLAP_DB,
        charset="utf8mb4",
        autocommit=autocommit,
        connect_timeout=15,
        read_timeout=300,
        write_timeout=300,
    )
    try:
        yield connection
    finally:
        connection.close()


@contextlib.contextmanager
def oltp_connection():
    """Read-only connection to the operational source database."""
    connection = pymysql.connect(
        host=config.OLTP_HOST,
        port=config.OLTP_PORT,
        user=config.OLTP_USER,
        password=config.OLTP_PASSWORD,
        database=config.OLTP_DB,
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=15,
        read_timeout=300,
    )
    try:
        yield connection
    finally:
        connection.close()


def read_sql(connection, query: str, params: Sequence[Any] | None = None) -> pd.DataFrame:
    with connection.cursor(pymysql.cursors.DictCursor) as cursor:
        cursor.execute(query, params or ())
        rows = cursor.fetchall()
    frame = pd.DataFrame(rows)
    return frame


def _placeholder(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, float) and value != value:  # NaN
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        try:
            return value.item()
        except (ValueError, AttributeError):
            return value
    return value


def upsert_rows(
    connection,
    table: str,
    rows: Iterable[dict[str, Any]],
    key_columns: Sequence[str],
    update_columns: Sequence[str] | None = None,
    batch_size: int = config.BATCH_SIZE,
) -> int:
    """Idempotent load using ``INSERT ... ON DUPLICATE KEY UPDATE``."""
    rows = list(rows)
    if not rows:
        return 0
    columns = list(rows[0].keys())
    if update_columns is None:
        update_columns = [c for c in columns if c not in key_columns]
    elif not update_columns:
        # `dim_market_level` has no updatable attributes - it is fully
        # described by its natural key.  Emitting an empty
        # "ON DUPLICATE KEY UPDATE" clause is a syntax error, so the key
        # itself is re-assigned as a no-op instead.
        update_columns = [column for column in columns if column in key_columns]
    column_sql = ", ".join(f"`{column}`" for column in columns)
    placeholders = ", ".join(["%s"] * len(columns))
    update_sql = ", ".join(
        f"`{column}` = VALUES(`{column}`)" for column in update_columns
    )
    statement = (
        f"INSERT INTO `{table}` ({column_sql}) VALUES ({placeholders}) "
        f"ON DUPLICATE KEY UPDATE {update_sql}"
    )
    payload = [tuple(_placeholder(row.get(column)) for column in columns) for row in rows]

    written = 0
    with connection.cursor() as cursor:
        for start in range(0, len(payload), batch_size):
            cursor.executemany(statement, payload[start:start + batch_size])
            written += len(payload[start:start + batch_size])
    connection.commit()
    return written


def fetch_key_map(
    connection,
    table: str,
    key_columns: Sequence[str],
    value_column: str,
    where: str | None = None,
) -> dict[tuple, Any]:
    """Read the surrogate keys of a dimension table into a lookup dict."""
    columns = ", ".join(f"`{column}`" for column in key_columns)
    query = f"SELECT {columns}, `{value_column}` FROM `{table}`"
    if where:
        query += f" WHERE {where}"
    with connection.cursor() as cursor:
        cursor.execute(query)
        rows = cursor.fetchall()
    return {tuple(row[: len(key_columns)]): row[len(key_columns)] for row in rows}


def table_exists(connection, table: str) -> bool:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE table_schema = %s AND table_name = %s",
            (config.OLAP_DB, table),
        )
        return bool(cursor.fetchone()[0])


def truncate(connection, tables: Sequence[str]) -> None:
    with connection.cursor() as cursor:
        for table in tables:
            cursor.execute(f"DELETE FROM `{table}`")
    connection.commit()
