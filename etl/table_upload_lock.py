"""Snowflake table lock for Parquet uploads."""

from uuid import uuid4

_STATE_NAME = "ETL_TABLE_UPLOAD_LOCKS"
_LOCK_TTL_HOURS = 24


def _quote_identifier(identifier: str) -> str:
    if not identifier:
        raise ValueError("SQL identifiers cannot be blank")
    return '"' + identifier.replace('"', '""') + '"'


def acquire_table_upload_lock(cursor, connection, database: str, schema: str, table_name: str) -> dict[str, str]:
    state_table = ".".join(
        _quote_identifier(part) for part in (database, schema, _STATE_NAME)
    )
    cursor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {state_table} (
            TABLE_NAME VARCHAR(255) NOT NULL,
            STRATEGY VARCHAR(40) NOT NULL,
            INITIALIZED BOOLEAN NOT NULL DEFAULT FALSE,
            LAST_WATERMARK TIMESTAMP_NTZ,
            LAST_SUCCESS_BATCH_ID VARCHAR(36),
            LAST_SOURCE_COUNT NUMBER(38, 0),
            LOCK_OWNER VARCHAR(36),
            LOCK_EXPIRES_AT TIMESTAMP_NTZ
        )
        """
    )
    owner = str(uuid4())
    rows = cursor.execute(
        f"SELECT STRATEGY FROM {state_table} WHERE TABLE_NAME = %s",
        (table_name,),
    ).fetchall()
    if len(rows) > 1:
        raise RuntimeError(f"Upload lock table has duplicate rows for {table_name}")
    strategy = str(rows[0][0]) if rows else "ROW_HASH"
    if strategy not in {"KEY_TIMESTAMP", "ROW_HASH"}:
        raise RuntimeError(f"Invalid lock strategy for {table_name}: {strategy!r}")
    cursor.execute(
        f"""
        MERGE INTO {state_table} target
        USING (SELECT %s AS TABLE_NAME, %s AS STRATEGY) source
          ON target.TABLE_NAME = source.TABLE_NAME
        WHEN NOT MATCHED THEN INSERT (TABLE_NAME, STRATEGY, INITIALIZED)
             VALUES (source.TABLE_NAME, source.STRATEGY, FALSE)
        """,
        (table_name, strategy),
    )
    count = cursor.execute(
        f"SELECT COUNT(*) FROM {state_table} WHERE TABLE_NAME = %s",
        (table_name,),
    ).fetchone()[0]
    if count != 1:
        raise RuntimeError(
            f"Upload lock table has {count} rows for {table_name}; expected exactly one. "
            "Resolve duplicate lock rows before running."
        )
    cursor.execute(
        f"""
        UPDATE {state_table}
        SET LOCK_OWNER = %s,
            LOCK_EXPIRES_AT = DATEADD('hour', %s, CURRENT_TIMESTAMP())
        WHERE TABLE_NAME = %s
          AND STRATEGY = %s
          AND (LOCK_OWNER IS NULL OR LOCK_EXPIRES_AT < CURRENT_TIMESTAMP())
        """,
        (owner, _LOCK_TTL_HOURS, table_name, strategy),
    )
    if cursor.rowcount != 1:
        connection.rollback()
        raise RuntimeError(
            f"Another upload holds the lock for {table_name}, or its lock row "
            "uses a different strategy"
        )
    connection.commit()
    return {"state_table": state_table, "owner": owner, "strategy": strategy}


def release_table_upload_lock(cursor, connection, lock: dict[str, str], table_name: str) -> None:
    cursor.execute(
        f"""
        UPDATE {lock["state_table"]}
        SET LOCK_OWNER = NULL, LOCK_EXPIRES_AT = NULL
        WHERE TABLE_NAME = %s AND LOCK_OWNER = %s
        """,
        (table_name, lock["owner"]),
    )
    connection.commit()
