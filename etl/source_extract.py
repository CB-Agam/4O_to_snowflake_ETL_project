from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from time import perf_counter
from typing import Any

from monitoring.progress_registry import registry as progress

_SOURCE_RAW_TIMESTAMP_COLUMNS = {
    "CREATED_ON",
    "MODIFIED_ON",
    "CREATED_DATE",
    "MODIFIED_DATE",
    "CREATED_TIMESTAMP",
    "MODIFIED_TIMESTAMP",
    "UPDATED_ON",
    "UPDATED_TIMESTAMP",
    "BRANCH_DATE",  # Add any date columns from Branch MasterFile
    "LAST_MODIFIED",
    "EFFECTIVE_DATE",
}


def build_source_query(
    source_table: str,
    source_columns: Sequence[str],
    raw_text_columns: Sequence[str] = (),
) -> str:
    columns = [str(column).strip() for column in source_columns if str(column).strip()]
    if not columns:
        raise ValueError(f"No source columns provided for table: {source_table}")

    def quote_identifier(identifier: str) -> str:
        return "[" + identifier.replace("]", "]]") + "]"

    raw_text_column_names = {
        str(column).strip().upper().replace(" ", "_").replace("-", "_")
        for column in raw_text_columns
    }

    def source_expression(column: str) -> str:
        normalized = column.strip().upper().replace(" ", "_").replace("-", "_")
        if normalized in _SOURCE_RAW_TIMESTAMP_COLUMNS or normalized in raw_text_column_names:
            # Avoid ODBC conversion failures on invalid source dates.
            return f"CAST({quote_identifier(column)} AS VARCHAR)"
        return quote_identifier(column)

    selected_columns = ", ".join(source_expression(column) for column in columns)
    return f"SELECT {selected_columns} FROM {quote_identifier(source_table.strip())}"


@dataclass(frozen=True)
class SourceExtractionStats:
    rows_extracted: int
    query_seconds: float
    fetch_seconds: float
    consume_seconds: float


def _is_temporal_source_type(source_data_type: str) -> bool:
    normalized = source_data_type.strip().upper()
    return any(token in normalized for token in ("DATE", "TIME", "TIMESTAMP", "INTERVAL"))


def _is_undefined_source_type(source_data_type: str) -> bool:
    normalized = source_data_type.strip().upper().strip("() ")
    return not normalized or normalized in {"UNDEFINED", "UNKNOWN"}


def build_full_table_query(mapping_rows: Sequence[dict[str, str]], source_filter: str | None = None) -> str:
    source_rows = [
        row
        for row in mapping_rows
        if row.get("source_table", "").strip()
        and row.get("source_column", "").strip()
        and row.get("target_column", "").strip()
    ]
    if not source_rows:
        raise ValueError("The selected table has no complete source-to-target column mappings")

    source_tables = {row["source_table"].strip() for row in source_rows}
    if len(source_tables) != 1:
        raise ValueError("A full-table extraction requires all mapped columns to use one 4D source table")

    source_columns = list(dict.fromkeys(row["source_column"].strip() for row in source_rows))
    raw_text_columns = list(
        dict.fromkeys(
            row["source_column"].strip()
            for row in source_rows
            if (
                _is_temporal_source_type(row.get("source_data_type", ""))
                or _is_undefined_source_type(row.get("source_data_type", ""))
            )
        )
    )
    query = build_source_query(
        next(iter(source_tables)),
        source_columns,
        raw_text_columns=raw_text_columns,
    )
    if source_filter:
        query += f" WHERE {source_filter}"
    return query


class SourceRowCountUnavailable(RuntimeError):
    pass


def count_source_rows(source_connection: Any, source_table: str, source_filter: str | None = None) -> int:
    table_name = source_table.strip()
    if not table_name or "\x00" in table_name:
        raise ValueError(f"Invalid 4D source table name: {source_table!r}")
    quoted_table = "[" + table_name.replace("]", "]]" ) + "]"
    cursor = source_connection.cursor()
    try:
        progress.beat("count")
        sql = f"SELECT COUNT(*) FROM {quoted_table}"
        if source_filter:
            sql += f" WHERE {source_filter}"
        cursor.execute(sql)
        result = cursor.fetchone()
    finally:
        cursor.close()

    if not result or result[0] is None:
        raise SourceRowCountUnavailable(
            f"4D did not return a row count for {source_table}"
        )
    count = int(result[0])
    if count < 0:
        raise RuntimeError(f"4D returned an invalid row count for {source_table}: {count}")
    return count


def stream_source_batches(
    source_connection: Any,
    query: str,
    fetch_size: int,
    consume_batch: Callable[[Sequence[Sequence[Any]]], None],
) -> SourceExtractionStats:
    if fetch_size <= 0:
        raise ValueError("Fetch size must be greater than zero")
    if not query.strip():
        raise ValueError("Source query cannot be blank")

    cursor = source_connection.cursor()
    rows_extracted = 0
    batch_number = 0
    query_seconds = 0.0
    fetch_seconds = 0.0
    consume_seconds = 0.0
    try:
        started = perf_counter()
        progress.beat("query")
        cursor.execute(query)
        query_seconds = perf_counter() - started

        while True:
            started = perf_counter()
            progress.beat("fetch", batch=batch_number + 1)
            batch = cursor.fetchmany(fetch_size)
            fetch_seconds += perf_counter() - started
            if not batch:
                break
            batch_number += 1
            progress.beat("fetched", batch=batch_number, add_rows=len(batch))

            started = perf_counter()
            consume_batch(batch)
            consume_seconds += perf_counter() - started
            rows_extracted += len(batch)
    finally:
        cursor.close()

    return SourceExtractionStats(
        rows_extracted=rows_extracted,
        query_seconds=query_seconds,
        fetch_seconds=fetch_seconds,
        consume_seconds=consume_seconds,
    )
