from __future__ import annotations

import base64
import logging
import re
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Sequence
from uuid import UUID

logger = logging.getLogger(__name__)


def _safe_path_component(value: str, label: str) -> str:
    component = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip()).strip("_")
    if not component:
        raise ValueError(f"{label} must contain at least one alphanumeric character")
    return component


def _raw_value_as_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, bytes):
        return "base64:" + base64.b64encode(value).decode("ascii")
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, int):
        return str(value)
    return str(value)


def _normalize_timestamp_text(value: str, column_name: str) -> str | None:
    value = value.strip()
    if not value:
        return value

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        parsed = None

    if parsed is None:
        slash_date = re.fullmatch(
            r"(\d{1,2})/(\d{1,2})/(\d{4})(?:[ T](\d{1,2}:\d{2}:\d{2}(?:\.\d{1,6})?))?",
            value,
        )
        if slash_date:
            first, second = int(slash_date.group(1)), int(slash_date.group(2))
            if first > 12 and second <= 12:
                date_format = "%d/%m/%Y"
            elif second > 12 and first <= 12:
                date_format = "%m/%d/%Y"
            else:
                date_format = "%d/%m/%Y"
            time_value = slash_date.group(4)
            format_string = date_format
            if time_value:
                format_string += " %H:%M:%S"
                if "." in time_value:
                    format_string += ".%f"
            try:
                parsed = datetime.strptime(value, format_string)
            except ValueError:
                parsed = None

    if parsed is None:
        for format_string in (
            "%Y/%m/%d %H:%M:%S.%f",
            "%Y/%m/%d %H:%M:%S",
            "%Y/%m/%d",
            "%Y-%m-%d",
        ):
            try:
                parsed = datetime.strptime(value, format_string)
                break
            except ValueError:
                continue

    if parsed is None:
        logger.debug(
            "Preserving unparsed source timestamp for %s: %r",
            column_name,
            value,
        )
        return value
    return parsed.isoformat(sep=" ")


def _mapped_value_as_text(value: Any, snowflake_type: str, column_name: str) -> str | None:
    text = _raw_value_as_text(value)
    if text is None:
        return None
    normalized_type = re.sub(r"/\*.*?\*/", "", snowflake_type, flags=re.DOTALL)
    normalized_type = normalized_type.strip().upper()
    if normalized_type.startswith("TIMESTAMP"):
        return _normalize_timestamp_text(text, column_name)
    return text


def _mapping_for_export(
    mapping_rows: Sequence[dict[str, str]],
) -> tuple[str, str, list[str], list[str], list[dict[str, str]]]:
    source_rows = [
        row
        for row in mapping_rows
        if row.get("source_table", "").strip()
        and row.get("source_column", "").strip()
        and row.get("target_table", "").strip()
        and row.get("target_column", "").strip()
    ]
    if not source_rows:
        raise ValueError("The selected table has no complete source-to-target column mappings")

    source_tables = {row["source_table"].strip() for row in source_rows}
    target_tables = {row["target_table"].strip() for row in source_rows}
    if len(source_tables) != 1:
        raise ValueError("A Parquet export requires all mapped columns to use one 4D source table")
    if len(target_tables) != 1:
        raise ValueError("A Parquet export requires all mapped columns to use one Snowflake target table")

    target_columns = [row["target_column"].strip() for row in source_rows]
    normalized_targets = [column.upper() for column in target_columns]
    if len(normalized_targets) != len(set(normalized_targets)):
        raise ValueError("The mapping contains duplicate Snowflake target columns")

    source_columns = list(dict.fromkeys(row["source_column"].strip() for row in source_rows))
    return (
        next(iter(source_tables)),
        next(iter(target_tables)),
        source_columns,
        target_columns,
        source_rows,
    )
