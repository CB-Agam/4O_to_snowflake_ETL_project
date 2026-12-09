"""
Helper module for claims-specific Parquet processing.

Handles adding extraction metadata columns (like EXTRACTION_MONTH) to Parquet files
after extraction.
"""

from __future__ import annotations

import logging
from pathlib import Path
from datetime import datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


def get_previous_month_string() -> str:
    """Get the previous month as a string in format 'YYYY-MM'."""
    today = datetime.now()
    first_day_this_month = today.replace(day=1)
    last_day_prev_month = first_day_this_month - timedelta(days=1)
    return last_day_prev_month.strftime("%Y-%m")


def add_extraction_month_column(parquet_path: Path, extraction_month: str | None = None) -> None:
    """
    Add EXTRACTION_MONTH column to an existing Parquet file.
    
    Args:
        parquet_path: Path to the Parquet file
        extraction_month: Month string (YYYY-MM). If None, uses previous month.
    
    Raises:
        FileNotFoundError: If the Parquet file doesn't exist
        RuntimeError: If the file cannot be read or written
    """
    if not parquet_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")
    
    if extraction_month is None:
        extraction_month = get_previous_month_string()
    
    try:
        # Read existing Parquet file
        parquet_file = pq.ParquetFile(parquet_path)
        original_table = parquet_file.read()
        
        # Add EXTRACTION_MONTH column
        num_rows = original_table.num_rows
        extraction_month_array = pa.array(
            [extraction_month] * num_rows,
            type=pa.string()
        )
        
        # Create new table with the additional column
        new_columns = list(original_table.columns) + [extraction_month_array]
        new_names = list(original_table.column_names) + ["EXTRACTION_MONTH"]
        new_table = pa.Table.from_arrays(new_columns, names=new_names)
        
        # Preserve metadata from original
        original_metadata = original_table.schema.metadata or {}
        new_schema = new_table.schema.with_metadata(original_metadata)
        new_table = new_table.cast(new_schema)
        
        # Write back to the same file
        pq.write_table(new_table, parquet_path, compression="snappy")
        logger.info(
            "Added EXTRACTION_MONTH column to %s (month=%s, rows=%d)",
            parquet_path, extraction_month, num_rows
        )
    
    except Exception as exc:
        logger.exception("Failed to add EXTRACTION_MONTH column to %s: %s", parquet_path, exc)
        raise RuntimeError(f"Failed to process Parquet file {parquet_path}: {exc}") from exc
