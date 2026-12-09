from __future__ import annotations

import logging
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from etl.table_status import TableStatusStore

logger = logging.getLogger(__name__)


def upload_table_batch_parallel(
    batch_id: str,
    status_store: TableStatusStore,
    export_dir: Path,
    archive_dir: Path,
    database: str,
    schema: str,
    upload_func,
    max_workers: int = 3,
    retry_attempts: int = 2,
    snowflake_connection=None,
) -> tuple[int, int, int]:
    """
    Upload all READY tables in parallel. Returns (total, succeeded, failed).
    If snowflake_connection is provided, it will be reused instead of creating new ones.
    """
    rows = status_store.eligible_rows(batch_id)
    if not rows:
        logger.info("No eligible tables for upload in batch %s", batch_id)
        return 0, 0, 0

    total = len(rows)
    succeeded = 0
    failed = 0
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {}
        
        for row in rows:
            table_name = row.table_name
            parquet_path = row.parquet_path
            
            if not parquet_path:
                logger.warning("Table %s has no parquet path", table_name)
                status_store.mark_upload_failed(
                    batch_id,
                    table_name,
                    "No parquet path in status record"
                )
                failed += 1
                continue
            
            full_path = export_dir / parquet_path
            if not full_path.exists():
                logger.warning("Parquet file not found: %s", full_path)
                status_store.mark_upload_failed(
                    batch_id,
                    table_name,
                    f"Parquet file not found: {full_path}"
                )
                failed += 1
                continue
            
            future = executor.submit(
                _upload_single_table,
                batch_id,
                table_name,
                full_path,
                status_store,
                database,
                schema,
                archive_dir,
                upload_func,
                retry_attempts,
                snowflake_connection,
            )
            futures[future] = table_name
        
        for future in as_completed(futures):
            table_name = futures[future]
            try:
                result = future.result()
                if result:
                    succeeded += 1
                    logger.info("Uploaded table %s successfully", table_name)
                else:
                    failed += 1
                    logger.error("Failed to upload table %s", table_name)
            except Exception as exc:
                failed += 1
                logger.exception("Upload error for table %s: %s", table_name, exc)
                try:
                    status_store.mark_upload_failed(
                        batch_id,
                        table_name,
                        f"Upload error: {str(exc)}"
                    )
                except Exception:
                    logger.exception("Could not mark %s as upload failed", table_name)
    
    logger.info(
        "Parallel upload completed: batch=%s total=%d succeeded=%d failed=%d",
        batch_id, total, succeeded, failed
    )
    return total, succeeded, failed


def _upload_single_table(
    batch_id: str,
    table_name: str,
    full_path: Path,
    status_store: TableStatusStore,
    database: str,
    schema: str,
    archive_dir: Path,
    upload_func,
    retry_attempts: int,
    snowflake_connection=None,
) -> bool:
    """Upload a single table with retry logic. Returns True if successful."""
    if not status_store.begin_upload(batch_id, table_name):
        logger.warning("Could not begin upload for %s (already uploading or uploaded)", table_name)
        return False
    
    try:
        loaded_rows = upload_func(
            full_path,
            database,
            schema,
            retry_attempts,
            snowflake_connection,
        )
        
        status_store.mark_uploaded(batch_id, table_name, loaded_rows)
        
        archive_path = archive_dir / table_name / full_path.name
        archive_path.parent.mkdir(parents=True, exist_ok=True)
        
        try:
            full_path.rename(archive_path)
            status_store.record_archive(batch_id, table_name, archive_path)
            logger.info("Archived %s to %s", table_name, archive_path)
        except Exception as exc:
            logger.warning("Could not archive %s: %s", table_name, exc)
        
        return True
    
    except Exception as exc:
        logger.exception("Upload failed for %s", table_name)
        try:
            status_store.mark_upload_failed(
                batch_id,
                table_name,
                str(exc)
            )
        except Exception:
            logger.exception("Could not mark %s as upload failed", table_name)
        return False
