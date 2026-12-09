r"""
Upload a specific batch by ID to Snowflake.

Usage:
    python .\scripts\upload_batch_by_id.py --batch-id "2bb11527-25a6-47ff-bb08-723c3ddcf4dc"
    python .\scripts\upload_batch_by_id.py --batch-id "2bb11527-25a6-47ff-bb08-723c3ddcf4dc" --schema CLAIMS_SOURCE
    python .\scripts\upload_batch_by_id.py --batch-id "2bb11527-25a6-47ff-bb08-723c3ddcf4dc" --archive
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.logging_config import configure_logging
from config.settings import settings
from connections.snowflake_connection import (
    close_snowflake_connection,
    connect_to_snowflake,
)
from scripts.upload_parquet_exports import _upload_file_wrapper

logger = logging.getLogger(__name__)


def find_parquet_files(export_dir: Path, batch_id: str) -> list[Path]:
    """Find all Parquet files for a specific batch ID."""
    files = []
    for parquet_file in export_dir.rglob("*.parquet"):
        # Check if batch_id is in the path
        if batch_id in str(parquet_file):
            files.append(parquet_file)
    return sorted(files)


def upload_batch(
    batch_id: str,
    export_dir: Path,
    database: str,
    schema: str,
    archive: bool = False,
) -> tuple[int, int, int]:
    """
    Upload all Parquet files for a batch ID to Snowflake.
    
    Returns: (total, succeeded, failed)
    """
    # Find all Parquet files for this batch
    parquet_files = find_parquet_files(export_dir, batch_id)
    
    if not parquet_files:
        logger.warning("No Parquet files found for batch ID: %s", batch_id)
        print(f"WARNING: No Parquet files found for batch ID: {batch_id}")
        print(f"\nSearched in: {export_dir}")
        print(f"Batch ID: {batch_id}")
        
        # List available batches
        print("\nAvailable batches:")
        for table_dir in sorted(export_dir.iterdir()):
            if table_dir.is_dir():
                for batch_dir in sorted(table_dir.iterdir()):
                    if batch_dir.is_dir():
                        print(f"  {batch_dir.name}")
        return 0, 0, 0
    
    print(f"Found {len(parquet_files)} Parquet file(s) for batch ID: {batch_id}")
    for pf in parquet_files:
        print(f"  - {pf.relative_to(export_dir)}")
    
    # Connect to Snowflake
    snowflake_connection = connect_to_snowflake()
    
    try:
        total = 0
        succeeded = 0
        failed = 0
        
        for parquet_file in parquet_files:
            total += 1
            try:
                print(f"\n[{total}/{len(parquet_files)}] Uploading {parquet_file.parent.parent.name}...")
                
                # Upload the file
                _upload_file_wrapper(
                    parquet_file,
                    database,
                    schema,
                    retry_attempts=2,
                    connection=snowflake_connection,
                )
                
                # Archive if requested
                if archive:
                    archive_dir = export_dir / "uploaded_exports"
                    archive_dir.mkdir(parents=True, exist_ok=True)
                    
                    # Create archive structure
                    table_name = parquet_file.parent.parent.name
                    archive_table_dir = archive_dir / table_name
                    archive_table_dir.mkdir(parents=True, exist_ok=True)
                    
                    # Move file
                    archive_file = archive_table_dir / parquet_file.name
                    parquet_file.rename(archive_file)
                    logger.info("Archived %s to %s", parquet_file.name, archive_file)
                    print(f"[ARCHIVED] {archive_file.relative_to(export_dir)}")
                
                succeeded += 1
                print(f"[OK] Uploaded successfully")
                
            except Exception as exc:
                failed += 1
                logger.exception("Failed to upload %s: %s", parquet_file, exc)
                print(f"[ERROR] Upload failed: {exc}")
        
        print(f"\n{'='*60}")
        print(f"Upload Summary:")
        print(f"  Total:     {total}")
        print(f"  Succeeded: {succeeded}")
        print(f"  Failed:    {failed}")
        print(f"{'='*60}")
        
        return total, succeeded, failed
        
    finally:
        try:
            close_snowflake_connection(snowflake_connection)
        except Exception:
            logger.exception("Could not close Snowflake connection")


def main(argv: list[str] | None = None) -> int:
    """Main entry point."""
    parser = argparse.ArgumentParser(
        prog="upload_batch_by_id.py",
        description="Upload a specific batch by ID to Snowflake",
    )
    parser.add_argument(
        "--batch-id",
        required=True,
        help="Batch ID to upload (UUID format)",
    )
    parser.add_argument(
        "--export-dir",
        type=Path,
        default=PROJECT_ROOT / "exports",
        help="Export directory (default: ./exports)",
    )
    parser.add_argument(
        "--database",
        default=settings.snowflake_database,
        help="Snowflake database (default: SNOWFLAKE_DATABASE)",
    )
    parser.add_argument(
        "--schema",
        default=settings.snowflake_schema,
        help="Snowflake schema (default: SNOWFLAKE_SCHEMA)",
    )
    parser.add_argument(
        "--archive",
        action="store_true",
        help="Archive uploaded files to uploaded_exports/",
    )
    parser.add_argument(
        "--no-file-logging",
        action="store_true",
        default=False,
        help="Disable file logging",
    )
    
    args = parser.parse_args(argv)
    configure_logging(disable_file_logging=args.no_file_logging)
    
    if not args.export_dir.exists():
        logger.error("Export directory not found: %s", args.export_dir)
        print(f"[ERROR] Export directory not found: {args.export_dir}")
        return 1
    
    try:
        total, succeeded, failed = upload_batch(
            args.batch_id,
            args.export_dir,
            args.database,
            args.schema,
            archive=args.archive,
        )
        
        return 0 if failed == 0 else 1
        
    except Exception as exc:
        logger.exception("Upload failed: %s", exc)
        print(f"[ERROR] Upload failed: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
