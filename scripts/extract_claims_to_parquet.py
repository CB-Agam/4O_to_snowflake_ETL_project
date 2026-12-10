"""
Extract Claims data from 4D (Claims Dashboard) to Parquet files and upload to Snowflake.

This script follows the same pattern as extract_table_to_parquet.py but:
1. Uses claims-specific 4D connection (FOURD_SERVER_CLAIMS_SOURCE)
2. Extracts predefined list of claims tables
3. Adds extraction_month column showing the previous month
4. Creates tables in SNOWFLAKE_SCHEMA_CLAIMS if they don't exist
5. Appends data to existing tables
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from queue import Queue

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.logging_config import configure_logging
from config.settings import settings
from config.tables_to_skip import TABLES_TO_SKIP
from connections.fourd_connection import close_4d_connection, connect_to_4d
from connections.snowflake_connection import (
    close_snowflake_connection,
    connect_to_snowflake,
)
from etl.audit import SnowflakeAuditLogger, _quote_snowflake_identifier
from etl.claims_parquet_helper import add_extraction_month_column, get_previous_month_string
from etl.parallel_parquet_export import export_table_to_parquet_parallel
from etl.parallel_upload import upload_table_batch_parallel
from etl.parquet_export import _safe_path_component
from etl.source_extract import SourceRowCountUnavailable
from etl.table_status import TableStatusStore
from monitoring.progress_registry import registry as progress
from monitoring.watchdog import SnowflakeEventSink, Watchdog
from scripts.upload_parquet_exports import main as upload_parquet_exports, _upload_file_wrapper

DEFAULT_EXPORT_DIR = PROJECT_ROOT / "exports"
logger = logging.getLogger(__name__)

# Global tracking for signal handler
_current_audit = None
_current_status_store = None
_current_batch_id = None
_last_table_step = None
_last_table_name = None

# Claims tables to extract
CLAIMS_TABLES = [
    # "Accounts",
    # "Claims",
    # "Claims Limits and Extensions",
    # "Claims OS Recovery",
    # "Claims Partc Reserve Pmnts",
    # "Claims Partc Reserves",
    # "Claims Participants",
    # "Claims RI Split",
    # "Claims Trans",
    # "Claims Trans RI",
    # "EB Claims",
    # "EB Claims Service Dates",
    # "Global Names",
    # "List Manager Table",
    # "Locations",
    # "Policy Info",
    # "Policy Limits of Liability",
    # "Policy RI Split",
    # "Risk Items",
    "Transaction",
]

CLAIMS_SOURCE_FILTERS = {
    "Transaction": (
        "(([Created On] >= {ts '2026-11-01 00:00:00'} "
        "AND [Created On] < {ts '2026-12-01 00:00:00'}) "
        "OR ([Modified On] >= {ts '2026-11-01 00:00:00'} "
        "AND [Modified On] < {ts '2026-12-01 00:00:00'}))"
    ),
}


def _handle_signal(signum, frame):
    """Handle Ctrl+C or other signals to update audit before exit"""
    global _current_audit, _current_status_store, _current_batch_id
    global _last_table_step, _last_table_name
    if _current_audit and _last_table_step is not None:
        try:
            sig_name = signal.Signals(signum).name if hasattr(signal, 'Signals') else str(signum)
            _current_audit.finish_step(
                _last_table_step, "STOPPED",
                f"Extraction interrupted by signal {sig_name} while processing {_last_table_name}",
                error_message=f"Process received signal {sig_name}\n{traceback.format_stack()}"
            )
            logger.info("Updated last table record on signal %s", sig_name)
        except Exception as e:
            logger.exception("Could not update audit on signal: %s", e)
    if _current_status_store and _current_batch_id and _last_table_name:
        try:
            _current_status_store.mark_extraction_failed(
                _current_batch_id,
                _normalize_name(_last_table_name),
                "Extraction interrupted by signal",
            )
        except Exception:
            logger.exception(
                "Could not mark interrupted table %s as FAILED",
                _last_table_name,
            )
    sys.exit(1)


class AuditLoggingError(RuntimeError):
    pass


def _record_skip(audit: SnowflakeAuditLogger, step: str, table: str, message: str) -> None:
    try:
        audit.record(step, "SKIPPED", table, message)
    except Exception as exc:
        raise AuditLoggingError(f"Could not record extraction skip for {table}") from exc


def _normalize_name(value: str) -> str:
    return str(value).strip().upper().replace(" ", "_").replace("-", "_")


def _positive_int(value: str) -> int:
    try:
        result = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be an integer") from exc
    if result <= 0:
        raise argparse.ArgumentTypeError("value must be greater than zero")
    return result


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="extract_claims_to_parquet.py",
        description=(
            "Extract claims tables from 4D (claims source) to Parquet files "
            "and upload to Snowflake claims schema"
        ),
    )
    parser.add_argument(
        "--export-dir",
        type=Path,
        default=DEFAULT_EXPORT_DIR,
        help=f"Output directory for Parquet exports (default: {DEFAULT_EXPORT_DIR})",
    )
    parser.add_argument(
        "--archive-dir",
        type=Path,
        help="Directory to archive uploaded Parquet files (optional; defaults to <export-dir>/uploaded_exports)",
    )
    parser.add_argument(
        "--fetch-size",
        type=_positive_int,
        default=50000,
        help="Rows per batch from 4D (default: 50000)",
    )
    parser.add_argument(
        "--workers",
        type=_positive_int,
        default=3,
        help="Parallel extraction workers per table (default: 3)",
    )
    parser.add_argument(
        "--database",
        default=settings.snowflake_database,
        help="Snowflake audit database (defaults to SNOWFLAKE_DATABASE)",
    )
    parser.add_argument(
        "--schema",
        default=settings.snowflake_schema,
        help="Snowflake audit schema (defaults to SNOWFLAKE_SCHEMA)",
    )
    parser.add_argument(
        "--claims-schema",
        default=settings.snowflake_schema_claims,
        help="Snowflake claims schema for data upload (defaults to SNOWFLAKE_SCHEMA_CLAIMS)",
    )
    parser.add_argument(
        "--no-file-logging",
        action="store_true",
        default=False,
        help="Disable file logging, only log to Snowflake audit table",
    )
    parser.add_argument(
        "--no-auto-upload",
        action="store_true",
        help="Leave extracted Parquet files READY without starting the uploader",
    )
    parser.add_argument(
        "--no-watchdog",
        action="store_true",
        help="Disable the stall watchdog (logs/etl_watchdog.log)",
    )
    parser.add_argument(
        "--watchdog-warn-minutes",
        type=float,
        default=5.0,
        help="Minutes without progress before a WARNING (default: 5)",
    )
    parser.add_argument(
        "--watchdog-critical-minutes",
        type=float,
        default=15.0,
        help="Minutes without progress before a CRITICAL/STUCK report (default: 15)",
    )
    parser.add_argument(
        "--watchdog-snowflake-log",
        action="store_true",
        help=(
            "Let the watchdog update ETL_PIPELINE_LOG using its own Snowflake "
            "connection (automatic unless SNOWFLAKE_AUTHENTICATOR is externalbrowser)"
        ),
    )
    return parser.parse_args(argv)


def _start_watchdog(args: argparse.Namespace) -> Watchdog | None:
    if args.no_watchdog:
        return None
    sink = None
    if args.watchdog_snowflake_log or settings.snowflake_authenticator != "externalbrowser":
        sink = SnowflakeEventSink(
            connect_to_snowflake,
            ".".join(
                (
                    _quote_snowflake_identifier(args.database),
                    _quote_snowflake_identifier(args.schema),
                    '"ETL_PIPELINE_LOG"',
                )
            ),
            PROJECT_ROOT / "logs",
            logging.getLogger("etl.watchdog"),
        )
    watchdog = Watchdog(
        warn_seconds=args.watchdog_warn_minutes * 60,
        critical_seconds=args.watchdog_critical_minutes * 60,
        log_dir=PROJECT_ROOT / "logs",
        sink=sink,
    )
    watchdog.start()
    return watchdog


def _source_mapping(connection, source_table_name: str, target_table: str) -> list[dict[str, str]]:
    """Get column mapping from 4D source table."""
    cursor = connection.cursor()
    try:
        columns = list(cursor.columns(table=source_table_name))
    finally:
        cursor.close()
    rows = []
    for column in columns:
        if str(column.table_name or "").casefold() != source_table_name.casefold():
            continue
        name = str(column.column_name or "").strip()
        if not name:
            raise ValueError(f"4D returned an empty column name for {source_table_name}")
        rows.append({
            "source_table": source_table_name,
            "source_column": name,
            "source_data_type": str(column.type_name or ""),
            "target_table": target_table,
            "target_column": name,
            "snowflake_datatype": "VARCHAR",
        })
    if not rows:
        raise ValueError(f"4D returned no columns for table {source_table_name!r}")
    return rows


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configure_logging(disable_file_logging=args.no_file_logging)
    source_connection = None
    snowflake_connection = None
    status_store = None
    exit_code = 0
    processed_count = 0
    last_table_step = None
    last_table_name = None
    batch_id = None
    watchdog = None
    global _current_audit, _current_status_store, _current_batch_id
    try:
        if not args.database.strip() or not args.schema.strip():
            raise ValueError(
                "Snowflake database and schema are required for extraction audit logging"
            )
        watchdog = _start_watchdog(args)
        progress.beat("starting", table="SETUP")
        snowflake_connection = connect_to_snowflake()
        audit = SnowflakeAuditLogger(
            snowflake_connection, args.database, args.schema
        )
        _current_audit = audit

        # Connect to 4D Claims source
        logger.info("Connecting to 4D Claims source...")
        source_connection = connect_to_4d(
            use_claims_source=True  # Use claims-specific connection
        )

        from uuid import uuid4
        batch_id = str(uuid4())
        status_store = TableStatusStore(snowflake_connection, args.database, args.schema)
        _current_status_store = status_store
        _current_batch_id = batch_id

        from time import time
        run_id = batch_id
        step_name = "CLAIMS_EXTRACTION"

        # Register all claims tables as PENDING
        normalized_claims_tables = [_normalize_name(name) for name in CLAIMS_TABLES]
        status_store.register_batch(batch_id, normalized_claims_tables)

        logger.info("Starting extraction of claims tables: %s", CLAIMS_TABLES)
        print(f"Extracting {len(CLAIMS_TABLES)} claims tables...")

        # Prepare table list
        selected_tables = []
        for table_name in CLAIMS_TABLES:
            target_table = _normalize_name(table_name)
            try:
                if _safe_path_component(target_table, "Target table") != target_table:
                    raise ValueError(
                        f"4D table name cannot be used safely as an export target: "
                        f"{table_name!r}"
                    )
                if len(target_table) > 255:
                    raise ValueError(f"Target table name is too long: {target_table!r}")
                mapping_rows = _source_mapping(source_connection, table_name, target_table)
                selected_tables.append((table_name, target_table, mapping_rows))
            except Exception as exc:
                logger.exception("Could not prepare extraction for %s", table_name)
                print(f"Extraction failed for {table_name}: {exc}")
                status_store.mark_extraction_failed(
                    batch_id, target_table, str(exc)
                )
                audit.record(
                    step_name, "FAILED", table_name, str(exc),
                    error_message=traceback.format_exc(),
                )
                exit_code = 1

        print(f"Prepared {len(selected_tables)} tables for extraction")
        logger.info("Prepared %d tables for extraction", len(selected_tables))

        # Extract tables in parallel
        for table_name, target_table, mapping_rows in selected_tables:
            global _last_table_step, _last_table_name
            processed_count += 1
            print(f"[{processed_count}/{len(selected_tables)}] Processing table: {table_name}")
            logger.info("Processing table %d/%d: %s", processed_count, len(selected_tables), table_name)
            table_step = None
            progress.begin_table(table_name)
            if not status_store.begin_extraction(batch_id, target_table):
                current = status_store.get_row(batch_id, target_table)
                message = (
                    f"Skipping {table_name}: batch status is already {current.status}"
                )
                logger.info(message)
                progress.end_table(table_name, "SKIPPED")
                _record_skip(audit, step_name, target_table, message)
                continue
            table_step = audit.record(
                step_name, "RUNNING", target_table,
                json.dumps({"export_run_id": run_id, "format": "parquet"}),
            )
            progress.attach_step(table_name, audit.run_id, table_step)
            _last_table_step = table_step
            _last_table_name = table_name

            try:
                # Extract table to Parquet
                result = export_table_to_parquet_parallel(
                    source_connection,
                    mapping_rows,
                    args.export_dir,
                    run_id,
                    connection_factory=connect_to_4d,
                    fetch_size=args.fetch_size,
                    worker_count=args.workers,
                    source_filter=CLAIMS_SOURCE_FILTERS.get(table_name),
                )
                
                # Add EXTRACTION_MONTH column to the generated Parquet file
                add_extraction_month_column(result.file_path, extraction_month=get_previous_month_string())
                
                logger.info(
                    "4D Claims Parquet extraction completed: table=%s rows=%s "
                    "workers=%s fetch_size=%s file=%s",
                    result.target_table,
                    result.row_count,
                    result.worker_count,
                    result.fetch_size,
                    result.file_path,
                )
                relative_path = result.file_path.resolve().relative_to(
                    args.export_dir.resolve()
                )
                status_store.mark_ready(
                    batch_id,
                    target_table,
                    relative_path,
                    result.row_count,
                )
                audit.finish_step(table_step, "COMPLETE")
                progress.end_table(table_name, "READY")
                logger.info("Successfully extracted %s", table_name)
            except SourceRowCountUnavailable as exc:
                message = f"Could not obtain row count for {table_name} (table may be empty or inaccessible): {exc}"
                logger.warning(message)
                status_store.mark_extraction_failed(batch_id, target_table, message)
                audit.finish_step(table_step, "FAILED", message)
                progress.end_table(table_name, "FAILED", error=message)
                exit_code = 1
            except Exception as exc:
                logger.exception("Extraction failed for %s", table_name)
                status_store.mark_extraction_failed(batch_id, target_table, str(exc))
                audit.finish_step(
                    table_step, "FAILED", str(exc),
                    error_message=traceback.format_exc(),
                )
                progress.end_table(table_name, "FAILED")
                exit_code = 1

        # Mark extraction complete
        if exit_code == 0:
            audit.record(
                step_name, "COMPLETE", f"EXTRACTION_PROCESS_CLAIMS",
                f"Successfully extracted {processed_count} tables",
            )
        else:
            audit.record(
                step_name, "PARTIAL_COMPLETE", f"EXTRACTION_PROCESS_CLAIMS",
                f"Extracted {processed_count} tables with errors",
            )

        # Upload if no failures
        if not args.no_auto_upload and exit_code == 0:
            logger.info("Starting parallel upload of claims tables...")
            print("Starting parallel upload...")
            archive_dir = args.archive_dir or (args.export_dir / "uploaded_exports")
            
            def _upload_claims_wrapper(path, database, schema, retry_attempts, connection=None):
                """Wrapper for uploading to claims schema."""
                return _upload_file_wrapper(
                    path, database, schema, retry_attempts, connection=connection
                )

            total, succeeded, failed = upload_table_batch_parallel(
                batch_id,
                status_store,
                args.export_dir,
                archive_dir,
                args.database,
                args.claims_schema,  # Use claims schema for upload
                _upload_claims_wrapper,
                max_workers=3,
                retry_attempts=2,
                snowflake_connection=snowflake_connection,
            )

            logger.info("Upload complete: %d total, %d succeeded, %d failed", total, succeeded, failed)
            print(f"Upload complete: {total} total, {succeeded} succeeded, {failed} failed")

            if failed > 0:
                exit_code = 1

        return exit_code

    except Exception as outer_exc:
        logger.exception("OUTER EXCEPTION - Claims extraction or audit logging failed")
        print(f"ERROR: {outer_exc}")
        if audit and last_table_step is not None:
            try:
                stop_message = f"Table {last_table_name} extraction stopped unexpectedly. Reason: {str(outer_exc)}"
                audit.finish_step(
                    last_table_step,
                    "STOPPED",
                    stop_message,
                    error_message=traceback.format_exc(),
                )
                logger.info("Updated last table record status to STOPPED: %s", last_table_name)
                print(f"Updated table {last_table_name} status to STOPPED in audit table")
            except Exception as audit_exc:
                logger.exception("Could not update last table step in audit table: %s", audit_exc)

        try:
            if audit and batch_id:
                stop_reason = f"Claims extraction stopped after processing {processed_count} tables. Last table: {last_table_name}. Reason: {str(outer_exc)}"
                audit.record(
                    "CLAIMS_EXTRACTION", "STOPPED", f"EXTRACTION_PROCESS_CLAIMS",
                    stop_reason,
                    error_message=traceback.format_exc(),
                )
                logger.info("Recorded extraction stop reason to audit table")
        except Exception as audit_exc:
            logger.exception("Could not record extraction stop reason to audit table: %s", audit_exc)
            print(f"WARNING: Could not log stop reason to audit: {audit_exc}")

        exit_code = 1
    finally:
        if watchdog is not None:
            watchdog.stop()
        if source_connection is not None:
            try:
                close_4d_connection(source_connection)
            except Exception:
                logger.exception("Could not close the 4D connection cleanly")
                exit_code = 1
        if snowflake_connection is not None:
            try:
                close_snowflake_connection(snowflake_connection)
            except Exception:
                logger.exception("Could not close the Snowflake connection cleanly")
                exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
