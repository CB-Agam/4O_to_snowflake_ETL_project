from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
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
from etl.parallel_parquet_export import export_table_to_parquet_parallel
from etl.parquet_export import _safe_path_component
from etl.source_extract import SourceRowCountUnavailable
from etl.table_status import TableStatusStore
from monitoring.progress_registry import registry as progress
from monitoring.watchdog import SnowflakeEventSink, Watchdog
from scripts.upload_parquet_exports import main as upload_parquet_exports

DEFAULT_EXPORT_DIR = PROJECT_ROOT / "exports"
logger = logging.getLogger(__name__)

# Global tracking for signal handler
_current_audit = None
_current_status_store = None
_current_batch_id = None
_last_table_step = None
_last_table_name = None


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


def _worker_count(value: str) -> int:
    count = _positive_int(value)
    if count > 3:
        raise argparse.ArgumentTypeError("worker count must be between 1 and 3")
    return count


def _discover_tables(connection) -> list[str]:
    cursor = connection.cursor()
    try:
        rows = list(cursor.tables(tableType="TABLE"))
    finally:
        cursor.close()
    names = []
    for row in rows:
        table_type = getattr(row, "table_type", None)
        if table_type and str(table_type).strip().upper() != "TABLE":
            continue
        name = str(row.table_name or "").strip()
        if not name:
            raise ValueError("4D returned a table with an empty name")
        names.append(name)
    if not names:
        raise ValueError("4D returned no accessible tables")
    return names


def _source_mapping(connection, source_table_name: str, target_table: str) -> list[dict[str, str]]:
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


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Extract all columns of 4D tables to final local Parquet files and "
            "track table status in Snowflake before uploading the completed batch "
            "using the same Snowflake connection."
        )
    )
    parser.add_argument(
        "--table",
        required=True,
        help="4D table name, or 'all' for every accessible table",
    )
    parser.add_argument(
        "--fetch-size",
        type=_positive_int,
        default=None,
        help=(
            "Rows per ODBC fetch; defaults to a table-count-based value "
            "(maximum 100000)"
        ),
    )
    parser.add_argument(
        "--workers",
        type=_worker_count,
        default=3,
        help="Workers for extraction tasks (1-3; default: 3)",
    )
    parser.add_argument(
        "--export-dir",
        type=Path,
        default=DEFAULT_EXPORT_DIR,
        help="Local export root (default: repository exports directory)",
    )
    parser.add_argument(
        "--archive-dir",
        type=Path,
        default=PROJECT_ROOT / "uploaded_exports",
        help="Upload archive root (default: repository uploaded_exports directory)",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional run ID; a UUID is generated when omitted",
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


def _upload_table_worker(
    batch_id: str,
    table_name: str,
    export_dir: Path,
    archive_dir: Path,
    database: str,
    schema: str,
    retry_attempts: int,
) -> tuple[str, int]:
    """Upload a single table in a background thread. Returns (table_name, exit_code)."""
    try:
        logger.info("Starting parallel upload for %s in batch %s", table_name, batch_id)
        upload_args = [
            "--batch-id",
            batch_id,
            "--export-dir",
            str(export_dir),
            "--archive-dir",
            str(archive_dir),
            "--database",
            database,
            "--schema",
            schema,
            "--retry-attempts",
            str(retry_attempts),
        ]
        result = upload_parquet_exports(upload_args, connection=None)
        logger.info("Parallel upload completed for %s: exit code %s", table_name, result)
        return table_name, result
    except Exception as exc:
        logger.exception("Parallel upload failed for %s", table_name)
        return table_name, 1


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
    upload_executor = None
    upload_futures = []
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
        _current_audit = audit  # Set global for signal handler
        audit.ensure_table()
        # Register signal handlers for Ctrl+C and other signals
        signal.signal(signal.SIGINT, _handle_signal)
        try:
            signal.signal(signal.SIGTERM, _handle_signal)
        except (AttributeError, ValueError):
            pass  # SIGTERM not available on all platforms
        run_id = _safe_path_component(args.run_id or audit.run_id, "Batch ID")
        if len(run_id) > 255:
            raise ValueError("Batch ID must not exceed 255 characters")
        batch_id = run_id
        status_store = TableStatusStore(
            snowflake_connection, args.database, args.schema
        )
        status_store.ensure_table()
        _current_status_store = status_store
        _current_batch_id = batch_id
        step_name = "PARQUET_EXTRACTION"
        all_tables = _normalize_name(args.table) == "ALL"
        try:
            source_connection = connect_to_4d()
            discovered = _discover_tables(source_connection)
        except Exception as exc:
            audit.record(
                step_name, "FAILED", args.table,
                f"Could not discover 4D tables: {exc}",
                error_message=traceback.format_exc(),
            )
            raise
        table_names = (
            discovered
            if all_tables
            else [
                name for name in discovered
                if _normalize_name(name) == _normalize_name(args.table)
            ]
        )
        if not table_names:
            message = f"No 4D table matches {args.table!r}"
            audit.record(step_name, "FAILED", args.table, message)
            raise ValueError(message)
        normalized_names = [_normalize_name(name) for name in table_names]
        if len(normalized_names) != len(set(normalized_names)):
            message = (
                "4D table names are ambiguous after normalization; "
                "cannot safely choose unique export destinations"
            )
            audit.record(step_name, "FAILED", args.table, message)
            raise ValueError(message)

        status_store.register_batch(
            batch_id,
            [
                _normalize_name(name)
                for name in table_names
                if name not in TABLES_TO_SKIP
            ],
        )
        selected_tables = []
        print("table_names>>>>>>>>>>>",table_names)
        for table_name in table_names:
            target_table = _normalize_name(table_name)
            try:
                # Skip tables in the skip list
                if table_name in TABLES_TO_SKIP:
                    message = f"Skipping {table_name}: Table is in skip list (blacklisted)"
                    logger.info(message)
                    print(message)
                    _record_skip(audit, step_name, table_name, message)
                    continue
                
                if _safe_path_component(target_table, "Target table") != target_table:
                    raise ValueError(
                        f"4D table name cannot be used safely as an export target: "
                        f"{table_name!r}"
                    )
                if len(target_table) > 255:
                    raise ValueError(f"Target table name is too long: {target_table!r}")
                mapping_rows = _source_mapping(source_connection, table_name, target_table)
                selected_tables.append((table_name, target_table, mapping_rows))
            except AuditLoggingError:
                raise
            except Exception as exc:
                logger.exception("Could not prepare extraction for %s", table_name)
                print(f"Extraction failed for {table_name}: {exc}")
                if table_name not in TABLES_TO_SKIP:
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
            # Track last table step in case of crash (both local and global for signal handler)
            last_table_step = table_step
            last_table_name = table_name
            _last_table_step = table_step  # Global for signal handler
            _last_table_name = table_name  # Global for signal handler
            try:
                result = export_table_to_parquet_parallel(
                    source_connection,
                    mapping_rows,
                    args.export_dir,
                    run_id,
                    connection_factory=connect_to_4d,
                    fetch_size=args.fetch_size,
                    worker_count=args.workers,
                )
                logger.info(
                    "4D Parquet extraction completed: table=%s rows=%s "
                    "workers=%s fetch_size=%s query_seconds=%.3f "
                    "fetch_seconds=%.3f serialization_seconds=%.3f "
                    "parquet_write_seconds=%.3f total_seconds=%.3f file=%s",
                    result.target_table,
                    result.row_count,
                    result.worker_count,
                    result.fetch_size,
                    result.query_seconds,
                    result.fetch_seconds,
                    result.serialization_seconds,
                    result.parquet_write_seconds,
                    result.total_seconds,
                    result.file_path,
                )
                output_paths = (result.file_path,)
                progress.end_table(table_name, "EXTRACTED", rows=result.row_count)
                relative_path = result.file_path.resolve().relative_to(
                    args.export_dir.resolve()
                )
                status_store.mark_ready(
                    batch_id,
                    target_table,
                    relative_path,
                    result.row_count,
                )
                
                # Start parallel upload if auto-upload enabled
                if not args.no_auto_upload:
                    if upload_executor is None:
                        upload_executor = ThreadPoolExecutor(max_workers=2)
                    logger.info("Queueing parallel upload for %s", target_table)
                    future = upload_executor.submit(
                        _upload_table_worker,
                        batch_id,
                        target_table,
                        args.export_dir,
                        args.archive_dir,
                        args.database,
                        args.schema,
                        2,  # retry attempts
                    )
                    upload_futures.append(future)
                
                audit.finish_step(
                    table_step,
                    "SUCCESS",
                    json.dumps(
                        {
                            "export_run_id": result.run_id,
                            "format": "parquet",
                            "rows": result.row_count,
                            "files": [str(path) for path in output_paths],
                            "workers": result.worker_count,
                            "fetch_size": result.fetch_size,
                            "query_seconds": result.query_seconds,
                            "fetch_seconds": result.fetch_seconds,
                            "serialization_seconds": result.serialization_seconds,
                            "file_write_seconds": result.parquet_write_seconds,
                            "total_seconds": result.total_seconds,
                        },
                        sort_keys=True,
                    ),
                )
                print(
                    f"Extraction completed: format=parquet "
                    f"table={result.target_table} rows={result.row_count} "
                    f"workers={result.worker_count} "
                    f"fetch_size={result.fetch_size} files={len(output_paths)}"
                )
                for path in output_paths:
                    print(path)
            except SourceRowCountUnavailable as exc:
                details = {
                    "reason": "SOURCE_ROW_COUNT_UNAVAILABLE",
                    "row_count": None,
                    "message": str(exc),
                }
                logger.warning("Skipping %s: %s; row count unknown", table_name, exc)
                progress.end_table(table_name, "SKIPPED", error=str(exc))
                status_store.mark_extraction_failed(
                    batch_id, target_table, str(exc)
                )
                audit.finish_step(table_step, "SKIPPED", json.dumps(details, sort_keys=True))
                print(f"Skipping {table_name}: {exc}; row count unknown")
            except Exception as exc:
                logger.exception("4D extraction failed for %s", table_name)
                progress.end_table(table_name, "FAILED", error=str(exc))
                print(f"Extraction failed for {table_name}: {exc}")
                try:
                    status_store.mark_extraction_failed(
                        batch_id, target_table, str(exc)
                    )
                except Exception:
                    logger.exception(
                        "Could not mark extraction failed for %s in batch %s",
                        target_table,
                        batch_id,
                    )
                    exit_code = 1
                audit.finish_step(
                    table_step, "FAILED", f"Extraction failed: {exc}",
                    error_message=traceback.format_exc(),
                )
                exit_code = 1
                # Try to reconnect to 4D for next table
                try:
                    close_4d_connection(source_connection)
                    source_connection = connect_to_4d()
                    logger.info("Reconnected to 4D after extraction failure")
                except Exception as reconnect_exc:
                    logger.exception("Failed to reconnect to 4D after extraction error")
                    # Update last_table_step to FAILED since we can't reconnect
                    try:
                        audit.finish_step(
                            table_step, "FAILED", 
                            f"Extraction failed and reconnection failed: {reconnect_exc}",
                            error_message=traceback.format_exc(),
                        )
                    except Exception:
                        logger.exception("Could not update table step after reconnection failure")
                    # Exit the loop since we can't continue without connection
                    break
        
        logger.info("Extraction loop completed: processed %d of %d tables", processed_count, len(selected_tables))
        print(f"Extraction run complete: {processed_count} of {len(selected_tables)} tables processed")
        
        # Record completion summary
        tables_remaining = len(selected_tables) - processed_count
        if tables_remaining > 0:
            summary_message = f"Extraction completed with {processed_count} tables processed, {tables_remaining} tables remaining"
            logger.warning(summary_message)
            print(f"WARNING: {summary_message}")
            try:
                audit.record(
                    step_name, "PARTIAL_COMPLETE", f"EXTRACTION_PROCESS_{args.table}",
                    summary_message,
                )
                logger.info("Recorded partial completion to audit table")
            except Exception as audit_exc:
                logger.exception("Could not record partial completion to audit table: %s", audit_exc)
        else:
            summary_message = f"Extraction completed successfully: all {processed_count} tables processed"
            logger.info(summary_message)
            print(f"SUCCESS: {summary_message}")
            try:
                audit.record(
                    step_name, "COMPLETE", f"EXTRACTION_PROCESS_{args.table}",
                    summary_message,
                )
                logger.info("Recorded successful completion to audit table")
            except Exception as audit_exc:
                logger.exception("Could not record completion to audit table: %s", audit_exc)

        print(f"Batch ID: {batch_id}")
        _last_table_step = None
        _last_table_name = None
        
        # Wait for all parallel uploads to complete
        if upload_futures:
            logger.info("Waiting for %d parallel uploads to complete...", len(upload_futures))
            print(f"Waiting for {len(upload_futures)} parallel uploads to complete...")
            for future in upload_futures:
                try:
                    table_name, upload_exit = future.result(timeout=600)  # 10 min timeout per upload
                    if upload_exit != 0:
                        logger.error("Parallel upload failed for %s", table_name)
                        exit_code = 1
                except Exception as exc:
                    logger.exception("Error waiting for parallel upload: %s", exc)
                    exit_code = 1
            
            if upload_executor:
                upload_executor.shutdown(wait=True)
                upload_executor = None
            
            logger.info("All parallel uploads completed")
            print("All parallel uploads completed")
        elif not args.no_auto_upload:
            # Fallback to sequential upload if no parallel uploads were started
            if status_store.eligible_rows(batch_id):
                upload_args = [
                    "--batch-id",
                    batch_id,
                    "--export-dir",
                    str(args.export_dir),
                    "--archive-dir",
                    str(args.archive_dir),
                    "--database",
                    args.database,
                    "--schema",
                    args.schema,
                ]
                logger.info("Starting sequential Snowflake upload for batch %s (no parallel uploads started)", batch_id)
                progress.beat("upload", table="UPLOAD")
                upload_result = upload_parquet_exports(
                    upload_args, connection=snowflake_connection
                )
                progress.release_thread()
                if upload_result:
                    logger.error(
                        "Upload failed for batch %s with exit code %s",
                        batch_id,
                        upload_result,
                    )
                    exit_code = 1
            else:
                logger.info(
                    "No READY or upload-failed tables in batch %s; skipping uploader",
                    batch_id,
                )
                print("No tables are READY for upload; skipping Snowflake upload.")
    except Exception as outer_exc:
        logger.exception("OUTER EXCEPTION - Extraction or audit logging failed for %s: %s", args.table, outer_exc)
        print(f"ERROR: Extraction stopped unexpectedly: {outer_exc}")
        print(f"Processed {processed_count} tables before stopping")
        
        # Update the last RUNNING table record to STOPPED if there is one
        if last_table_step is not None:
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
        
        # Record the reason for stopping to audit table (process-level record)
        try:
            stop_reason = f"Extraction stopped after processing {processed_count} tables. Last table: {last_table_name}. Reason: {str(outer_exc)}"
            audit.record(
                step_name, "STOPPED", f"EXTRACTION_PROCESS_{args.table}",
                stop_reason,
                error_message=traceback.format_exc(),
            )
            logger.info("Recorded extraction stop reason to audit table")
        except Exception as audit_exc:
            logger.exception("Could not record extraction stop reason to audit table: %s", audit_exc)
            print(f"WARNING: Could not log stop reason to audit: {audit_exc}")
        
        exit_code = 1
    finally:
        # Shutdown upload executor if it was started
        if upload_executor is not None:
            logger.info("Shutting down upload executor...")
            upload_executor.shutdown(wait=False)
        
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
