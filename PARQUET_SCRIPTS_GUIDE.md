# Parquet extraction and upload guide

This guide describes the functions defined in
[extract_table_to_parquet.py](scripts/extract_table_to_parquet.py) and
[upload_parquet_exports.py](scripts/upload_parquet_exports.py).
Names beginning with `_` are internal helper functions.

## Overall process

1. The extraction script connects to Snowflake for audit and status tracking,
   then connects to 4D and discovers the selected table.
2. It extracts the table into a local Parquet file and marks it `READY` in
   `ETL_TABLE_STATUS`.
3. Unless `--no-auto-upload` is specified, it calls the uploader using the
   same Snowflake connection.
4. The uploader validates the file, loads it into Snowflake, replaces the
   target table, marks it `UPLOADED`, and moves the file to the archive.

For example:

```powershell
python .\scripts\extract_table_to_parquet.py --table "Account Contacts" --export-dir .\exports
```

The target table is named `ACCOUNT_CONTACTS`. **Uploading replaces the
existing Snowflake target table**, rather than appending to it. Maintain the
skipped table names in [tables_to_skip.py](config/tables_to_skip.py).
Extraction failures or unavailable source row
counts can prevent a table from being uploaded.

## extract_table_to_parquet.py

This script selects 4D tables, extracts their columns to Parquet, records
audit/status information, and optionally starts the uploader.

### `_handle_signal(signum, frame)`

Handles interruption signals such as Ctrl+C. It attempts to mark the last
tracked audit step as `STOPPED` and the current table's extraction as
`FAILED`, logs any update errors, and exits with code `1`.

### `_record_skip(audit, step, table, message)`

Records a `SKIPPED` audit entry for a table. If audit recording fails, it
raises `AuditLoggingError`.

### `_normalize_name(value)`

Removes leading and trailing spaces, converts the name to uppercase, and
replaces spaces and hyphens with underscores. For example, `Account Contacts`
becomes `ACCOUNT_CONTACTS`.

### `_positive_int(value)`

Converts a command-line value to an integer and requires it to be greater
than zero. Invalid values produce an argument error.

### `_worker_count(value)`

Uses `_positive_int` to validate the number of workers, then limits it to
between `1` and `3`.

### `_discover_tables(connection)`

Uses a 4D connection to find accessible tables. It closes the cursor and
returns their names; it raises an error if a returned table name is empty or
no accessible tables are found.

### `_source_mapping(connection, source_table_name, target_table)`

Reads the selected 4D table's column metadata and creates a mapping for each
column. Source column names are retained as target column names, and the
target data type is set to `VARCHAR`. It raises an error for empty column
names or if no columns are found.

### `_parse_args(argv)`

Defines and reads the extraction command-line options. Important options are:

- `--table`: required table name, or `all` for accessible tables.
- `--workers`: number of workers, from `1` to `3` (default `3`).
- `--fetch-size`: rows read per 4D fetch; chosen automatically if omitted.
- `--export-dir` and `--archive-dir`: locations for exported and archived files.
- `--run-id`, `--database`, and `--schema`: batch and Snowflake settings.
- `--no-file-logging`: disables file logging.
- `--no-auto-upload`: leaves files ready for a separate upload.

### `main(argv)`

Coordinates the extraction:

1. Parses options, configures logging, opens Snowflake and 4D connections,
   and initializes audit and table status tracking.
2. Discovers tables, skips those in `TABLES_TO_SKIP`, and prepares column
   mappings. Tables are processed one at a time.
3. Calls the parallel Parquet exporter for each selected table. For this
   script's mappings, rows are fetched through one 4D connection and worker
   threads convert and write batches; the actual worker count may be lower
   than requested.
4. Records results and errors. If auto-upload is enabled and eligible rows
   exist, calls the uploader with the existing Snowflake connection.
5. Closes the connections and returns an exit code.

`AuditLoggingError` is a custom exception class used when recording a skip
fails; it is not a function.

## upload_parquet_exports.py

This script uploads eligible Parquet exports to Snowflake. It can run
independently or be called by the extraction script.

### `_quote_identifier(identifier)`

Validates and quotes a Snowflake identifier, escaping embedded quotes.

### `_qualified_name(database, schema, object_name)`

Quotes and joins a database, schema, and object name for Snowflake SQL.

### `_safe_stage_component(value, label)`

Converts a name into a safe stage component and rejects an empty result.

### `_local_file_uri(file_path)`

Resolves a local file path to the URI format used by Snowflake `PUT`.

### `_parquet_info(path)`

Opens a Parquet file and validates its metadata and schema. It requires a
batch ID, target table, valid unique column names, and text column types.
It returns the batch ID, target table name, column names, and row count.

### `_upload_file(connection, database, schema, path, target, columns, expected_rows)`

Loads one validated Parquet file:

1. Acquires a table lock and creates a temporary Snowflake stage and table.
2. Uses `PUT` to upload the file and `COPY INTO` to load the temporary table.
3. Checks upload status, load errors, and the loaded row count.
4. Creates or replaces the target table from the temporary table, then
   cleans up the temporary objects and lock.

It returns the loaded row count. The target may already have been replaced
if a later cleanup operation fails.

The upload lock prevents overlapping uploads for the same target. The
locking helpers now live in [table_upload_lock.py](etl/table_upload_lock.py).
They use the Snowflake table `ETL_TABLE_UPLOAD_LOCKS`. The table is created
when needed; the old `ETL_INCREMENTAL_TABLE_STATE` table is not renamed,
migrated, or removed. Stop older upload processes before switching versions:
older and newer versions use different lock tables and do not coordinate.

### `_archive_file(source, destination)`

Creates the destination directory, copies the successfully uploaded file
without overwriting an existing archive, and removes the source after the
copy succeeds. It attempts to remove an incomplete destination if copying
fails.

### `_parse_args(argv)`

Defines and reads uploader options: `--export-dir`, `--archive-dir`,
`--batch-id`, `--retry-attempts`, `--database`, and `--schema`. If no batch
ID is given, it can select a batch only when exactly one batch is eligible.
The default is two additional upload attempts after the first attempt.

### `main(argv, *, connection=None)`

Coordinates the upload:

1. Validates directories and settings. It opens a Snowflake connection when
   run independently, or reuses the supplied connection when called by the
   extraction script.
2. Finds eligible `READY` or upload-failed table statuses for the batch.
3. Validates each file's path, metadata, target, row count, and archive
   destination; then calls `_upload_file`, retrying failures as configured.
4. Marks successful uploads as `UPLOADED`, archives the files, and records
   the archive path. Failures are logged and reflected in the exit code.
5. Closes only a connection that it opened itself and returns an exit code.

## Stall watchdog (monitoring package)

Extraction now starts an independent daemon thread (`monitoring/watchdog.py`) that only observes; it never stops, restarts or alters extraction, never touches Parquet files and never marks a table successful.

- `monitoring/progress_registry.py`: `registry.beat(phase, ...)` is called from `stream_source_batches`, `count_source_rows`, the Parquet worker functions and the table loop. It records per thread: table, phase (query/fetch/convert/write/merge/waiting_workers/upload), batch number, rows and last progress time.
- `Watchdog.check_once`: WARNING after 5 min and CRITICAL after 15 min without progress (`--watchdog-warn-minutes`, `--watchdog-critical-minutes`). CRITICAL logs the stuck thread's stack trace and a phase-based root-cause hint. It also reports dead threads, failed tables and memory pressure (psutil).
- `logs/etl_watchdog.log`: progress, warnings, errors and root causes. `logs/etl_watchdog_state.json`: latest snapshot.
- `SnowflakeEventSink`: updates the existing `ETL_PIPELINE_LOG` row (`RUN_ID` + `RUN_STEP_NO`, only while STATUS is RUNNING or STUCK) using its own connection. Failed events stay in `logs/watchdog_pending_events.jsonl` and are retried every 60 s. It is automatic unless `SNOWFLAKE_AUTHENTICATOR` is `externalbrowser` (a second connection would open another browser login); force it with `--watchdog-snowflake-log`.
- `--no-watchdog` disables it.
- `scripts/watchdog_report.py`: read-only report (processes, CPU/IO, connections, tables, stuck workers, rows, durations, errors). It also works for a run already in progress that has no watchdog.
