# Claims ETL Architecture

## System Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        Claims Dashboard ETL                     │
│                 extract_claims_to_parquet.py                    │
└─────────────────────────────────────────────────────────────────┘
                              │
                    ┌─────────┴─────────┐
                    │                   │
           ┌────────▼────────┐ ┌──────▼──────────┐
           │  4D ODBC Connection    Snowflake Connection
           │  (Claims Source)       (Audit + Data Upload)
           │                        │
           │  ┌──────────────┐      │
           │  │ 20 Tables    │      │
           │  ├──────────────┤      │
           │  │ Accounts     │      ├─→ ETL_TABLE_STATUS
           │  │ Claims       │      ├─→ ETL_PIPELINE_LOG
           │  │ ... (20)     │      └─→ CLAIMS_SOURCE Schema
           │  └──────────────┘
           └────────────────────
```

## Component Structure

```
scripts/
  extract_claims_to_parquet.py    Main extraction orchestrator
     │
     ├─→ connections/
     │     fourd_connection.py     4D Claims database connection
     │     snowflake_connection.py Snowflake audit connection
     │
     ├─→ etl/
     │     parallel_parquet_export.py    Parallel extraction (3 workers)
     │     claims_parquet_helper.py      Add EXTRACTION_MONTH column
     │     parallel_upload.py             Parallel upload (3 tables)
     │     table_status.py                Status store
     │     audit.py                       Audit logging
     │
     ├─→ config/
     │     settings.py              Configuration (env variables)
     │     logging_config.py         Logging setup
     │
     └─→ monitoring/
           watchdog.py              Stall detection
           progress_registry.py      Progress tracking
```

## Data Flow

```
1. INITIALIZATION
   ┌──────────────────────────────────────────┐
   │ Read environment variables               │
   │ Create Snowflake audit connection        │
   │ Create 4D Claims connection              │
   │ Initialize status store                  │
   │ Register 20 tables as PENDING            │
   └──────────────────────────────────────────┘
                    │
2. EXTRACTION PHASE (Sequential tables, Parallel rows)
   │
   ├─ Table 1: Accounts
   │   ├─ Begin EXTRACTING status
   │   ├─ Get column metadata
   │   ├─ [Worker 1] Fetch rows 1-50k
   │   ├─ [Worker 2] Fetch rows 50k-100k
   │   ├─ [Worker 3] Fetch rows 100k-150k
   │   ├─ Merge results → Parquet
   │   ├─ Add EXTRACTION_MONTH column
   │   └─ Mark READY
   │
   ├─ Table 2: Claims
   │   └─ (same process)
   │
   └─ Table 3-20: ...
                    │
3. UPLOAD PHASE (Parallel tables, Sequential rows)
   │
   ├─ [Upload Worker 1] Table 1: Accounts
   │   ├─ Read Parquet
   │   ├─ Create table if needed
   │   ├─ Begin UPLOADING status
   │   ├─ Upload to CLAIMS_SOURCE.ACCOUNTS
   │   ├─ Archive file
   │   └─ Mark UPLOADED
   │
   ├─ [Upload Worker 2] Table 2: Claims
   │   └─ (same as above)
   │
   └─ [Upload Worker 3] Table 3-20: ...
                    │
4. CLEANUP
   └─ Close 4D connection
   └─ Close Snowflake connection
   └─ Exit
```

## Extraction Phase Detail

```
INPUT: Table name, column metadata
   │
   ├─ Query 4D for row count
   │  └─ Determine fetch size (rows / 3 workers)
   │
   ├─ Create 3 parallel workers
   │
   ├─ Worker 1 (Rows 0-50k)
   │  └─ Execute SELECT * FROM Table OFFSET 0 ROWS FETCH 50000
   │     └─ Convert to PyArrow Table
   │        └─ Write to .{UUID}.partial
   │
   ├─ Worker 2 (Rows 50k-100k)
   │  └─ Execute SELECT * FROM Table OFFSET 50000 ROWS FETCH 50000
   │     └─ Convert to PyArrow Table
   │        └─ Write to .{UUID}.partial
   │
   ├─ Worker 3 (Rows 100k-150k)
   │  └─ Execute SELECT * FROM Table OFFSET 100000 ROWS FETCH 50000
   │     └─ Convert to PyArrow Table
   │        └─ Write to .{UUID}.partial
   │
   ├─ Wait for all workers
   │
   └─ MERGE PHASE
      ├─ Read all .partial files
      ├─ Combine into single Parquet file
      ├─ Add EXTRACTION_MONTH column
      │  └─ Call claims_parquet_helper.add_extraction_month_column()
      │     └─ Read Parquet
      │     └─ Create EXTRACTION_MONTH array
      │     └─ Append column
      │     └─ Write back
      └─ Output: Table.parquet (100k+ rows with EXTRACTION_MONTH)
```

## Column Addition Process

```
INPUT: Parquet file (n rows, m columns)

STEP 1: Read File
  └─ parquet_file = pq.ParquetFile(path)
  └─ table = parquet_file.read()
  └─ Preserves original metadata

STEP 2: Calculate EXTRACTION_MONTH
  └─ today = datetime.now()
  └─ first_day_this_month = today.replace(day=1)
  └─ prev_month = first_day_this_month - timedelta(days=1)
  └─ month_string = prev_month.strftime("%Y-%m")
  
  └─ Examples:
     ├─ Dec 2026: → "2026-11"
     ├─ Jan 2027: → "2026-12"
     ├─ Feb 2027: → "2027-01"
     └─ ...

STEP 3: Add Column
  └─ Create array of n values: [month_string, month_string, ...]
  └─ Append to table: columns.append(array)
  └─ Rename columns: add "EXTRACTION_MONTH"

STEP 4: Write Back
  └─ Preserve original metadata
  └─ Use Snappy compression
  └─ pq.write_table(new_table, path, compression="snappy")

OUTPUT: Parquet file (n rows, m+1 columns with EXTRACTION_MONTH)
```

## Upload Phase Detail

```
INPUT: 20 Ready tables
   │
   ├─ Create 3 upload workers (ThreadPoolExecutor)
   │
   ├─ [Worker 1] Upload Table 1
   │  ├─ Read Parquet file
   │  ├─ Check if CLAIMS_SOURCE.Table1 exists
   │  │  └─ If not: CREATE TABLE ...
   │  ├─ Execute: COPY INTO CLAIMS_SOURCE.Table1
   │  ├─ Verify row count matches
   │  ├─ Archive file to uploaded_exports/
   │  └─ Mark UPLOADED
   │
   ├─ [Worker 2] Upload Table 2 (waits for Worker 1 to finish)
   │  └─ (same process)
   │
   └─ [Worker 3] Upload Table 3-20 ...
      └─ (queues up tables as workers become available)

OUTPUT: All tables in CLAIMS_SOURCE schema
```

## Status Tracking State Machine

```
                 ┌─────────┐
                 │ PENDING │  (Initial state, table registered)
                 └────┬────┘
                      │ begin_extraction() ✓
                      ▼
              ┌────────────────┐
              │  EXTRACTING    │  (Extracting data from 4D)
              └────┬───────┬───┘
                   │       │
         Success   │       │  Error
                   ▼       ▼
              ┌────┐    ┌──────┐
              │READY   FAILED│  (End state)
              └────┬────┘
                   │ begin_upload() ✓
                   ▼
            ┌───────────┐
            │ UPLOADING │  (Uploading to Snowflake)
            └───┬───┬───┘
                │   │
      Success   │   │  Error
                ▼   ▼
           ┌───────┐ ┌──────┐
           │UPLOADED FAILED│  (End states)
           └───────┘ └──────┘
```

## Configuration Hierarchy

```
Environment Variables (.env)
       │
       ├─ FOURD_SERVER_CLAIMS_SOURCE
       │  └─ 4D Claims database server
       │
       ├─ FOURD_DSN_CLAIMS_SOURCE
       │  └─ ODBC DSN for Claims connection
       │
       ├─ SNOWFLAKE_SCHEMA_CLAIMS
       │  └─ Snowflake schema for claims data
       │
       └─ [Shared settings...]
          └─ FOURD_PORT, FOURD_DATABASE, etc.
             └─ SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, etc.
                     │
                     ▼
            config/settings.py (Settings class)
                     │
                     ├─ fourd_server_claims_source
                     ├─ fourd_dsn_claims_source
                     ├─ snowflake_schema_claims
                     └─ fourd_connection_string(use_claims_source=True)
                            │
                            ▼
              connections/fourd_connection.py
                     │
                     └─ connect_to_4d(use_claims_source=True)
                        └─ Uses claims-specific connection string
```

## Connection Lifecycle

```
START
   │
   ├─ Open Snowflake connection (audit + data upload)
   │  └─ Reused for all operations
   │  └─ Single connection shared across workers
   │
   ├─ Open 4D Claims connection (extraction)
   │  └─ Used during extraction phase only
   │
   ├─ EXTRACTION PHASE
   │  ├─ All extraction workers use same 4D connection
   │  └─ Tables extracted sequentially (1 at a time)
   │
   ├─ UPLOAD PHASE
   │  ├─ All upload workers use same Snowflake connection
   │  └─ 3 tables uploaded in parallel
   │
   ├─ Close 4D connection (no longer needed)
   │
   └─ Close Snowflake connection
      └─ Exit
```

## Parallel Processing Model

### Extraction Parallelism
```
Single Snowflake Thread
└─ Single 4D Connection
   ├─ Table 1 (Sequential)
   │  ├─ [Worker 1] Rows 0-50k
   │  ├─ [Worker 2] Rows 50k-100k
   │  ├─ [Worker 3] Rows 100k-150k
   │  └─ MERGE → Parquet
   │
   ├─ Table 2 (Sequential)
   │  └─ (same 3-worker pattern)
   │
   └─ Table 3-20 (Sequential)
      └─ (same 3-worker pattern)

Result: 1 Parquet per table with EXTRACTION_MONTH
```

### Upload Parallelism
```
Single Snowflake Connection
├─ [Upload Worker 1] Table 1 → CLAIMS_SOURCE
├─ [Upload Worker 2] Table 2 → CLAIMS_SOURCE (parallel)
├─ [Upload Worker 3] Table 3 → CLAIMS_SOURCE (parallel)
│
└─ When one completes:
   └─ [Worker 1] Table 4 → CLAIMS_SOURCE
   └─ [Worker 2] Table 5 → CLAIMS_SOURCE (parallel)
   └─ [Worker 3] Table 6 → CLAIMS_SOURCE (parallel)
   └─ ...continue until all 20 tables uploaded

Result: Optimal parallelism (up to 3 tables at once)
```

## Error Handling Architecture

```
Main Execution
├─ Try
│  ├─ Initialization
│  ├─ Extraction Phase
│  │  └─ Per-table try-except
│  │     ├─ Catch SourceRowCountUnavailable → Mark READY anyway
│  │     └─ Catch other errors → Mark FAILED, continue
│  │
│  └─ Upload Phase
│     └─ Per-table try-except (via parallel_upload)
│        └─ Catch errors → Retry 2x, Mark FAILED
│
└─ Exception Handlers
   ├─ Outer exception → Log to audit, mark STOPPED
   ├─ Signal handler → Update status before exit
   └─ Finally block → Close all connections
      └─ Ensures cleanup even on hard failure
```

## Performance Characteristics

```
Time Complexity:
- Extraction: O(n) where n = total rows
  └─ Parallelized across 3 workers
  └─ Approximate speedup: 2.5-2.8x (not perfect due to merge overhead)

- Upload: O(n) where n = total rows
  └─ Parallelized across up to 3 tables
  └─ Actual speedup: varies based on table sizes

Space Complexity:
- Parquet files: ~1-2 KB per row (varies by column types)
- Temporary partial files: Cleaned up after merge
- Final disk: 20 × table_size

Memory Usage:
- Per extraction worker: ~100-200 MB (1 batch in memory)
- Per upload worker: ~50-100 MB (Snowflake client)
- Main process: ~200 MB (orchestration)
- Total: ~1 GB peak
```

---

This architecture provides:
- ✅ Efficient parallel extraction without connection pooling issues
- ✅ Automatic column tracking (previous month)
- ✅ Robust error handling with status updates
- ✅ Scalable upload with queue-based parallelism
- ✅ Clear separation of concerns across modules
- ✅ Full audit trail and status tracking
