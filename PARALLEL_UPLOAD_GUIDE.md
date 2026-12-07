# Parallel Upload Enhancement

## Summary
Added **concurrent upload capability** to `scripts/extract_table_to_parquet.py`. Now when you run with `--table all`, tables are uploaded to Snowflake **in parallel as soon as extraction completes**, rather than waiting for all extractions to finish first.

## How It Works

### Before (Sequential):
```
Extract Table A (71s) → Extract Table B (30s) → Extract Table C (20s) 
                   ↓
            Upload A (10s) → Upload B (8s) → Upload C (5s)

Total Time: 71 + 30 + 20 + 10 + 8 + 5 = 144 seconds
```

### After (Parallel):
```
Extract A (71s)         Upload A (10s)
Extract B (30s) ─────→  Upload B (8s) 
Extract C (20s)         Upload C (5s)

Total Time: Max(71+10, 30+8, 20+5) ≈ 81 seconds
```

## Changes Made

### 1. **Added Threading Imports**
- `threading`, `ThreadPoolExecutor`, `Queue` for concurrent operations

### 2. **New Function: `_upload_table_worker()`**
- Runs in a background thread
- Takes a table's batch ID and uploads it independently
- Returns exit code for the upload
- Each thread opens its own Snowflake connection (no sharing needed)

### 3. **Modified Main Loop**
After `mark_ready()` is called for each extracted table:
- Creates a `ThreadPoolExecutor` with 2 worker threads (can be adjusted)
- Submits upload task to executor
- Continues extracting next table immediately (doesn't wait)
- Collects futures for later joining

### 4. **Wait for Uploads**
Before closing connections:
- Waits for all upload futures to complete (10 min timeout each)
- Logs results and exit codes
- Properly shuts down executor

## Usage

**No new command-line flags needed.** The parallel upload is automatic when:
- `--table all` (or any table) is running
- `--no-auto-upload` is **NOT** specified

```bash
# Automatic parallel uploads
python .\scripts\extract_table_to_parquet.py --table all --export-dir .\exports

# No change to single-table extraction
python .\scripts\extract_table_to_parquet.py --table "Account Contacts" --export-dir .\exports
```

## Configuration

**Max concurrent uploads:** Currently set to **2 threads**
- Change in `_upload_table_worker` call: `upload_executor = ThreadPoolExecutor(max_workers=2)`
- Recommended: 2-3 (Snowflake connection limits)
- Too many = more memory + potential connection errors

**Upload timeout:** 10 minutes per table
- Change in line `future.result(timeout=600)`

## Benefits

✅ **Faster total runtime** - Uploads don't wait for all extractions  
✅ **Resource utilization** - Snowflake receives data while 4D extraction continues  
✅ **No breaking changes** - Works with existing workflow  
✅ **Thread-safe** - Each upload creates its own Snowflake connection  
✅ **Error handling** - Failed uploads are logged; extraction continues  

## Limitations

- Each upload thread opens a new Snowflake connection (may need extra authentication)
- Max 2-3 concurrent uploads recommended (Snowflake connection pooling)
- Extraction itself remains single-threaded (4D ODBC limitation)

## Example Output

```
[1/5] Processing table: ALERTS
4D Parquet extraction completed: table=ALERTS rows=205028 ... total_seconds=71.380
Queueing parallel upload for ALERTS

[2/5] Processing table: ACCOUNTS  
4D Parquet extraction completed: table=ACCOUNTS rows=50000 ... total_seconds=22.150
Queueing parallel upload for ACCOUNTS

[3/5] Processing table: TRANSACTIONS
4D Parquet extraction completed: table=TRANSACTIONS rows=100000 ... total_seconds=35.200
Queueing parallel upload for TRANSACTIONS

Waiting for 3 parallel uploads to complete...
All parallel uploads completed
Batch ID: c2efb8fd-446b-4b26-8331-a83e561d5a36
```

## To Revert

If you want to disable parallel uploads and return to sequential:
```bash
python .\scripts\extract_table_to_parquet.py --table all --export-dir .\exports --no-auto-upload
# Then manually run:
python .\scripts\upload_parquet_exports.py --batch-id <id>
```

Or modify line ~495 to comment out the upload executor code.
