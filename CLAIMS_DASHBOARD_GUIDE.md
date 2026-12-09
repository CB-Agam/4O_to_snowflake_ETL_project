# Claims Dashboard ETL Script

## Overview

The `extract_claims_to_parquet.py` script is a specialized ETL pipeline for extracting claims data from a 4D database (Claims Dashboard) to Snowflake. It follows the same extraction and upload patterns as the main ETL script but with claims-specific enhancements.

## Key Features

✅ **Claims-Specific Connections**: Uses separate 4D server and DSN for claims data  
✅ **Predefined Table List**: Extracts 20 claims-related tables by default  
✅ **Extraction Month Tracking**: Automatically adds `EXTRACTION_MONTH` column (shows previous month)  
✅ **Parallel Processing**: 3 concurrent workers for fast extraction  
✅ **Parallel Upload**: 3 concurrent upload workers with automatic retries  
✅ **Status Tracking**: Updates `ETL_TABLE_STATUS` table for each step  
✅ **Audit Logging**: Comprehensive logging to Snowflake audit tables  
✅ **Table Creation**: Automatically creates tables in Snowflake claims schema if they don't exist  
✅ **Data Append Mode**: New data is appended to existing tables  

## Supported Tables

The script extracts the following 20 claims tables:

1. Accounts
2. Claims
3. Claims Limits and Extensions
4. Claims OS Recovery
5. Claims Partc Reserve Pmnts
6. Claims Partc Reserves
7. Claims Participants
8. Claims RI Split
9. Claims Trans
10. Claims Trans RI
11. EB Claims
12. EB Claims Service Dates
13. Global Names
14. List Manager Table
15. Locations
16. Policy Info
17. Policy Limits of Liability
18. Policy RI Split
19. Risk Items
20. Transaction

## Environment Variables

The script requires these environment variables to be set in `.env`:

**4D Claims Source Connection:**
```
FOURD_SERVER_CLAIMS_SOURCE=172.16.0.150
FOURD_DSN_CLAIMS_SOURCE=4Ddump
```

**Snowflake Claims Schema:**
```
SNOWFLAKE_SCHEMA_CLAIMS=CLAIMS_SOURCE
```

**Standard Settings (shared with main ETL):**
```
FOURD_PORT=19812
FOURD_DATABASE=QueryDatabse
FOURD_USERNAME=zaccess_odbc
FOURD_PASSWORD=odbc
FOURD_DRIVER=4D v18 ODBC Driver 64-bit

SNOWFLAKE_ACCOUNT=zfb92242.us-east-1
SNOWFLAKE_USER=agamdev@icdgroup.net
SNOWFLAKE_WAREHOUSE=ANA_DEV_WH
SNOWFLAKE_DATABASE=DW_AGAM_DEV
SNOWFLAKE_SCHEMA=UW_RAW_STG
SNOWFLAKE_ROLE=ANA_DEV_ROLE
```

## Usage

### Basic Extraction and Upload

Extract all claims tables and upload to Snowflake:

```bash
python .\scripts\extract_claims_to_parquet.py --export-dir .\exports
```

### Extract Only (No Upload)

Extract tables without automatic upload:

```bash
python .\scripts\extract_claims_to_parquet.py --export-dir .\exports --no-auto-upload
```

### Custom Options

```bash
python .\scripts\extract_claims_to_parquet.py `
  --export-dir .\exports `
  --archive-dir .\uploaded_exports `
  --fetch-size 50000 `
  --workers 3 `
  --database DW_AGAM_DEV `
  --claims-schema CLAIMS_SOURCE `
  --no-watchdog
```

## Command-Line Arguments

```
--export-dir DIR
  Output directory for Parquet exports
  Default: ./exports

--archive-dir DIR
  Directory to archive uploaded Parquet files
  Default: <export-dir>/uploaded_exports

--fetch-size N
  Rows per batch from 4D (default: 50000, max: 100000)

--workers N
  Parallel extraction workers per table (1-3, default: 3)

--database DB
  Snowflake audit database (default: SNOWFLAKE_DATABASE)

--schema SCHEMA
  Snowflake audit schema (default: SNOWFLAKE_SCHEMA)

--claims-schema SCHEMA
  Snowflake claims schema for data upload
  Default: SNOWFLAKE_SCHEMA_CLAIMS

--no-file-logging
  Disable file logging, only log to Snowflake

--no-auto-upload
  Leave extracted Parquet files READY without uploading

--no-watchdog
  Disable the stall watchdog

--watchdog-warn-minutes N
  Minutes without progress before WARNING (default: 5)

--watchdog-critical-minutes N
  Minutes without progress before CRITICAL (default: 15)

--watchdog-snowflake-log
  Let watchdog update ETL_PIPELINE_LOG directly
```

## Workflow

The script follows this workflow for each table:

```
1. REGISTER TABLE AS PENDING
   ↓
2. BEGIN EXTRACTION (status = EXTRACTING)
   ├─ Connect to 4D Claims source
   ├─ Get column metadata
   ├─ Extract data to Parquet (parallel)
   └─ Add EXTRACTION_MONTH column
   ↓
3. MARK READY (status = READY)
   ↓
4. BEGIN UPLOAD (status = UPLOADING)
   ├─ Read Parquet file
   ├─ Create Snowflake table if needed
   ├─ Upload data to CLAIMS_SOURCE schema (parallel)
   └─ Archive Parquet file
   ↓
5. MARK UPLOADED (status = UPLOADED)
```

## EXTRACTION_MONTH Column

Each extracted table includes an `EXTRACTION_MONTH` column that automatically contains:

- **If extraction is in December 2026**: Column shows `2026-11` (November 2026)
- **If extraction is in January 2027**: Column shows `2026-12` (December 2026)
- **Pattern**: Column shows the PREVIOUS month

This allows historical tracking of when data was extracted and enables monthly partitioning.

### How It Works

1. Script determines current month when run
2. Calculates previous month (e.g., Nov for Dec extraction)
3. After Parquet extraction completes, adds column with previous month value
4. All rows in the Parquet file have the same EXTRACTION_MONTH value

## Status Tracking

The script updates the `ETL_TABLE_STATUS` table with these status values:

| Status | Meaning |
|--------|---------|
| PENDING | Table registered, extraction not started |
| EXTRACTING | Extraction in progress |
| READY | Extraction complete, waiting for upload |
| UPLOADING | Upload to Snowflake in progress |
| UPLOADED | Successfully uploaded to Snowflake |
| FAILED | Extraction or upload failed |

Each table's status is independently tracked, so if one table fails, others continue processing.

## Parallel Processing

### Extraction (Per Table)

- **3 Workers by default** (configurable with `--workers`)
- Each worker processes a range of rows in parallel
- Results are merged into a single Parquet file
- Worker count capped at 3 to avoid overwhelming 4D source

### Upload (All Tables)

- **3 Upload Workers** for concurrent table uploads
- Independent upload per table (one table = one worker slot)
- If 5 tables are ready, first 3 upload concurrently, others queue
- Each worker manages its own retry logic (2 retries by default)

## Connection Management

The script properly manages database connections:

✅ **Single Snowflake Connection**: Shared across all operations  
✅ **Exclusive 4D Connection**: Used for extraction phase only  
✅ **Parallel Worker Reuse**: All workers reuse main connection  
✅ **Graceful Cleanup**: Connections closed on completion or error  
✅ **Signal Handling**: Updates status on Ctrl+C before exit  

## Logging

Logs are written to multiple destinations:

| Destination | Content |
|-------------|---------|
| `logs/etl.log` | Main ETL logs |
| `logs/etl_watchdog.log` | Stall detection logs |
| `Snowflake ETL_PIPELINE_LOG` | Audit events |
| `Snowflake ETL_EXECUTION_HISTORY` | Extraction metrics |

## Error Handling

**Partial Failures**: If some tables fail to extract, the script continues processing others and reports partial success.

**Retry Logic**: Upload failures automatically retry up to 2 times before marking as failed.

**Signal Handling**: Ctrl+C gracefully stops the script and updates the status of the last table being processed.

**Connection Failures**: If a connection fails, the script logs details and exits with status code 1.

## Performance Optimization

1. **Parallel Extraction**: Extract multiple tables simultaneously where possible
2. **Batch Processing**: Rows fetched in configurable batches (default 50,000)
3. **Connection Pooling**: Single connection shared across workers
4. **Compression**: Parquet files use Snappy compression
5. **Archive Management**: Uploaded files moved to archive directory to free space

## Troubleshooting

### "No accessible tables" Error

**Cause**: 4D Claims connection configuration is incorrect  
**Fix**: Verify `FOURD_SERVER_CLAIMS_SOURCE` and `FOURD_DSN_CLAIMS_SOURCE` in `.env`

### "Windows fatal exception: access violation"

**Cause**: 4D ODBC driver memory issue (usually with large batches)  
**Fix**: Reduce `--fetch-size` (e.g., from 50000 to 25000)

### "Parquet schema mismatch"

**Cause**: Column types changed between extraction batches  
**Fix**: Ensure table schema is stable; check 4D table for concurrent modifications

### Script Not Stopping

**Cause**: Upload workers still running or connection not closed  
**Fix**: This should not happen with the fixed connection pooling. Use Ctrl+C if needed.

### "Connection refused" or "Cannot login"

**Cause**: Snowflake or 4D server is unreachable  
**Fix**: Check firewall rules, VPN, server status, and credentials

## Comparison with Main ETL Script

| Feature | Main Script | Claims Script |
|---------|-------------|---------------|
| Connection | Auto-discovered 4D | Claims-specific 4D server |
| Table List | Dynamic (all or specific) | Fixed (20 tables) |
| Column Addition | None | Adds EXTRACTION_MONTH |
| Upload Schema | Main schema (UW_RAW_STG) | Claims schema (CLAIMS_SOURCE) |
| Initial Load | Table must exist | Creates table if missing |
| Append Mode | Yes | Yes |
| Row Count Update | Yes | Yes |

## Related Files

- `etl/claims_parquet_helper.py` - Helper module for adding EXTRACTION_MONTH column
- `etl/parallel_upload.py` - Parallel upload orchestrator (shared)
- `etl/parallel_parquet_export.py` - Parallel Parquet export (shared)
- `scripts/upload_parquet_exports.py` - Parquet upload utilities (shared)
- `connections/fourd_connection.py` - 4D database connection (updated for claims)
- `config/settings.py` - Configuration settings (updated for claims)

## Future Enhancements

Potential improvements to consider:

- [ ] Add data validation rules
- [ ] Implement incremental extraction (changed data only)
- [ ] Add data quality metrics per table
- [ ] Email notifications on completion/failure
- [ ] Dashboard showing ETL status
- [ ] Automated scheduling via Windows Task Scheduler
- [ ] Support for multiple claims sources
