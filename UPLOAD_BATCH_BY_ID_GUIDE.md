# Upload Batch by ID - User Guide

## Overview

The `upload_batch_by_id.py` script allows you to upload a specific batch of Parquet files from the exports directory to Snowflake. This is useful when you want to upload files that were previously extracted without uploading, or to retry a batch upload.

## Script Location

```
scripts/upload_batch_by_id.py
```

## Basic Usage

### Upload a batch to default schema

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75"
```

### Upload to a specific schema

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --schema CLAIMS_SOURCE
```

### Upload with archiving (move files after upload)

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --archive
```

## Full Command Options

```
Options:
  --batch-id TEXT           Batch ID to upload (UUID format) [required]
  --export-dir PATH         Export directory (default: ./exports)
  --database TEXT           Snowflake database (default: from config)
  --schema TEXT             Snowflake schema (default: from config)
  --archive                 Archive uploaded files to uploaded_exports/
  --no-file-logging         Disable file logging
  --help                    Show help message
```

## Examples

### Example 1: Upload claims batch to CLAIMS_SOURCE schema

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --schema CLAIMS_SOURCE
```

### Example 2: Upload batch and archive files

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "2bb11527-25a6-47ff-bb08-723c3ddcf4dc" --archive
```

This will:
- Find all Parquet files for batch `2bb11527-25a6-47ff-bb08-723c3ddcf4dc`
- Upload them to Snowflake
- Move uploaded files to `exports/uploaded_exports/[TABLE_NAME]/`

### Example 3: Custom export directory

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --export-dir "D:\custom_exports"
```

## Understanding Batch IDs

Batch IDs are UUID identifiers generated during extraction. Each Parquet file is organized by table name and batch ID:

```
exports/
├── CLAIMS_TRANS_RCPT_ITEMS/
│   └── c5732d5c-d69c-4bd7-8e32-9b03eeb93a75/
│       └── claims_trans_rcpt_items.parquet
├── CLAIMS_DETAIL/
│   └── c5732d5c-d69c-4bd7-8e32-9b03eeb93a75/
│       └── claims_detail.parquet
└── ...
```

To find your batch ID, check the output messages from the extraction script or list the exports directory:

```powershell
# List all batch IDs
Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet" | ForEach-Object { $_.FullName }
```

## Output

The script provides detailed feedback:

```
Found 3 Parquet file(s) for batch ID: c5732d5c-d69c-4bd7-8e32-9b03eeb93a75
  - CLAIMS_TRANS_RCPT_ITEMS\c5732d5c-d69c-4bd7-8e32-9b03eeb93a75\claims_trans_rcpt_items.parquet
  - CLAIMS_DETAIL\c5732d5c-d69c-4bd7-8e32-9b03eeb93a75\claims_detail.parquet
  - TRANSACTION\c5732d5c-d69c-4bd7-8e32-9b03eeb93a75\transaction.parquet

[1/3] Uploading CLAIMS_TRANS_RCPT_ITEMS...
[OK] Uploaded successfully

[2/3] Uploading CLAIMS_DETAIL...
[OK] Uploaded successfully

[3/3] Uploading TRANSACTION...
[OK] Uploaded successfully

============================================================
Upload Summary:
  Total:     3
  Succeeded: 3
  Failed:    0
============================================================
```

## Error Handling

If no files are found for the batch ID, the script will:
1. Display a warning
2. List all available batch IDs
3. Exit with status 1

Example:
```
WARNING: No Parquet files found for batch ID: invalid-batch-id

Searched in: C:\ETL\snowglake to 4D\exports
Batch ID: invalid-batch-id

Available batches:
  c5732d5c-d69c-4bd7-8e32-9b03eeb93a75
  2bb11527-25a6-47ff-bb08-723c3ddcf4dc
```

If upload fails for a specific table, the script will:
1. Log the error
2. Continue with remaining tables
3. Display a final summary with failure count
4. Exit with status 1

## Logging

Logs are written to: `logs/upload_batch_by_id.log`

Each upload operation is logged with:
- Timestamp
- Table name
- Batch ID
- Success/failure status
- Error details (if failed)

## Archiving Files

Use the `--archive` flag to move uploaded files to a separate directory:

```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --archive
```

Files are moved to: `exports/uploaded_exports/[TABLE_NAME]/`

This prevents accidental re-uploads and helps organize your export directory.

## Troubleshooting

### No Parquet files found

**Problem**: Script returns "WARNING: No Parquet files found"

**Solution**:
1. Verify the batch ID is correct
2. Check that Parquet files exist in the exports directory
3. Ensure files haven't been moved or deleted

### Upload fails

**Problem**: "Upload failed: [Error message]"

**Solution**:
1. Check Snowflake connection settings in `config/settings.py`
2. Verify credentials are still valid
3. Check Snowflake database and schema exist and you have permissions
4. Review logs in `logs/upload_batch_by_id.log` for details

### Database/Schema mismatch

**Problem**: Files upload to wrong database or schema

**Solution**:
1. Explicitly specify database and schema:
   ```powershell
   python .\scripts\upload_batch_by_id.py --batch-id "..." --database DW_AGAM_DEV --schema CLAIMS_SOURCE
   ```

## Related Scripts

- `extract_claims_to_parquet.py` - Main claims extraction script
- `upload_parquet_exports.py` - Upload all exports (alternative)
- `extract_table_to_parquet.py` - Main extraction script for other tables
