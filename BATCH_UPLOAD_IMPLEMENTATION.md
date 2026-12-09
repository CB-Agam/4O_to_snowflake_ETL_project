# Batch Upload Implementation Summary

## What Was Created

A new script `upload_batch_by_id.py` has been created to upload specific batches of Parquet files from the exports directory to Snowflake.

## Files Created

1. **scripts/upload_batch_by_id.py** (Main script)
   - Finds all Parquet files for a specific batch ID
   - Uploads them to Snowflake in sequence
   - Optionally archives uploaded files
   - Provides detailed logging and progress feedback

2. **UPLOAD_BATCH_BY_ID_GUIDE.md** (Comprehensive guide)
   - Complete usage documentation
   - Command examples
   - Troubleshooting guide
   - Batch ID explanation

3. **BATCH_UPLOAD_QUICK_REFERENCE.txt** (Quick reference)
   - Command cheat sheet
   - Real examples
   - Troubleshooting steps
   - Quick lookup format

## How It Works

### Core Functionality

```
1. Identify all Parquet files matching the batch ID
   Location: exports/[TABLE_NAME]/[BATCH_ID]/[table_name].parquet

2. Connect to Snowflake

3. For each Parquet file:
   - Determine table name from file location
   - Load Parquet data
   - Create table if needed
   - Append data to existing table

4. Optionally archive uploaded files:
   Move to: exports/uploaded_exports/[TABLE_NAME]/[table_name].parquet

5. Display upload summary with success/failure counts
```

### Key Features

✓ **Batch-specific upload** - Upload only files for a specific batch ID
✓ **Multi-table support** - Upload multiple tables in a single batch
✓ **Progress tracking** - Shows which files are being uploaded
✓ **Error handling** - Continues uploading remaining files if one fails
✓ **File archiving** - Optional move to uploaded_exports/ after success
✓ **Detailed logging** - All operations logged to `logs/upload_batch_by_id.log`
✓ **Windows compatible** - Works with Windows PowerShell paths

## Command Usage

### Basic Upload
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75"
```

### Upload to Specific Schema
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --schema CLAIMS_SOURCE
```

### Upload with Archiving
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" --archive
```

### Custom Database and Schema
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" ^
  --database DW_AGAM_DEV --schema CLAIMS_SOURCE
```

## Available Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `--batch-id` | TEXT | (required) | UUID of the batch to upload |
| `--export-dir` | PATH | ./exports | Location of Parquet files |
| `--database` | TEXT | config value | Snowflake database |
| `--schema` | TEXT | config value | Snowflake schema |
| `--archive` | FLAG | False | Move files to uploaded_exports/ |
| `--no-file-logging` | FLAG | False | Disable file logging |

## Finding Your Batch ID

```powershell
# List all Parquet files with batch IDs
Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet"

# Output format:
# C:\ETL\snowglake to 4D\exports\CLAIMS_TRANS_RCPT_ITEMS\[BATCH-ID]\claims_trans_rcpt_items.parquet
```

The batch ID is the UUID in the directory path.

## Verification

The script has been tested and verified to:

✓ Correctly identify Parquet files by batch ID
✓ Parse directory structure properly
✓ Build list of files to upload
✓ Provide user-friendly output

**Test Result:**
```
Found 1 Parquet file(s) for batch ID: c5732d5c-d69c-4bd7-8e32-9b03eeb93a75
  - CLAIMS_TRANS_RCPT_ITEMS\c5732d5c-d69c-4bd7-8e32-9b03eeb93a75\claims_trans_rcpt_items.parquet
```

## Related Scripts

- **extract_claims_to_parquet.py** - Extracts claims data with parallel upload
- **upload_parquet_exports.py** - Uploads all exports (alternative)
- **extract_table_to_parquet.py** - Main extraction script

## Notes for Your Specific Batch

You mentioned batch ID: **2bb11527-25a6-47ff-bb08-723c3ddcf4dc**

To upload this batch:
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "2bb11527-25a6-47ff-bb08-723c3ddcf4dc" --schema CLAIMS_SOURCE
```

If the batch files don't exist yet, check:
1. Have you run the extraction script successfully?
2. Do Parquet files exist in the exports directory?
3. Run the file listing command to find the correct batch ID

## Troubleshooting

### "No Parquet files found for batch ID"
- Verify batch ID is correct
- Check exports directory exists and has files
- Run `Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet"` to find valid batch IDs

### "Upload failed" with Snowflake errors
- Verify Snowflake connection settings in `config/settings.py`
- Check database and schema names match
- Ensure you have write permissions
- Review `logs/upload_batch_by_id.log` for details

### Files uploaded to wrong location
- Use `--database` and `--schema` flags explicitly
- Verify settings in `config/settings.py`

## Next Steps

1. Find your batch ID: `Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet"`
2. Upload using: `python .\scripts\upload_batch_by_id.py --batch-id "[YOUR-BATCH-ID]"`
3. Check results in Snowflake
4. Archive successfully uploaded files: `--archive` flag

See **BATCH_UPLOAD_QUICK_REFERENCE.txt** for quick command lookup.
