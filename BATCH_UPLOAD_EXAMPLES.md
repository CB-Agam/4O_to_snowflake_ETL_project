# Batch Upload - Real-World Examples

## Example 1: Upload Claims Batch from Extraction

**Scenario:** You just extracted claims data and want to upload it to Snowflake.

**Step 1:** Find the batch ID from extraction output
```
Extraction completed: format=parquet table=CLAIMS_TRANS_RCPT_ITEMS rows=205028
Batch ID: c5732d5c-d69c-4bd7-8e32-9b03eeb93a75
```

**Step 2:** Upload to Snowflake
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75"
```

**Step 3:** See output
```
Found 1 Parquet file(s) for batch ID: c5732d5c-d69c-4bd7-8e32-9b03eeb93a75
  - CLAIMS_TRANS_RCPT_ITEMS\c5732d5c-d69c-4bd7-8e32-9b03eeb93a75\claims_trans_rcpt_items.parquet

[1/1] Uploading CLAIMS_TRANS_RCPT_ITEMS...
[OK] Uploaded successfully

============================================================
Upload Summary:
  Total:     1
  Succeeded: 1
  Failed:    0
============================================================
```

---

## Example 2: Upload Multiple Tables in One Batch

**Scenario:** A batch contains multiple claims tables extracted at the same time.

**Setup:** Files in exports/
```
exports/
├── CLAIMS_TRANS_RCPT_ITEMS/
│   └── 2bb11527-25a6-47ff-bb08-723c3ddcf4dc/
│       └── claims_trans_rcpt_items.parquet
├── CLAIMS_DETAIL/
│   └── 2bb11527-25a6-47ff-bb08-723c3ddcf4dc/
│       └── claims_detail.parquet
└── TRANSACTION/
    └── 2bb11527-25a6-47ff-bb08-723c3ddcf4dc/
        └── transaction.parquet
```

**Command:**
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "2bb11527-25a6-47ff-bb08-723c3ddcf4dc"
```

**Output:**
```
Found 3 Parquet file(s) for batch ID: 2bb11527-25a6-47ff-bb08-723c3ddcf4dc
  - CLAIMS_TRANS_RCPT_ITEMS\2bb11527-25a6-47ff-bb08-723c3ddcf4dc\claims_trans_rcpt_items.parquet
  - CLAIMS_DETAIL\2bb11527-25a6-47ff-bb08-723c3ddcf4dc\claims_detail.parquet
  - TRANSACTION\2bb11527-25a6-47ff-bb08-723c3ddcf4dc\transaction.parquet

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

---

## Example 3: Upload to Specific Claims Schema

**Scenario:** Your organization has a dedicated CLAIMS_SOURCE schema for claims data.

**Command:**
```powershell
python .\scripts\upload_batch_by_id.py ^
  --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" ^
  --schema CLAIMS_SOURCE
```

This uploads all files from the batch to the CLAIMS_SOURCE schema instead of the default schema.

---

## Example 4: Upload and Archive Files

**Scenario:** You want to upload AND keep track of what's been uploaded by moving files.

**Command:**
```powershell
python .\scripts\upload_batch_by_id.py ^
  --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" ^
  --archive
```

**Result:**
- Uploads all files
- Moves uploaded files to `exports/uploaded_exports/[TABLE]/`
- Prevents accidental re-uploads

**Directory before:**
```
exports/
└── CLAIMS_TRANS_RCPT_ITEMS/
    └── c5732d5c-d69c-4bd7-8e32-9b03eeb93a75/
        └── claims_trans_rcpt_items.parquet
```

**Directory after:**
```
exports/
├── CLAIMS_TRANS_RCPT_ITEMS/
│   └── c5732d5c-d69c-4bd7-8e32-9b03eeb93a75/
│       └── (empty)
└── uploaded_exports/
    └── CLAIMS_TRANS_RCPT_ITEMS/
        └── claims_trans_rcpt_items.parquet
```

---

## Example 5: Custom Database and Schema

**Scenario:** You need to upload to a different database and schema than the default.

**Command:**
```powershell
python .\scripts\upload_batch_by_id.py ^
  --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75" ^
  --database DW_PRODUCTION ^
  --schema CLAIMS_STAGING
```

This uploads to the CLAIMS_STAGING schema in the DW_PRODUCTION database.

---

## Example 6: Retry Failed Upload

**Scenario:** An upload failed, and you want to retry the same batch.

**Step 1:** Identify the batch
```powershell
Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet" | Select-Object FullName
```

**Step 2:** Retry the upload
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75"
```

The script will re-upload all files from that batch. If they already exist in Snowflake, the data will be appended (not replaced).

---

## Example 7: Check Logs After Upload

**Scenario:** Upload completed but you want to review what happened.

**View latest 50 lines of log:**
```powershell
Get-Content .\logs\upload_batch_by_id.log -Tail 50
```

**View complete upload log:**
```powershell
Get-Content .\logs\upload_batch_by_id.log
```

**Find errors in log:**
```powershell
Select-String "ERROR" .\logs\upload_batch_by_id.log
```

---

## Example 8: Verify Upload in Snowflake

**Scenario:** You want to confirm the data was uploaded successfully.

**Command in Snowflake:**
```sql
-- Check row count
SELECT COUNT(*) as total_rows 
FROM DW_AGAM_DEV.CLAIMS_SOURCE.CLAIMS_TRANS_RCPT_ITEMS;

-- Check latest upload
SELECT MAX(LOAD_TIMESTAMP) as latest_upload 
FROM DW_AGAM_DEV.CLAIMS_SOURCE.CLAIMS_TRANS_RCPT_ITEMS;

-- Check extraction month
SELECT DISTINCT EXTRACTION_MONTH 
FROM DW_AGAM_DEV.CLAIMS_SOURCE.CLAIMS_TRANS_RCPT_ITEMS 
ORDER BY EXTRACTION_MONTH DESC;
```

---

## Example 9: Handle "No files found" Error

**Scenario:** Script says no files found for your batch ID.

**Step 1:** List all available batches
```powershell
Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet"
```

**Output:**
```
C:\ETL\snowglake to 4D\exports\CLAIMS_TRANS_RCPT_ITEMS\c5732d5c-d69c-4bd7-8e32-9b03eeb93a75\claims_trans_rcpt_items.parquet
```

**Step 2:** Use correct batch ID
```powershell
python .\scripts\upload_batch_by_id.py --batch-id "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75"
```

---

## Example 10: Automated Batch Processing

**Scenario:** You have multiple batches to upload in sequence.

**PowerShell script:**
```powershell
$batches = @(
    "c5732d5c-d69c-4bd7-8e32-9b03eeb93a75",
    "2bb11527-25a6-47ff-bb08-723c3ddcf4dc",
    "another-batch-id-here"
)

foreach ($batch in $batches) {
    Write-Host "Uploading batch: $batch"
    python .\scripts\upload_batch_by_id.py --batch-id $batch --archive
    if ($LASTEXITCODE -eq 0) {
        Write-Host "Batch $batch uploaded successfully"
    } else {
        Write-Host "ERROR: Batch $batch upload failed"
    }
}
```

This script:
1. Loops through each batch ID
2. Uploads the batch
3. Archives successfully uploaded files
4. Reports success or failure

---

## Troubleshooting Guide

### Problem: "OSError: [Errno 22] Invalid argument"
**Cause:** Windows Store Python has known issues with Snowflake

**Solution:** Use the system Python or conda environment instead:
```powershell
# Check which Python you're using
python --version
python -c "import sys; print(sys.executable)"

# If using Windows Store Python, install a standard Python
# or use conda environment
```

### Problem: "No Parquet files found"
**Cause:** Batch ID doesn't match any files or files don't exist

**Solution:**
```powershell
# Find the correct batch ID
Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet"

# Use the correct ID from the path
python .\scripts\upload_batch_by_id.py --batch-id "[CORRECT-ID]"
```

### Problem: Upload succeeds but data not in Snowflake
**Cause:** Wrong database or schema specified

**Solution:** Verify before uploading:
```powershell
# Check config defaults
Get-Content .\config\settings.py | Select-String "SNOWFLAKE_DATABASE|SNOWFLAKE_SCHEMA"

# Or specify explicitly
python .\scripts\upload_batch_by_id.py ^
  --batch-id "batch-id" ^
  --database DW_AGAM_DEV ^
  --schema CLAIMS_SOURCE
```

---

## Quick Command Cheat Sheet

```powershell
# Find batch IDs
Get-ChildItem -Path "exports" -Recurse -Filter "*.parquet"

# Simple upload
python .\scripts\upload_batch_by_id.py --batch-id "BATCH-ID"

# Upload to specific schema
python .\scripts\upload_batch_by_id.py --batch-id "BATCH-ID" --schema CLAIMS_SOURCE

# Upload and archive
python .\scripts\upload_batch_by_id.py --batch-id "BATCH-ID" --archive

# View logs
Get-Content .\logs\upload_batch_by_id.log -Tail 50
```
