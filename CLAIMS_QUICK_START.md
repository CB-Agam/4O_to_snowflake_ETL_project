# Claims Dashboard ETL - Quick Start

## ⚡ 30-Second Setup

1. **Verify `.env` has these variables:**
   ```
   FOURD_SERVER_CLAIMS_SOURCE=172.16.0.150
   FOURD_DSN_CLAIMS_SOURCE=4Ddump
   SNOWFLAKE_SCHEMA_CLAIMS=CLAIMS_SOURCE
   ```

2. **Run extraction and upload:**
   ```bash
   python .\scripts\extract_claims_to_parquet.py --export-dir .\exports
   ```

3. **Monitor progress** in terminal or check Snowflake tables in `CLAIMS_SOURCE` schema

## 📊 What Happens

| Step | Action | Time |
|------|--------|------|
| Connect | Authenticates to 4D Claims and Snowflake | 10-30s |
| Extract | Extracts 20 tables in parallel (3 workers each) | 2-5 min |
| Upload | Uploads to Snowflake in parallel (3 tables at a time) | 1-3 min |
| Complete | Updates status and closes connections | <1s |

**Total Time**: ~5-10 minutes for full run

## 🎯 Key Outputs

### Extracted Files
```
.\exports\
  ├─ ACCOUNTS\
  ├─ CLAIMS\
  ├─ CLAIMS_LIMITS_AND_EXTENSIONS\
  ├─ CLAIMS_OS_RECOVERY\
  └─ ... (20 total tables)
```

### Status Updates
Check Snowflake:
```sql
SELECT * FROM UW_RAW_STG.ETL_TABLE_STATUS 
WHERE BATCH_ID = '<your-batch-id>'
ORDER BY TABLE_NAME;
```

### Data Locations
```sql
SELECT * FROM CLAIMS_SOURCE.ACCOUNTS;
SELECT * FROM CLAIMS_SOURCE.CLAIMS;
-- ... all other tables in CLAIMS_SOURCE schema
```

## 📋 Column Information

Each uploaded table includes:

**Standard Columns**: All columns from 4D Claims tables (preserved as-is)

**Added Column**:
- `EXTRACTION_MONTH`: Previous month when extraction ran
  - If running in December → shows November (e.g., 2026-11)
  - If running in January → shows December (e.g., 2026-12)
  - Format: YYYY-MM

## 🔄 Parallel Processing

**During Extraction:**
- 20 tables processed sequentially
- Each table extracted by 3 parallel workers
- Each worker fetches rows in batches (default: 50,000)
- Result: Single Parquet file per table with EXTRACTION_MONTH added

**During Upload:**
- Up to 3 tables upload simultaneously
- Once a table completes, next one starts
- If upload fails, automatic retry (2 attempts)
- Successful uploads moved to archive directory

## ❌ Common Issues

### Issue: "DSN not found"
```
FIX: Verify FOURD_DSN_CLAIMS_SOURCE in .env matches 4D ODBC configuration
```

### Issue: Script takes too long
```
FIX: Reduce --fetch-size if 4D server is slow
     python .\scripts\extract_claims_to_parquet.py --fetch-size 25000
```

### Issue: "Parquet schema mismatch"
```
FIX: 4D table definition changed during extraction
     Ensure no one is modifying the table schema during run
```

### Issue: Partial upload failure
```
✓ Script will continue and report which tables failed
  Retry manually: python .\scripts\upload_parquet_exports.py --export-dir .\exports
```

## 📈 Status Transitions

For each table:
```
PENDING → EXTRACTING → READY → UPLOADING → UPLOADED
   ↓                      ↓                     ↓
 Registered         Extraction done       Upload done
                   Ready to upload
```

If error occurs: status becomes **FAILED** at that stage

## 💡 Usage Examples

### Extract everything (default)
```bash
python .\scripts\extract_claims_to_parquet.py --export-dir .\exports
```

### Extract only, don't upload yet
```bash
python .\scripts\extract_claims_to_parquet.py --export-dir .\exports --no-auto-upload
```

### Extract with smaller batches (slower 4D server)
```bash
python .\scripts\extract_claims_to_parquet.py --export-dir .\exports --fetch-size 25000
```

### Extract with single worker (debugging)
```bash
python .\scripts\extract_claims_to_parquet.py --export-dir .\exports --workers 1
```

### Extract to custom location
```bash
python .\scripts\extract_claims_to_parquet.py --export-dir C:\custom\claims\exports
```

## 🔍 Monitoring

**Terminal Output:**
```
Extracting 20 claims tables...
Prepared 20 tables for extraction
[1/20] Processing table: Accounts
[2/20] Processing table: Claims
...
Extraction completed: format=parquet table=ACCOUNTS rows=50000 workers=3
Starting parallel upload...
Upload complete: 20 total, 20 succeeded, 0 failed
```

**Snowflake Audit Table:**
```sql
SELECT 
  BATCH_ID,
  TABLE_NAME,
  STATUS,
  STEP_NUMBER,
  STARTED_AT,
  COMPLETED_AT,
  ROW_COUNT
FROM UW_RAW_STG.ETL_TABLE_STATUS
WHERE BATCH_ID = (SELECT MAX(BATCH_ID) FROM UW_RAW_STG.ETL_TABLE_STATUS)
ORDER BY TABLE_NAME;
```

**Log Files:**
```
logs/etl.log                 ← Main extraction logs
logs/etl_watchdog.log        ← Stall detection (if enabled)
```

## ✅ Verification

After completion, verify data:

```sql
-- Check tables exist
SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES 
WHERE TABLE_SCHEMA = 'CLAIMS_SOURCE'
ORDER BY TABLE_NAME;

-- Check EXTRACTION_MONTH column exists
SELECT * FROM CLAIMS_SOURCE.ACCOUNTS LIMIT 1;

-- Count rows per table
SELECT TABLE_NAME, ROW_COUNT(*)
FROM CLAIMS_SOURCE.* 
GROUP BY TABLE_NAME
ORDER BY TABLE_NAME;

-- Check previous month in EXTRACTION_MONTH
SELECT DISTINCT EXTRACTION_MONTH 
FROM CLAIMS_SOURCE.ACCOUNTS;
```

## 🚀 Next Steps

1. **Schedule with Windows Task Scheduler**
   - Run monthly or as needed
   - Point to: `C:\ETL\snowglake to 4D\scripts\extract_claims_to_parquet.py`

2. **Monitor Snowflake audit tables**
   - Set up alerts for FAILED status
   - Track row counts over time

3. **Optimize performance**
   - Adjust `--workers` based on 4D server capacity
   - Adjust `--fetch-size` based on ODBC driver performance
   - Consider off-peak hours for large extractions

4. **Backup Parquet exports**
   - Archive `exports/` directory periodically
   - Keep for disaster recovery or reprocessing

## 📞 Support

For issues, check:
1. `.env` file for correct configuration
2. `logs/etl.log` for detailed error messages
3. Snowflake `ETL_TABLE_STATUS` table for per-table status
4. `CLAIMS_DASHBOARD_GUIDE.md` for comprehensive documentation
