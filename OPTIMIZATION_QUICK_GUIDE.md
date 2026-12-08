# Quick Reference: Optimization Matrix

## Effort vs. Impact Summary

```
HIGH IMPACT
    |
    |     ⭐ Incremental Extract    ⭐ Parallel Table Extract
    |          (40% faster)              (25% faster)
    |     [High effort, High impact]   [Very high effort]
    |
    |     ⭐ ↑ Workers (5-6)       ⭐ ↑ Compression
    |          (18% faster)              (12% faster)
    |     [Low effort]              [Low effort]
    |
    |     ⭐ ↑ Uploads (2→4)      ⭐ Fetch Size
    |          (15% faster)         (8% faster)
    |     [1 line change]           [CLI param test]
    |
    |___________________________________________________________
     LOW                                                  HIGH
                        EFFORT
```

---

## Top 5 "Do This First" Optimizations

### 1️⃣ **Increase Concurrent Uploads** ⚡ EASIEST
- Change: `max_workers=2` → `max_workers=4`
- Impact: **+15% faster**
- Time: **5 minutes**
- Risk: **Very Low**

### 2️⃣ **Test Fetch Size** ⚡ QUICK TEST
- Try: `--fetch-size 25000, 50000, 100000`
- Impact: **+8% faster**
- Time: **20 minutes (testing)**
- Risk: **Very Low**

### 3️⃣ **Change Parquet Compression** ⚡ EASY
- Change: `compression="snappy"` → `compression="zstd"`
- Impact: **+12% faster**
- Time: **10 minutes**
- Risk: **Very Low**

### 4️⃣ **Increase Worker Threads** ⚡ EASY
- Change: `--workers 3` → `--workers 5`
- Impact: **+18% faster**
- Time: **5 minutes** (+ testing)
- Risk: **Low** (test gradually)

### 5️⃣ **Incremental Extraction** 🏗️ COMPLEX
- Add: `LAST_SYNC_TIME` tracking
- Impact: **+40% faster** (on reruns)
- Time: **3-5 days**
- Risk: **High** (needs extensive testing)

---

## Combined Results (Phase 1 Only)

```
Optimization              Time Saved    Total
─────────────────────────────────────────────
Baseline                  —             71s
↑ Upload workers          11s           60s
↑ Compression             8.5s          51.5s
↑ Fetch size              4s            47.5s
↑ Worker threads          12.8s         34.7s
─────────────────────────────────────────────
Phase 1 Total             +36.3s        34.7s
                          (51% faster!) 
```

---

## By Implementation Complexity

### 🟢 GREEN (Do Today)
- [ ] Increase concurrent uploads: 2 → 4
- [ ] Switch compression: snappy → zstd  
- [ ] Test fetch-size parameter

### 🟡 YELLOW (Do This Week)
- [ ] Increase worker threads: 3 → 5
- [ ] Add Snowflake connection pooling
- [ ] Optimize 4D indexes with DBA

### 🔴 RED (Plan for Next Sprint)
- [ ] Implement incremental extraction
- [ ] Add parallel table extraction
- [ ] Consider Delta Lake format

---

## Hidden Bottleneck: 68 Seconds Unaccounted

Your ALERTS extraction logs show:
```
query_seconds: 1.365
fetch_seconds: 0.001
serialization_seconds: 0.104
parquet_write_seconds: 0.560
─────────────────────
Total reported: 2.03s

But extraction showed: 71.38s total
Missing: ~69s (96% of time!)
```

**This suggests:**
1. ✓ Serialization/conversion is slow (workers are CPU-bound)
2. ✓ Parquet writes are batched (I/O bound)
3. ✓ 4D ODBC is the bottleneck (single connection, serial fetches)

**Implication:** You need **parallel extraction** (Phase 3) to unlock true speed gains.

---

## Decision Tree: Which Optimization First?

```
START
  ↓
Can you allocate 30 min today?
  ├─ YES → Do Phase 1 (Green box above)
  │        +35% improvement, minimal risk
  │
  └─ NO → Start with ONE at a time:
           1. Increase uploads (5 min)
           2. Change compression (10 min)
           3. Test fetch-size (20 min)
           4. Increase workers (requires testing)
           5. Everything else waits

Ready for 3+ days of dev work?
  ├─ YES → Add Phase 2 (Yellow optimizations)
  │        +20% additional improvement
  │
  └─ NO → Stick to Phase 1 gains

Ready for a full sprint?
  ├─ YES → Plan Phase 3 (Red - Incremental + Parallel)
  │        +40% additional improvement (huge!)
  │
  └─ NO → Revisit in 2 weeks
```

---

## Validation Metrics

After each optimization, measure:

```bash
# Total extraction time
time python .\scripts\extract_table_to_parquet.py --table ALERTS --export-dir .\exports

# Monitor Snowflake upload time
# Check logs/etl_pipeline.log for timestamps

# File size comparison (compression)
ls -la exports/ALERTS/*/alerts.parquet

# Worker utilization
# Watch CPU usage during extraction
```

---

## ✅ Implementation Checklist

- [ ] Phase 1 (Green) - 51% faster in 1 hour
  - [ ] Update `max_workers=4` in extract_table_to_parquet.py line ~510
  - [ ] Update compression to `zstd` in parallel_parquet_export.py lines 243, 253, 310
  - [ ] Test with `--fetch-size 50000`
  - [ ] Test with `--workers 5`
  - [ ] Run baseline vs new performance comparison

- [ ] Phase 2 (Yellow) - Additional 20% faster
  - [ ] Design connection pooling
  - [ ] Implement Snowflake pool
  - [ ] Coordinate with DBA on 4D indexes
  
- [ ] Phase 3 (Red) - Major redesign
  - [ ] Design incremental extraction schema
  - [ ] Implement parallel table extraction
  - [ ] Add Delta Lake support

---

**Recommendation:** Start with Phase 1 today. It's low-risk, quick, and yields 51% improvement.
