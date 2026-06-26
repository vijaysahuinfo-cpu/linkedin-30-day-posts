# Day 11: Iceberg Compaction — Why Our CDC Merge Took 4 Hours (And How We Got It to 22 Minutes)

---

Our nightly CDC merge job was supposed to finish by 2 AM. It started finishing at 5:47 AM.

3.8 million changed records. 47 GB of Hudi MOR (Merge-on-Read) delta files. The merge was spending 78% of its time reading and reconciling tiny 2-4 MB log files scattered across 14,000 base files.

We switched to Iceberg's Copy-on-Write strategy with aggressive compaction. Same data, same cluster. 22 minutes.

Here's the war story and the engineering decisions that made it work.

---

## The Setup: CDC From Oracle to the Lake

Our ERP system (Oracle 19c) generates ~3.8M row changes per night across 12 tables. Classic CDC pattern:
- Debezium captures changes
- Kinesis buffers them
- Spark streaming writes to the lakehouse every 5 minutes

In Hudi MOR mode, each 5-minute batch writes a small delta log file. At read time, the engine must merge the base file + all accumulated delta logs to reconstruct the current row.

By 2 AM, we had:
- 14,000 base files (~200MB each)
- 67,000 delta log files (~2-4MB each)
- Read queries were scanning 81,000 files to answer simple lookups

---

## COW vs MOR: The Trade-off Nobody Explains Well

**Copy-on-Write (COW):**
- Every update rewrites the entire data file containing that row
- Write amplification: change 1 row in a 256MB file → rewrite 256MB
- But reads are FAST — no merge needed, files are always "complete"

**Merge-on-Read (MOR):**
- Updates write only a small delta/log file
- Writes are FAST — just append a few KB
- But reads are SLOW — must merge base + all deltas at query time

The conventional wisdom: "Use MOR for write-heavy, COW for read-heavy."

But that ignores **compaction frequency**. With proper compaction, COW write amplification is manageable. Without compaction, MOR read performance degrades exponentially as deltas pile up.

---

## What Was Actually Happening

```
Day 1: 14,000 base files + 4,800 deltas → Read: 2.1 seconds
Day 5: 14,000 base files + 24,000 deltas → Read: 8.7 seconds
Day 14: 14,000 base files + 67,000 deltas → Read: 34.2 seconds
CDC Merge at Day 14: 4 hours 12 minutes (mostly reading + reconciling)
```

We had a compaction job scheduled weekly. But with 3.8M changes per NIGHT, weekly compaction was like mopping a floor during a monsoon.

---

## The Fix: Iceberg COW + Binned Compaction

### Step 1: Switch to Iceberg COW

```python
spark.sql("""
    CREATE TABLE catalog.curated.ar_invoice_dtl (
        invoice_id BIGINT,
        customer_id BIGINT,
        amount DECIMAL(18,2),
        status STRING,
        last_modified TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (days(last_modified))
    TBLPROPERTIES (
        'write.update.mode' = 'copy-on-write',
        'write.merge.mode' = 'copy-on-write',
        'write.target-file-size-bytes' = '134217728'
    )
""")
```

### Step 2: Aggressive Compaction Schedule

Instead of weekly, we run compaction every 2 hours:

```python
from pyspark.sql import SparkSession

spark.sql("""
    CALL catalog.system.rewrite_data_files(
        table => 'catalog.curated.ar_invoice_dtl',
        strategy => 'binpack',
        options => map(
            'target-file-size-bytes', '268435456',
            'min-file-size-bytes', '67108864',
            'max-file-size-bytes', '536870912',
            'min-input-files', '5',
            'partial-progress.enabled', 'true',
            'partial-progress.max-commits', '10'
        )
    )
""")
```

**Key parameters explained:**
- `target-file-size-bytes` = 256MB (sweet spot for our Trino query pattern)
- `min-input-files` = 5 (don't compact unless there are at least 5 small files to merge)
- `partial-progress` = true (commit progress every 10 file groups, so if the job fails halfway, completed work isn't lost)

### Step 3: Sort Order for Compaction

```python
spark.sql("""
    ALTER TABLE catalog.curated.ar_invoice_dtl
    WRITE ORDERED BY entity_code, invoice_date
""")
```

Sorting during compaction means post-compaction files have tight min/max ranges → better pruning → faster reads.

---

## The Results

| Metric | Before (Hudi MOR) | After (Iceberg COW + Compaction) |
|--------|-------------------|----------------------------------|
| CDC merge time | 4h 12min | 22 minutes |
| Files scanned per query | 81,000 | 3,200 |
| Average read latency | 34.2s | 1.8s |
| S3 GET requests/day | 2.4M | 180K |
| S3 cost/month | ₹47,000 | ₹8,200 |
| Write amplification | Low (append-only) | 2.3x (acceptable) |

The write amplification went up — COW rewrites whole files. But our write window is overnight batch, and 22 minutes of writes vs 4 hours of reads-during-merge was an easy trade-off.

---

## When to Choose COW vs MOR

| Scenario | Choose | Reason |
|----------|--------|--------|
| Nightly batch CDC, heavy read workload | COW | Reads dominate; pay write cost at night |
| Real-time streaming (sub-second latency) | MOR | Can't afford rewriting 256MB files per event |
| Mixed (streaming ingest + batch analytics) | MOR + frequent compaction | Best of both if you invest in compaction infra |
| Regulatory tables (audit queries) | COW | Every read must be fast and deterministic |

---

## The Takeaway

The COW vs MOR debate isn't about which is "better." It's about where you want to pay the cost.

COW pays at write time. MOR pays at read time. But MOR's read cost compounds silently until your 2 AM job finishes at 6 AM and someone's dashboard shows yesterday's numbers at noon.

Compaction is not optional. It's not a "nice to have." It's the difference between a working system and a time bomb.

---

What's your compaction strategy? Do you run it on a schedule, trigger it on file count thresholds, or pray? 👇

---

#ApacheIceberg #DataEngineering #CDC #Compaction #DataLake #ChangeDataCapture

---

## 🤖 DALL-E Image Prompt

A before/after comparison of data file organization. Left side: hundreds of tiny scattered file icons in chaotic arrangement with red arrows showing complex merge paths between them (labeled chaos). Right side: neat rows of uniform larger file blocks with clean single arrows flowing downward (labeled order). A compaction funnel/press machine in the center transforms the left into the right. Color palette: red/orange chaos on left, clean blue/teal order on right, industrial gray compaction machine, white background, technical diagram style, no text.

---

## 🎯 Interview Q&A

**Q: Explain Copy-on-Write vs Merge-on-Read in Iceberg. When would you choose each?**

A: COW rewrites the entire data file when any row in it is updated — high write amplification but reads are always fast since files are self-contained. MOR appends small delta/delete files alongside base files — writes are cheap but reads must reconcile deltas at query time. Choose COW for batch-heavy workloads where reads dominate and write windows are flexible. Choose MOR for real-time streaming where write latency matters and you can invest in frequent compaction to keep read performance acceptable.

**Q: What is compaction in Iceberg and why is it critical?**

A: Compaction rewrites many small files into fewer large files (binpack strategy) or reorganizes data within files for better column statistics (sort strategy). Without it, write-heavy tables accumulate thousands of small files that degrade read performance (more S3 GETs, more metadata overhead, poor min/max pruning). I run compaction every 2 hours with `min-input-files=5` threshold and `partial-progress=true` so interrupted compactions don't lose work. The key metric I monitor: average files-scanned-per-query should stay under 5,000.

**Q: How would you debug a CDC merge job that's running slower than expected?**

A: First check file count and size distribution — if there are thousands of tiny files (<10MB), compaction is overdue. Then check the merge strategy: MOR accumulates delta files that multiply read cost; switching to COW with sorted writes can dramatically reduce merge time. Check partition skew — one hot partition receiving all changes means one executor does all the work. Finally, verify sort order aligns with merge key — unsorted files force full-file reads during MERGE INTO operations. I'd also check Spark UI for shuffle spill and executor memory pressure.

---