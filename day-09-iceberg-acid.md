# Day 9: ACID Transactions on S3 — How Iceberg Solved Concurrent Write Conflicts

---

Two Spark jobs. Same table. Same partition. Running simultaneously.

One was live ingestion. The other was a quarterly backfill.

Result? 12 hours of invoices vanished. Gone. Like they never existed.

In a tax system. During quarter-end.

Here's how Iceberg made this impossible.

---

## What Happened (Pre-Iceberg)

With Hive on S3, "writing" means:
1. Generate Parquet files in a temp directory
2. Move them to the final partition path
3. Update the Hive metastore

The problem: if Job A writes files `part-001.parquet` through `part-050.parquet`, and Job B writes `part-001.parquet` through `part-030.parquet` to the SAME path — Job B overwrites Job A's files with the same names.

No error. No warning. No conflict detection.

We lost 12 hours of live data because a backfill job's output files had the same auto-generated names as the live job's files.

---

## How Iceberg's ACID Works

Iceberg uses **optimistic concurrency control** with an atomic metadata commit:

```
Snapshot v1 (current) → Manifest List → [manifest-1, manifest-2]
                                          ↓           ↓
                                      [file-a, file-b] [file-c]

Job A wants to ADD files [file-d, file-e]:
1. Reads current snapshot (v1)
2. Writes data files to S3 (unique UUID names — NEVER collides)
3. Creates new manifest pointing to [file-d, file-e]
4. Attempts atomic commit: v1 → v2 (adds new manifest)

Job B simultaneously wants to ADD files [file-f]:
1. Also reads current snapshot (v1)
2. Writes data files (unique names)
3. Creates new manifest pointing to [file-f]
4. Attempts atomic commit: v1 → v2

CONFLICT DETECTED: Only ONE can succeed in updating v1 → v2.
Loser (Job B) retries: reads v2, revalidates, commits v2 → v3.
```

Key insight: Data files are NEVER overwritten. They have UUID names. Conflict happens ONLY at the metadata pointer level — and that's atomic (S3 conditional write or a catalog lock).

---

## Real-World Impact

After migrating to Iceberg:

| Scenario | Before (Hive) | After (Iceberg) |
|----------|---------------|-----------------|
| Live ingest + backfill simultaneously | Data loss | Both succeed (serialized) |
| Two CDC merge jobs targeting same table | Corruption | Retry + succeed |
| Analyst running DELETE + ETL running INSERT | Undefined | Isolated snapshots |
| Rollback after bad data discovered | Rebuild from raw (hours) | `ROLLBACK TO SNAPSHOT` (seconds) |

---

## The Retry Pattern We Use

```python
from pyiceberg.exceptions import CommitFailedException

MAX_RETRIES = 3

for attempt in range(MAX_RETRIES):
    try:
        df.writeTo("catalog.curated.invoices") \
          .option("isolation-level", "serializable") \
          .append()
        break
    except CommitFailedException:
        logger.warn(f"Commit conflict, retry {attempt + 1}/{MAX_RETRIES}")
        # Re-read current snapshot, revalidate, retry
        if attempt == MAX_RETRIES - 1:
            raise
```

In practice, conflicts are rare (< 0.1% of commits). When they happen, retry succeeds on first attempt 99% of the time.

---

## The Lesson

In financial systems, "last writer wins" isn't an acceptable concurrency model. It's a data loss model.

ACID on object storage isn't a luxury. It's table stakes for any system where lost records have legal consequences.

---

Have you ever lost data from concurrent writes to the same path? How did you discover it — was it caught immediately, or did it surface weeks later during an audit? 👇

---

#ApacheIceberg #ACID #DataEngineering #ConcurrencyControl #DataLake

---

## 🤖 DALL-E Image Prompt

An illustration showing two glowing arrows (representing two simultaneous jobs) converging on a single crystalline table structure. One arrow succeeds (green glow, check mark) while the other bounces back with a retry symbol (orange, circular arrow). The table structure remains pristine and undamaged. Color palette: deep blue background, green success arrow, orange retry arrow, crystal-clear table in teal/white. Corporate tech style, no text, minimal.

---

## 🎯 Interview Q&A

**Q: How does Iceberg provide ACID transactions on S3?**

A: Iceberg uses optimistic concurrency with atomic metadata commits. Data files get unique UUID names (never overwrite). The "transaction" is just updating a metadata pointer from snapshot N to snapshot N+1. If two writers try to update the same snapshot simultaneously, one succeeds and the other gets a ConflictException and retries (reads new snapshot, revalidates, re-commits). The atomicity guarantee comes from either S3 conditional PUT (new feature) or a catalog-level lock (Glue catalog lock, Hive metastore lock, or REST catalog's compare-and-swap).

**Q: What's the difference between serializable and snapshot isolation in Iceberg?**

A: Serializable: validates that NO conflicting changes happened to rows your transaction depends on. If another writer touched the same partition/files, your commit fails. Snapshot: you read from a consistent snapshot at the start; other writers can commit independently as long as they don't modify the SAME files. Snapshot is more permissive (fewer retries) but allows write skew. For financial data, I use serializable — correctness over throughput.

**Q: How do you handle Iceberg commit conflicts in production?**

A: Retry with exponential backoff (typically 3 attempts max). Conflicts are rare (<0.1% of commits in our workload) because different jobs usually target different partitions. When they occur: re-read the current snapshot, revalidate your changes still apply (no conflicting deletes), and re-commit. If retries exhaust, alert and fail loudly — never silently drop data.

---
