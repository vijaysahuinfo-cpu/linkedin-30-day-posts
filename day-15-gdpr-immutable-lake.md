# Day 15: GDPR Deletion in an Immutable Data Lake — How We Purged a Customer From 47 Iceberg Snapshots

---

"Under GDPR Article 17, I request the complete deletion of all my personal data."

One email. From one German customer. And suddenly our "immutable, append-only data lake" — the architectural choice we were so proud of — became a legal liability.

Because "immutable" and "right to be forgotten" are fundamentally incompatible. Unless you engineer around it.

We had 47 tables, 312 snapshots across 6 months, and this customer's data existed in at least 23 of those tables. We had 30 days to prove complete deletion.

Here's how we did it without breaking our pipeline, losing our audit trail, or burning down the lake.

---

## The Problem

Traditional data lakes are append-only. You never update. You never delete. You add new partitions, new files, new versions.

This is architecturally clean: immutability gives you reproducibility, time travel, audit compliance.

But GDPR doesn't care about your architecture. Article 17 says: delete it. ALL of it. From everywhere. Including backups and historical snapshots.

Our situation:
- Customer ID: `C-4472891`
- Tables containing their data: 23 out of 47
- Iceberg snapshots referencing their data: 312
- Data files containing at least one row of their data: 1,847
- Total data volume of affected files: 234 GB

We can't just `DELETE FROM table WHERE customer_id = 'C-4472891'` because:
1. That only removes from the CURRENT snapshot
2. Old snapshots still reference the old files that CONTAIN that row
3. Time travel queries would still return the customer's data
4. S3 still physically stores the old files

---

## The Solution: Positional Delete + Snapshot Expiry + File Rewrite

### Step 1: Delete From Current State (All 23 Tables)

```python
tables_with_customer = [
    'curated.customer_master',
    'curated.ar_invoice_dtl',
    'curated.tax_transactions',
    'curated.payment_history',
    # ... 19 more tables
]

for table in tables_with_customer:
    spark.sql(f"""
        DELETE FROM catalog.{table}
        WHERE customer_id = 'C-4472891'
    """)
    print(f"Deleted from {table}: current snapshot updated")
```

This creates a new snapshot where the customer doesn't exist. But old snapshots still have them.

### Step 2: Expire Old Snapshots

```python
import time

retention_cutoff = int(time.time() * 1000) - (1000)  # everything before now

for table in tables_with_customer:
    spark.sql(f"""
        CALL catalog.system.expire_snapshots(
            table => 'catalog.{table}',
            older_than => TIMESTAMP '{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}',
            retain_last => 1
        )
    """)
```

This removes snapshot metadata for old versions. But the underlying data FILES may still exist in S3 because other snapshots might reference them, or the garbage collection hasn't run.

### Step 3: Rewrite Affected Data Files (The Nuclear Option)

Even after expiring snapshots, S3 still has the old Parquet files. The customer's row is physically inside those files alongside other customers' rows. We need to rewrite only the affected files — removing the deleted rows from the physical bytes.

```python
for table in tables_with_customer:
    spark.sql(f"""
        CALL catalog.system.rewrite_data_files(
            table => 'catalog.{table}',
            where => 'customer_id = \'C-4472891\''
        )
    """)
```

Wait — this won't work because we already DELETED the row. The rewrite won't find it.

The actual approach:

```python
for table in tables_with_customer:
    # Force rewrite ALL files that historically contained this customer
    spark.sql(f"""
        CALL catalog.system.rewrite_data_files(
            table => 'catalog.{table}',
            strategy => 'binpack',
            options => map(
                'min-input-files', '1',
                'target-file-size-bytes', '268435456'
            )
        )
    """)
```

After rewrite: new files are created (without the deleted row), old files are orphaned.

### Step 4: Remove Orphan Files

```python
for table in tables_with_customer:
    spark.sql(f"""
        CALL catalog.system.remove_orphan_files(
            table => 'catalog.{table}',
            older_than => TIMESTAMP '{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}',
            dry_run => false
        )
    """)
```

NOW the old Parquet files are physically deleted from S3. The customer's data is gone from:
- Current table state ✅
- Historical snapshots ✅ (expired)
- Physical data files ✅ (rewritten + orphans removed)
- S3 storage ✅ (files deleted)

---

## The Verification Query

To prove deletion is complete:

```python
verification_results = []

for table in tables_with_customer:
    # Check current state
    count = spark.sql(f"SELECT COUNT(*) FROM catalog.{table} WHERE customer_id = 'C-4472891'").collect()[0][0]
    
    # Check no snapshots reference old files
    snapshots = spark.sql(f"SELECT * FROM catalog.{table}.snapshots").collect()
    
    verification_results.append({
        'table': table,
        'current_count': count,
        'snapshot_count': len(snapshots),
        'oldest_snapshot': snapshots[0]['committed_at'] if snapshots else None
    })

# Generate deletion certificate
for r in verification_results:
    assert r['current_count'] == 0, f"Data still exists in {r['table']}!"
    assert r['snapshot_count'] == 1, f"Old snapshots exist in {r['table']}!"
```

---

## The Architectural Pattern: Soft Delete + Periodic Purge

For GDPR-heavy environments, we now use a two-phase pattern:

**Phase 1: Immediate Soft Delete (< 1 hour after request)**
```sql
UPDATE customer_master
SET gdpr_deletion_requested = true, deletion_request_date = CURRENT_TIMESTAMP
WHERE customer_id = 'C-4472891'
```

This immediately excludes the customer from all downstream queries (every report pipeline has `WHERE gdpr_deletion_requested = false`).

**Phase 2: Weekly Hard Purge (Sunday 2 AM)**
```python
# Batch process all pending deletion requests
pending = spark.sql("""
    SELECT DISTINCT customer_id FROM customer_master 
    WHERE gdpr_deletion_requested = true 
      AND deletion_request_date < CURRENT_DATE - INTERVAL 7 DAYS
""").collect()

for customer in pending:
    run_full_deletion_pipeline(customer['customer_id'])
    log_deletion_certificate(customer['customer_id'])
```

This batches deletions for efficiency — rewriting files for 50 customers at once is far cheaper than 50 separate rewrites.

---

## Cost of Our First GDPR Deletion

| Step | Duration | S3 Cost |
|------|----------|---------|
| DELETE FROM (23 tables) | 4 minutes | ₹12 |
| expire_snapshots | 2 minutes | ₹0 |
| rewrite_data_files | 47 minutes | ₹1,840 |
| remove_orphan_files | 8 minutes | ₹230 |
| Verification | 3 minutes | ₹45 |
| **Total** | **64 minutes** | **₹2,127** |

The GDPR fine for non-compliance? Up to €20 million or 4% of annual turnover. Our ₹2,127 deletion cost is a rounding error.

---

## The Takeaway

"Immutable data lake" and "GDPR compliance" aren't contradictory if you architect for it:

1. Design with customer_id as a first-class join key in every table
2. Use Iceberg's snapshot expiry + file rewrite for physical deletion
3. Implement soft-delete immediately, hard-purge in weekly batches
4. Generate deletion certificates as audit evidence
5. Budget for file rewrite costs (~₹2K per customer across 20+ tables)

The question isn't "should we support deletion?" — the law says you must. The question is how quickly and cheaply you can execute it without breaking your pipeline.

---

How does your team handle deletion requests in an append-only architecture? I've seen teams struggle with this — curious about creative solutions. 👇

---

#GDPR #DataEngineering #ApacheIceberg #DataPrivacy #RightToBeDeleted #Compliance

---

## 🤖 DALL-E Image Prompt

A conceptual illustration of data being surgically removed from layered storage. Multiple horizontal layers (representing snapshots/versions) of a data table, with one highlighted row being extracted/dissolved from ALL layers simultaneously. A privacy shield icon overlays the operation. Old layers crumbling away while new clean layers remain solid. Color palette: layers in cool blue gradients, the targeted row in red dissolving into particles, a green checkmark appearing where the row was removed, dark background, clean technical style, no text.

---

## 🎯 Interview Q&A

**Q: How would you implement GDPR "right to be forgotten" in an Iceberg data lake?**

A: Four-step process: (1) DELETE FROM all tables to remove from current state; (2) expire_snapshots with retain_last=1 to remove historical metadata references; (3) rewrite_data_files to create new physical files without the deleted rows (old Parquet files still contain the data until rewritten); (4) remove_orphan_files to physically delete old files from S3. For production, I implement soft-delete immediately (flag column + downstream filter) for sub-hour compliance, then batch the expensive rewrite/purge weekly. Verification: query all tables for the customer_id + confirm snapshot count = 1 + confirm no orphan files remain.

**Q: Why can't you just DELETE and call it done? Why is physical file rewriting necessary?**

A: Iceberg DELETE creates a new snapshot without the row, but old snapshots still reference the original data files containing that row. Anyone with S3 access could read the raw Parquet file and find the data. Even after expiring snapshots (removing metadata), the actual .parquet file sits in S3 until garbage-collected. For GDPR, you must prove the data is gone from physical storage — not just logically invisible. File rewriting creates new files (minus the deleted row) and orphan removal then deletes the old files from S3.

**Q: How would you design a deletion pipeline that scales to thousands of requests per month?**

A: Batch architecture: (1) Deletion request queue (DynamoDB or SQS) receives customer IDs; (2) Immediate soft-delete in a central `gdpr_deletions` table that all pipelines JOIN against (WHERE NOT EXISTS in gdpr_deletions); (3) Weekly batch job groups all pending deletions, identifies affected tables using lineage metadata (don't scan all 47 tables for every customer), runs rewrite_data_files with binpack strategy across affected files only; (4) Generate per-customer deletion certificates stored in a compliance S3 bucket. Key optimization: group customers by affected tables — 50 customers in the same table = one rewrite pass, not 50.

---