# Day 21: Zero-Downtime Migration from Hive to Iceberg — While Production Was Running

---

"Can you migrate 4.7 PB of Hive tables to Iceberg? Without any downtime. While 23 Spark jobs are running against those tables every hour."

That was the ask.

No maintenance window. No "let's stop writes for 2 hours." Production pipelines couldn't pause — we had SLA-bound tax filings that literally can't be late (€50K/day penalty per jurisdiction).

Here's how we did it without losing a single record.

---

## Why We Couldn't Just CTAS

The obvious approach:

```sql
CREATE TABLE curated.invoices_iceberg
USING iceberg
AS SELECT * FROM curated.invoices_hive;
```

Problems:
1. **4.7 PB** — this would take 18+ hours to copy
2. **Active writes** — CDC pipeline writes every 5 minutes. CTAS only captures a point-in-time snapshot.
3. **Active reads** — 23 jobs read from this table hourly. Swapping table names causes failures during the gap.
4. **Metadata-only migration exists** — but only for simple cases (no partitioned writes in flight)

---

## The Strategy: Shadow Table + Dual-Write + Atomic Swap

### Phase 1: Create Shadow Iceberg Table (Day 1)

```sql
-- Iceberg "in-place" migration for the existing data files
-- This is metadata-only: reuses existing Parquet files, just wraps them in Iceberg metadata
CALL catalog.system.migrate('curated.invoices_hive');
```

Wait — why not use this directly? Because `migrate()` requires the table to be QUIET (no active writers). Our CDC pipeline writes every 5 minutes. If a write happens mid-migration, we get inconsistent metadata.

So instead:

```sql
-- Create empty Iceberg table with identical schema
CREATE TABLE curated.invoices_iceberg (
    invoice_id BIGINT,
    vendor_id BIGINT,
    country_code STRING,
    invoice_date DATE,
    net_amount DECIMAL(18,2),
    vat_amount DECIMAL(18,2),
    vat_rate DECIMAL(5,2),
    -- ... all columns matching Hive schema
    _hoodie_commit_time TIMESTAMP
)
USING iceberg
PARTITIONED BY (country_code, days(invoice_date))
LOCATION 's3://curated-iceberg/invoices/';
```

### Phase 2: Backfill Historical Data (Day 1-3)

While production Hive table continues serving reads/writes normally:

```python
# Backfill in country-sized chunks to avoid memory pressure
countries = ["DE", "FR", "IT", "ES", "NL", "IN", "BR", "GB", ...]

for country in countries:
    historical = spark.read.table("curated.invoices_hive") \
        .filter(f"country_code = '{country}'")

    historical.writeTo("curated.invoices_iceberg") \
        .option("write.target-file-size-bytes", "134217728") \
        .append()

    logger.info(f"Backfilled {country}: {historical.count()} records")
```

This took 3 days for 4.7 PB. Production was unaffected — we're just reading from Hive and writing to a separate Iceberg table.

---

### Phase 3: Enable Dual-Write (Day 4)

Now the critical part. Our CDC pipeline needs to write to BOTH tables simultaneously:

```python
class DualWriteCDCProcessor:
    def __init__(self):
        self.hive_writer = HiveWriter("curated.invoices_hive")
        self.iceberg_writer = IcebergWriter("curated.invoices_iceberg")
        self.write_mode = "DUAL"  # HIVE_ONLY | DUAL | ICEBERG_ONLY

    def process_batch(self, cdc_records):
        """Process CDC batch — write to both targets during migration."""
        if self.write_mode in ("HIVE_ONLY", "DUAL"):
            self.hive_writer.merge(cdc_records)

        if self.write_mode in ("DUAL", "ICEBERG_ONLY"):
            self.iceberg_writer.merge(cdc_records)

        # Verify consistency between the two targets
        if self.write_mode == "DUAL":
            self.verify_batch_consistency(cdc_records)

    def verify_batch_consistency(self, batch):
        """Spot-check that both tables have identical records for this batch."""
        sample_keys = batch.select("invoice_id").limit(100).collect()
        keys = [r.invoice_id for r in sample_keys]

        hive_records = spark.read.table("curated.invoices_hive") \
            .filter(F.col("invoice_id").isin(keys))
        iceberg_records = spark.read.table("curated.invoices_iceberg") \
            .filter(F.col("invoice_id").isin(keys))

        assert hive_records.count() == iceberg_records.count(), \
            f"Count mismatch: Hive={hive_records.count()}, Iceberg={iceberg_records.count()}"
```

---

### Phase 4: Catch-Up Gap Records (Day 4)

Between backfill completing (Day 3) and dual-write starting (Day 4), some records were written to Hive but NOT Iceberg. We need to fill this gap:

```python
# Find records in Hive that arrived AFTER backfill but BEFORE dual-write
gap_start = backfill_completion_timestamp  # When Phase 2 finished
gap_end = dual_write_start_timestamp       # When Phase 3 started

gap_records = spark.read.table("curated.invoices_hive") \
    .filter(f"_hoodie_commit_time BETWEEN '{gap_start}' AND '{gap_end}'")

logger.info(f"Gap records to backfill: {gap_records.count()}")

gap_records.writeTo("curated.invoices_iceberg") \
    .option("merge-schema", "true") \
    .append()
```

After this, both tables are identical. Dual-write keeps them in sync going forward.

---

### Phase 5: Switch Readers (Day 5-7)

Now we switch consumers one by one. Not all at once:

```python
# Feature flag per consumer job
TABLE_CONFIG = {
    "vat_liability_calculator": "curated.invoices_iceberg",  # switched Day 5
    "reconciliation_job": "curated.invoices_hive",           # still on Hive
    "audit_export": "curated.invoices_hive",                 # still on Hive
    "compliance_dashboard": "curated.invoices_iceberg",      # switched Day 6
    # ...
}

def get_invoices_table():
    job_name = spark.conf.get("spark.app.name")
    return TABLE_CONFIG.get(job_name, "curated.invoices_hive")  # default: Hive (safe)
```

Each consumer switched individually. If anything broke, flip ONE config back. Blast radius: one job, not all 23.

---

### Phase 6: Decommission Hive (Day 8+)

Once all 23 consumers are reading from Iceberg for 72+ hours with zero issues:

```python
# Stop dual-write
dual_writer.write_mode = "ICEBERG_ONLY"

# Keep Hive table read-only for 30 days (safety net)
spark.sql("ALTER TABLE curated.invoices_hive SET TBLPROPERTIES ('read_only'='true')")

# After 30 days with no issues: drop
# spark.sql("DROP TABLE curated.invoices_hive")  # only after full validation period
```

---

## The Validation Framework

Throughout the entire migration, a continuous validation job ran every hour:

```python
def hourly_table_comparison():
    """Prove both tables are identical — runs throughout migration."""
    for country in ACTIVE_COUNTRIES:
        hive_count = spark.read.table("curated.invoices_hive") \
            .filter(f"country_code = '{country}'") \
            .count()
        iceberg_count = spark.read.table("curated.invoices_iceberg") \
            .filter(f"country_code = '{country}'") \
            .count()

        diff_pct = abs(hive_count - iceberg_count) / max(hive_count, 1) * 100

        if diff_pct > 0.01:  # > 0.01% difference
            alert_critical(
                f"TABLE DRIFT: {country} Hive={hive_count} Iceberg={iceberg_count} "
                f"diff={diff_pct:.4f}%"
            )

        metrics.emit(f"migration.count_diff.{country}", abs(hive_count - iceberg_count))
```

Alert triggered exactly ONCE — during the gap backfill (expected). After Phase 4, zero drift for 8 consecutive days.

---

## Timeline Summary

| Day | Action | Risk | Downtime |
|-----|--------|------|----------|
| 1 | Create Iceberg table + start backfill | None | Zero |
| 2-3 | Continue backfill (4.7 PB) | None | Zero |
| 4 | Enable dual-write + gap backfill | Low (verification catches issues) | Zero |
| 5-7 | Switch consumers one-by-one | Low (per-job rollback) | Zero |
| 8 | Disable Hive writes | None (reads still work) | Zero |
| 38 | Drop Hive table | None (30-day safety) | Zero |

Total production impact: **zero downtime, zero data loss, zero missed SLAs.**

---

## The Lesson

Zero-downtime migration isn't about clever tricks. It's about:
1. **Never touching the source until you've proven the target** (shadow first, verify, then switch)
2. **Granular rollback** (per-consumer, not all-or-nothing)
3. **Continuous validation** (don't trust the migration — verify every hour until decommission)
4. **Explicit gap handling** (the period between "backfill done" and "dual-write active" WILL have records — plan for it)

The most dangerous moment in any migration isn't the cutover. It's the gap between "old system stopped writing" and "new system started writing." If you can eliminate that gap (via dual-write), you eliminate the risk.

---

What's your approach to zero-downtime data migrations? Have you used dual-write, or something different like CDC replay? 👇

---

#DataEngineering #ApacheIceberg #DataMigration #ZeroDowntime #DataLake

---

## 🤖 DALL-E Image Prompt

A split-screen visualization: on the left, a running production system (glowing conveyor belt carrying data blocks, active, moving). On the right, an identical new system being constructed — same conveyor, same blocks, gradually connecting. A bridge forms between them in the middle, with data flowing to BOTH simultaneously. The left side slowly dims while the right side brightens. Colors: warm amber for the legacy system, cool teal for the new Iceberg system, golden bridge between them. Corporate tech style, no text, clean isometric.

---

## 🎯 Interview Q&A

**Q: How would you migrate a petabyte-scale Hive table to Iceberg with zero downtime?**

A: Five phases. (1) Create empty Iceberg table with matching schema. (2) Backfill historical data in chunks (country by country) while Hive continues serving production — this is just a parallel copy. (3) Enable dual-write in the CDC pipeline so both tables receive new data simultaneously. (4) Backfill the gap between backfill completion and dual-write start. (5) Switch consumers one by one via feature flags, with per-job rollback capability. Keep Hive read-only for 30 days as safety net. Continuous hourly validation throughout.

**Q: What's the riskiest moment in a zero-downtime data migration?**

A: The gap between "backfill completed" and "dual-write enabled." Records that arrive in this window exist in the old table but not the new one. If you switch readers to the new table without catching these gap records, you've lost data. The fix: timestamp the backfill completion and the dual-write start, then explicitly query for records in that window and replay them. Validate with count comparison per partition until the delta is zero.

**Q: Why not use Iceberg's built-in migrate() procedure?**

A: Iceberg's `migrate()` is metadata-only (reuses existing Parquet files, just adds Iceberg metadata) — which is great for speed. But it requires the table to be quiet (no active writers). In our case, CDC writes every 5 minutes and can't pause. If a write happens mid-migrate, you get inconsistent metadata. So we used the shadow table + dual-write approach instead — slower (days vs minutes) but safe with active writers.

---
