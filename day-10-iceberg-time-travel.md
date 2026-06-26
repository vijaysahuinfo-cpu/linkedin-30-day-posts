# Day 10: Iceberg Time Travel — One SQL Query Saved Us From a ₹2.3 Crore Audit Penalty

---

Thursday, 4:47 PM. Our EU tax compliance officer forwards an email.

"The German tax authority wants to see the exact state of your VAT liability table as it existed on December 31st, 2025. Not today's version. The version from 6 months ago. You have 48 hours."

In a traditional data lake, this request would mean:
- Calling the backup team
- Praying the monthly snapshot wasn't corrupted
- Restoring from S3 Glacier (12+ hour retrieval)
- Hoping the schema matched

With Iceberg? One SQL query. Seven seconds.

---

## The Audit Request

German BZSt (Federal Central Tax Office) conducts random retrospective audits. They pick a date and ask: "Show me your numbers AS OF that date."

Not "show me what you calculate today for that period." Show me what your system ACTUALLY CONTAINED on December 31st.

Why? Because if your current table shows ₹4.2 crore in VAT liability for Q4 2025, but on Dec 31st it showed ₹3.8 crore, they want to know why 40 lakhs appeared after the filing deadline. Was it a correction? Or were you hiding liability?

---

## The Query That Saved Us

```sql
SELECT
    entity_code,
    tax_jurisdiction,
    SUM(vat_liability_amount) as total_liability,
    COUNT(DISTINCT invoice_id) as invoice_count
FROM catalog.curated.eu_vat_liability
FOR TIMESTAMP AS OF '2025-12-31 23:59:59'
WHERE fiscal_quarter = 'Q4-2025'
  AND tax_jurisdiction = 'DE'
GROUP BY entity_code, tax_jurisdiction
```

That `FOR TIMESTAMP AS OF` clause is the entire magic. Iceberg reads the metadata snapshot closest to that timestamp, resolves exactly which data files existed at that point, and returns results as if we'd queried the table on New Year's Eve.

**Execution time: 7.3 seconds.** Not 12 hours of Glacier restore. Seven seconds.

---

## How Time Travel Works Under the Hood

Iceberg maintains a **snapshot log** — every write operation (INSERT, UPDATE, DELETE, MERGE) creates a new snapshot pointing to the set of data files that constitute the table at that moment.

```
Snapshot 1 (Dec 28): files [A, B, C]         → 142,000 invoices
Snapshot 2 (Dec 29): files [A, B, C, D]      → 148,300 invoices (D added)
Snapshot 3 (Dec 30): files [A, B, C, D, E]   → 155,100 invoices (E added)
Snapshot 4 (Dec 31): files [A, B, D, E, F]   → 153,800 invoices (C removed, F added)
Snapshot 5 (Jan 02): files [A, B, D, E, F, G]→ 161,200 invoices (G added)
```

When you query `AS OF Dec 31`, Iceberg:
1. Finds Snapshot 4 (closest ≤ timestamp)
2. Reads manifest listing files [A, B, D, E, F]
3. Applies partition pruning & file-level stats as normal
4. Returns results from ONLY those files

The old data files are never deleted (until you explicitly expire snapshots). They just sit in S3 costing a few dollars per TB per month. The metadata overhead per snapshot? ~2KB.

---

## Our Retention Policy

```python
from pyspark.sql import SparkSession

spark.sql("""
    ALTER TABLE catalog.curated.eu_vat_liability
    SET TBLPROPERTIES (
        'history.expire.max-snapshot-age-ms' = '31536000000',
        'history.expire.min-snapshots-to-keep' = '365'
    )
""")
```

Translation: Keep at least 365 snapshots, and never expire anything less than 12 months old.

Why 12 months? German tax audits have a 10-month lookback window. We added 2 months buffer. Cost of keeping 12 months of snapshots for our 2.3TB table? ₹847/month in S3 storage. Cost of failing an audit? ₹2.3 crore penalty minimum.

---

## The Comparison Query

The auditor also asked: "What changed between Dec 31 and today?"

```sql
SELECT *
FROM catalog.curated.eu_vat_liability
WHERE invoice_id IN (
    SELECT invoice_id FROM catalog.curated.eu_vat_liability
    EXCEPT
    SELECT invoice_id FROM catalog.curated.eu_vat_liability
    FOR TIMESTAMP AS OF '2025-12-31 23:59:59'
)
```

This returned exactly 1,247 invoices that were added after the filing date — all legitimate late-arriving invoices from our B2B partners with documented reasons.

Auditor satisfied. Case closed in 3 hours instead of 3 weeks.

---

## The Takeaway

Time travel isn't a fancy feature you demo once and forget. It's audit infrastructure.

Every finance, healthcare, and compliance-heavy data team should ask: "If a regulator asks for our data as-of 6 months ago, can we produce it in under 60 seconds?"

If the answer is no, you're one audit away from a very expensive problem.

---

Has your team ever been saved (or burned) by the ability — or inability — to reproduce historical data state? I'd love to hear the war story. 👇

---

#ApacheIceberg #DataEngineering #TimeTravel #DataGovernance #Compliance #TaxTech

---

## 🤖 DALL-E Image Prompt

A dramatic timeline visualization showing a data table existing in multiple states across time. A magnifying glass hovers over a specific date point (Dec 31) on the timeline, illuminating the exact table state at that moment while past and future states remain slightly faded. An official-looking audit stamp/seal overlays the corner. Color palette: deep navy timeline, gold magnifying glass highlight, white data blocks, minimal corporate infographic style, no text labels.

---

## 🎯 Interview Q&A

**Q: How does Iceberg time travel work and what are the storage implications?**

A: Iceberg maintains an immutable snapshot log where each write creates a new snapshot referencing a specific set of data files. Time travel queries resolve the snapshot closest to the requested timestamp and read only the files referenced by that snapshot. Storage cost is minimal — old data files aren't duplicated, they're just retained longer. Metadata per snapshot is ~2KB. You control retention via `max-snapshot-age-ms` and `min-snapshots-to-keep` properties, then run `expire_snapshots` to GC files no longer referenced by any live snapshot.

**Q: What's the difference between snapshot-based and timestamp-based time travel?**

A: Timestamp-based (`FOR TIMESTAMP AS OF`) resolves to the latest snapshot whose commit time ≤ the given timestamp — useful for audit queries where you know the business date. Snapshot-based (`FOR VERSION AS OF <snapshot-id>`) targets an exact snapshot by ID — useful for debugging pipeline issues where you know which specific write operation introduced bad data. Both read the same underlying files; the difference is just how you identify which snapshot to target.

**Q: How would you design a retention policy for a compliance-sensitive table?**

A: Start with the regulatory lookback window (GDPR: 6 years for financial records, SOX: 7 years, German tax: 10 months). Add a buffer (2-3 months minimum). Set `min-snapshots-to-keep` to at least one per day for the lookback period. Calculate storage cost: old_data_size × S3_storage_rate × retention_months. Compare against audit failure penalty. In practice, keeping 12 months of snapshots for a multi-TB table costs hundreds of rupees per month — trivial compared to compliance failure costs.

---