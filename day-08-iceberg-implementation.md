# Day 8: Implementing Apache Iceberg — Hidden Partitioning & File Layout Optimization

---

Our analysts kept writing queries like:

```sql
SELECT * FROM invoices WHERE invoice_date = '2024-03-15'
```

In Hive, this scanned ALL 2.3 million files. Because the partition column was `date_str` and they wrote `invoice_date`.

Iceberg's hidden partitioning made this a non-problem. Here's how.

---

## The Problem With Explicit Partitioning

In Hive, you partition explicitly:
```sql
CREATE TABLE invoices (...)
PARTITIONED BY (country STRING, date_str STRING)
```

Users MUST write: `WHERE country = 'IN' AND date_str = '2024-03-15'`

If they write `WHERE invoice_date = '2024-03-15'` (using the actual column, not the partition column) → full table scan. Every. Single. Time.

We had 40 analysts. Not all of them knew the partition scheme. Our S3 bill was crying.

---

## Iceberg's Hidden Partitioning

In Iceberg, you define partition transforms on actual columns:

```sql
CREATE TABLE invoices (
    invoice_id BIGINT,
    invoice_date TIMESTAMP,
    country STRING,
    tax_amount DECIMAL(18,2)
)
USING iceberg
PARTITIONED BY (country, days(invoice_date))
```

Now when an analyst writes:
```sql
WHERE invoice_date = '2024-03-15'
```

Iceberg AUTOMATICALLY applies the `days()` transform, identifies the right partition, and prunes. The user never needs to know the partition scheme exists.

**Result:** Our "accidental full scans" dropped from 15/week to zero.

---

## File Layout Optimization

Partitioning is half the battle. File layout within partitions matters just as much.

### The Problem: Unsorted Data = More Files Scanned

Iceberg metadata stores min/max statistics per column per file. If your data is randomly distributed across files, min/max ranges overlap completely → no pruning benefit.

```
File 1: invoice_ids [100, 5000, 82000, 3] → min=3, max=82000
File 2: invoice_ids [200, 4999, 81000, 7] → min=7, max=81000

Query: WHERE invoice_id = 500
Both files have min < 500 < max → BOTH scanned.
```

### The Fix: Sort Within Partitions

```python
df.sortWithinPartitions("entity_code", "invoice_date") \
  .writeTo("catalog.curated.invoices") \
  .using("iceberg") \
  .overwritePartitions()
```

After sorting:
```
File 1: invoice_ids [1, 2, 3, ..., 50000] → min=1, max=50000
File 2: invoice_ids [50001, 50002, ..., 100000] → min=50001, max=100000

Query: WHERE invoice_id = 500
Only File 1 has min < 500 < max → ONLY File 1 scanned.
```

**Result:** 67% reduction in files scanned per query. Average query time: 8.2s → 2.7s.

---

## Target File Size

Iceberg's default target file size is 512MB. We tuned it:

| Use Case | Target Size | Why |
|----------|-------------|-----|
| Frequently queried (curated) | 256MB | Smaller = more parallelism for Trino interactive queries |
| Archive (raw zone) | 1GB | Larger = fewer files = cheaper S3 LIST |
| CDC merge tables | 128MB | Frequent updates need smaller files for efficient rewrites |

```python
spark.conf.set("spark.sql.iceberg.target-file-size-bytes", 268435456)  # 256MB
```

---

## The Takeaway

Hidden partitioning means your users don't need to be partition experts to write efficient queries.

But partitioning alone isn't enough. Sort your data within partitions by the columns people actually filter on — it turns Iceberg's min/max statistics from useless (overlapping ranges) to surgical (precise file pruning).

---

What columns do you sort by in your Iceberg tables? I'm curious how others think about sort order — it's surprisingly debatable. 👇

---

#ApacheIceberg #DataEngineering #QueryOptimization #DataLake #Spark

---

## 🤖 DALL-E Image Prompt

A technical illustration showing two contrasting data file layouts side by side. Left: chaotic randomly colored data blocks with overlapping arrows (representing full scans). Right: neatly sorted, color-gradient data blocks with a precise single arrow hitting exactly one block (representing efficient pruning). A magnifying glass icon hovers over the sorted side. Color palette: messy reds/oranges on left, clean blues/teals on right, white background, minimal corporate style, no text.

---

## 🎯 Interview Q&A

**Q: What is hidden partitioning in Iceberg?**

A: Hidden partitioning lets you define partition transforms (days, months, hours, bucket, truncate) on actual data columns. Users query the real column (WHERE invoice_date = 'X') and Iceberg automatically applies the partition transform during planning. Unlike Hive where users must know AND use the exact partition column name, Iceberg decouples the physical layout from the query syntax. Bonus: you can evolve partition schemes (switch from daily to monthly) without rewriting data.

**Q: How does Iceberg use file-level statistics for query optimization?**

A: Every Iceberg data file has metadata recording min/max values, null count, and row count per column. During query planning, Iceberg reads only the manifest files (tiny, cached) and uses these stats to eliminate files that can't contain matching rows. If you sort data within partitions by the filtered column, min/max ranges become non-overlapping → pruning goes from 0% to 90%+. This is why sorted writes are critical for read performance.

**Q: How do you choose target file size in Iceberg?**

A: Trade-off between parallelism and overhead. Smaller files (128-256MB): better for interactive queries (more Trino splits = more parallelism) and tables with frequent updates (less data rewritten per compaction). Larger files (512MB-1GB): better for full-scan batch jobs (fewer files = less metadata overhead, fewer S3 GETs). I typically use 256MB for hot curated tables and 1GB for cold archive tables.

---
