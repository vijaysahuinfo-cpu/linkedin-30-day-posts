# Day 20: The Spark OOM That Only Happened on India — Debugging Data Skew at Scale

---

Job runs fine for 13 countries. Completes in 40 minutes each.

India? OOM kill at 3 hours. Every. Single. Time.

Same code. Same cluster. Same Spark config. Same table structure.

Just... India had 80% of the records.

---

## The Symptoms

```
ERROR SparkException: Job aborted due to stage failure.
  Task 147 in stage 23.0 failed 4 times.
  java.lang.OutOfMemoryError: GC overhead limit exceeded
```

Executor memory: 16GB. Overhead: 4GB. Should be plenty for a 200-partition shuffle.

But one partition had 2.3 billion rows. The other 199 partitions had a few million each.

That one executor was trying to process 80% of India's data by itself while 199 executors sat idle.

---

## Why India Was Different

Our `invoices` table was partitioned by `country_code`. Makes sense — each country has independent tax rules, runs independently.

But India has:
- 1.4 billion population
- Mandatory e-invoicing since 2022 (every B2B transaction gets an IRN)
- GST with 28 states = 28 GSTINs per large company
- Monthly compliance (not quarterly like EU)

Result: India had 680M records per month. Germany had 12M. France had 8M.

When we JOIN `invoices` with `vendors` on `vendor_gstin`:

```python
result = invoices_india.join(vendors, on="vendor_gstin", how="left")
```

One vendor (Reliance, Tata, or similar conglomerate) has 40% of all invoices. Their single GSTIN becomes a "hot key" — all 270M records land on ONE partition during the shuffle.

---

## Diagnosis: How I Found the Skew

### Step 1: Check Partition Sizes

```python
from pyspark.sql import functions as F

# After the problematic join, check partition distribution
invoices_india.groupBy("vendor_gstin") \
    .count() \
    .orderBy(F.desc("count")) \
    .show(20)
```

Output:
```
+---------------+-----------+
|  vendor_gstin |     count |
+---------------+-----------+
| 27AABCR1718E1Z| 273841092 |  ← Reliance: 40% of all records
| 29AAACT2727Q1ZW|  89234561 |  ← Tata group
| 07AAACD4961R1ZJ|  52109834 |  ← ITC Limited
| 33AABCS1429B1ZD|  31205621 |
| ... (rest are < 10M each) |
+---------------+-----------+
```

One key holds 274M records. Default hash partitioning puts all of them on the same executor. 16GB isn't enough.

### Step 2: Spark UI Confirmation

In the Spark UI → Stages → Stage 23:

```
Task Duration Distribution:
  Min:      12 seconds
  Median:   45 seconds
  Max:      KILLED after 180 minutes (Task 147)

Shuffle Read Size:
  Task 147:  47.3 GB  ← this is the problem
  Others:    200 MB - 1.2 GB each
```

One task reading 47GB while others read <1.2GB. Classic skew.

---

## Fix #1: Salting the Hot Key

The cheapest fix for a known hot key — add a random suffix to distribute it across N partitions:

```python
SALT_FACTOR = 20  # Split the hot key across 20 partitions

# Salt the large (invoices) side
invoices_salted = invoices_india.withColumn(
    "join_key",
    F.when(
        F.col("vendor_gstin").isin(HOT_KEYS),  # known skewed keys
        F.concat(F.col("vendor_gstin"), F.lit("_"), (F.rand() * SALT_FACTOR).cast("int"))
    ).otherwise(F.col("vendor_gstin"))
)

# Explode the small (vendors) side to match all salted variants
from pyspark.sql.types import ArrayType, IntegerType

vendors_exploded = vendors.withColumn(
    "salt", F.explode(F.array([F.lit(i) for i in range(SALT_FACTOR)]))
).withColumn(
    "join_key",
    F.when(
        F.col("vendor_gstin").isin(HOT_KEYS),
        F.concat(F.col("vendor_gstin"), F.lit("_"), F.col("salt"))
    ).otherwise(F.col("vendor_gstin"))
)

# Now join on salted key — hot key distributed across 20 tasks
result = invoices_salted.join(vendors_exploded, on="join_key", how="left") \
    .drop("join_key", "salt")
```

Result: the 274M-row partition becomes 20 partitions of ~14M each. Each fits comfortably in 16GB executor memory.

---

## Fix #2: AQE Skew Join (The Better Way)

Salting works but it's verbose and fragile (you need to maintain the HOT_KEYS list). Spark 3.x AQE handles this automatically:

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
```

How it works at runtime:
1. Spark runs the shuffle and measures actual partition sizes
2. Detects that partition 147 is 5x larger than median (skewedPartitionFactor)
3. Automatically splits that partition into sub-partitions
4. Replicates the small side (vendors) to match each sub-partition
5. Joins them in parallel

No code changes. No maintaining hot key lists. Just config.

**Why we still use salting sometimes:** AQE only kicks in AFTER the shuffle. If the shuffle itself causes OOM (writing 47GB shuffle data to disk), AQE doesn't help because it never gets a chance to detect the skew. Salting prevents the oversized shuffle in the first place.

---

## Fix #3: Pre-Aggregation for the Real Win

For our actual use case (calculating VAT liability per vendor), we didn't need 274M individual records in the join output. We needed aggregates:

```python
# Pre-aggregate before join — reduces 274M rows to 1 row per vendor
invoices_agg = invoices_india.groupBy("vendor_gstin", "vat_rate", "period") \
    .agg(
        F.sum("net_amount").alias("total_net"),
        F.sum("vat_amount").alias("total_vat"),
        F.count("*").alias("invoice_count")
    )

# Now the join is tiny — ~50K rows, no skew possible
result = invoices_agg.join(vendors, on="vendor_gstin", how="left")
```

From 680M rows to 50K rows before the join. No skew. No OOM. Completes in 4 minutes instead of dying at 3 hours.

---

## The General Approach to Skew Debugging

```
1. Check if one key dominates → groupBy(key).count().orderBy(desc)
2. Confirm in Spark UI → one task 10-100x slower than others
3. Choose fix based on context:
   - Can you pre-aggregate? → DO THAT FIRST (eliminates the problem entirely)
   - Known hot keys + Spark 2.x? → Salt the join key
   - Unknown/dynamic hot keys + Spark 3.x? → AQE skew join
   - Hot key + large-to-large join? → Salt + broadcast the lookup dimension
4. Validate: post-fix, max task duration should be within 3x of median
```

---

## The Lesson

Data skew isn't a Spark problem. It's a DOMAIN problem.

India's economy is concentrated. A few conglomerates dominate B2B transactions. If your partition key maps to business entities, you WILL have skew in markets with concentration.

The fix isn't always technical (more memory, bigger executors). Sometimes it's architectural: aggregate earlier, partition differently, or accept that some markets need different processing strategies.

---

What's the worst data skew you've encountered? Was it a single key dominating, or something more subtle like a temporal skew (all records from one hour)? 👇

---

#DataEngineering #ApacheSpark #DataSkew #Performance #DistributedSystems

---

## 🤖 DALL-E Image Prompt

A balance scale metaphor where one side holds a massive boulder (representing the skewed partition — 80% of data) and the other side has many small pebbles (representing the normal partitions). The scale is tipping dramatically. A hand is shown breaking the boulder into equal smaller rocks with a chisel (representing the salt/split fix). Colors: deep navy background, amber boulder, teal pebbles, white sparks from the chisel. Corporate tech style, no text, minimal.

---

## 🎯 Interview Q&A

**Q: How do you identify and fix data skew in a Spark job?**

A: Identify: check Spark UI for tasks that are 10-100x slower than the median in the same stage. Confirm by groupBy(join_key).count() to find hot keys. Fix (in order of preference): (1) Pre-aggregate before the join if you don't need row-level detail in the output. (2) Enable AQE skew join in Spark 3.x — automatic, zero code change. (3) Salting — append random suffix to hot keys on the large side, replicate the small side to match all variants. (4) Broadcast join if one side fits in memory. Validate: post-fix max task time should be within 3x of median.

**Q: When would you use salting vs AQE for skew handling?**

A: AQE is preferred (zero code change, handles dynamic hot keys). But AQE only activates AFTER the shuffle completes — if the shuffle itself causes OOM (one partition is 47GB and doesn't fit on disk), AQE never gets a chance. Salting prevents the oversized shuffle partition from forming in the first place. I use salting when: known hot keys cause shuffle-stage OOM, or on Spark 2.x without AQE. I use AQE when: skew is unpredictable, moderate (not OOM-level), or the team doesn't want to maintain hot-key logic.

**Q: Why did only India cause OOM while 13 other countries ran fine?**

A: Data volume asymmetry combined with market concentration. India had 680M records/month (vs 8-12M for EU countries) AND a few conglomerate vendors (Reliance, Tata) held 40% of all invoices. The join on vendor_gstin concentrated 274M records onto one shuffle partition. EU countries have more fragmented vendor distributions — no single entity dominates enough to skew a partition. The architectural lesson: partition strategies designed for EU-scale data don't survive India-scale concentration.

---
