# Day 18: How We Cut Our EMR Bill by 40% — Spot Instances + Adaptive Query Execution

---

$47,000/month. That was our EMR bill.

For a tax data warehouse processing ~2.4 billion records daily across 14 countries.

Six months later? $28,200/month. Same data. Same SLAs. Same output quality.

No magic. Just understanding WHERE the money was actually going and WHY.

---

## Where Was the Money Going?

I pulled our Cost Explorer breakdown and found the classic pattern:

```
EMR Instance Hours:     62% ($29,140)
  - Primary nodes:      $4,200 (always running, fine)
  - Core nodes:         $18,400 (over-provisioned "just in case")
  - Task nodes:         $6,540 (on-demand, scaling too aggressively)

S3 API calls:          18% ($8,460)
  - Small file reads:   $5,200 (millions of tiny Parquet files)
  - Listings:           $3,260 (Hive metastore partition discovery)

Data Transfer:         11% ($5,170)
EBS Volumes:            9% ($4,230)
```

The top two problems:
1. Core nodes provisioned for PEAK, running 24/7 at 30% average utilization
2. Millions of small files causing excessive S3 API costs and slow queries

---

## Fix #1: Spot Instances for Task Nodes (Savings: ~$12,000/month)

Our workload was batch ETL. Jobs ran 6 AM - 2 PM and 6 PM - 10 PM. Between those windows? Clusters sitting 80% idle.

**Before:**
```json
{
  "InstanceFleet": {
    "Name": "TaskNodes",
    "TargetOnDemandCapacity": 20,
    "InstanceTypeConfigs": [
      {"InstanceType": "r5.2xlarge"}
    ]
  }
}
```

**After:**
```json
{
  "InstanceFleet": {
    "Name": "TaskNodes",
    "TargetOnDemandCapacity": 4,
    "TargetSpotCapacity": 16,
    "InstanceTypeConfigs": [
      {"InstanceType": "r5.2xlarge", "BidPriceAsPercentageOfOnDemandPrice": 60},
      {"InstanceType": "r5.4xlarge", "BidPriceAsPercentageOfOnDemandPrice": 55},
      {"InstanceType": "r5a.2xlarge", "BidPriceAsPercentageOfOnDemandPrice": 60},
      {"InstanceType": "m5.4xlarge", "BidPriceAsPercentageOfOnDemandPrice": 55}
    ],
    "LaunchSpecifications": {
      "SpotSpecification": {
        "TimeoutDurationMinutes": 10,
        "TimeoutAction": "SWITCH_TO_ON_DEMAND",
        "AllocationStrategy": "capacity-optimized"
      }
    }
  }
}
```

Key decisions:
- **4 on-demand as baseline** — always available, handles Spot interruptions gracefully
- **Multiple instance types** — wider pool means fewer interruptions (capacity-optimized strategy picks the least likely to be reclaimed)
- **Timeout fallback** — if Spot unavailable for 10 min, switch to on-demand temporarily rather than failing the job
- **Graceful decommission** — EMR's managed scaling drains tasks from interrupted nodes before termination

**Spot interruption rate in practice:** 3-5% of task nodes per week. With speculative execution enabled, job completion time wasn't impacted at all.

---

## Fix #2: Adaptive Query Execution (Savings: ~$4,800/month)

Our Spark jobs were configured with static shuffle partitions. The default? 200.

Problem: some stages processed 500M records (needed 2000 partitions), others processed 10K records (200 partitions = 199 empty tasks wasting scheduler time and memory).

**Before:**
```python
spark.conf.set("spark.sql.shuffle.partitions", "500")  # "big enough for everything"
```

**After (Spark 3.x AQE):**
```python
# Enable Adaptive Query Execution
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64MB")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
```

What AQE does at runtime:
1. **Auto-coalesce** — after a shuffle, if partitions are tiny, merges them. 200 partitions with 1KB each → 3 partitions with 67KB each.
2. **Auto-split** — if one partition is 10x larger than average (skew), splits it into sub-partitions and processes in parallel.
3. **Dynamic join strategy** — if one side of a join turns out small at runtime (even though the optimizer estimated it as large), switches to broadcast join.

**Result:** Jobs that took 45 minutes dropped to 28 minutes. Same cluster size, same data, fewer wasted resources = we could downsize core nodes by 4 instances.

---

## Fix #3: Small File Compaction (Savings: ~$2,500/month)

Our CDC pipeline wrote one Parquet file per micro-batch (every 5 minutes). After a week:

```
s3://curated/invoices/country=DE/date=2025-03-15/
  part-00000-abc.parquet  (2.1 MB)
  part-00001-def.parquet  (1.8 MB)
  part-00002-ghi.parquet  (0.3 MB)
  ... (287 more files averaging 1.5 MB each)
```

Reading this partition meant 290 S3 GET requests × $0.0004 each. Multiply by 14 countries × 365 days × multiple queries per day = $5,200/month just in S3 API calls.

**The fix:** Iceberg's built-in compaction:

```python
from pyspark.sql import SparkSession

spark.sql("""
    CALL catalog.system.rewrite_data_files(
        table => 'curated.invoices',
        strategy => 'binpack',
        options => map(
            'target-file-size-bytes', '134217728',  -- 128 MB target
            'min-file-size-bytes', '104857600',     -- 100 MB minimum
            'max-file-size-bytes', '167772160'      -- 160 MB maximum
        )
    )
""")
```

After compaction: 290 files → 4 files per partition. API costs dropped 98% for that data.

We run compaction as a nightly Airflow task on partitions older than 24 hours (don't compact actively-written partitions).

---

## The Combined Result

| Cost Category | Before | After | Savings |
|---------------|--------|-------|---------|
| Core nodes (right-sized) | $18,400 | $14,200 | $4,200 |
| Task nodes (Spot) | $6,540 | $2,100 | $4,440 |
| S3 API (compaction) | $5,200 | $720 | $4,480 |
| Faster jobs = shorter cluster hours | — | — | $5,680 |
| **Total** | **$47,000** | **$28,200** | **$18,800 (40%)** |

---

## What I'd Do Differently Today

If starting fresh, I'd evaluate:
- **Graviton instances** (r6g/m6g) — 20% cheaper, same performance for Spark workloads
- **EMR on EKS** — finer-grained scaling, no paying for idle primary nodes
- **Serverless** — for the smaller, bursty jobs that don't justify a persistent cluster

But the 80/20 was clear: Spot + AQE + compaction got 40% savings with minimal architectural change. No migration, no re-platforming. Just tuning what we already had.

---

## The Lesson

Cost optimization in data engineering isn't about switching cloud providers or going serverless. It's about understanding your ACTUAL workload pattern and eliminating the gap between what you're paying for and what you're using.

Pull up your Cost Explorer. Filter by service. I guarantee there's a 20-40% reduction hiding in plain sight.

---

What's the biggest cost optimization win you've achieved? Was it architectural (re-platforming) or operational (tuning what existed)? 👇

---

#DataEngineering #CostOptimization #AWS #EMR #SparkPerformance

---

## 🤖 DALL-E Image Prompt

A before/after comparison showing a large stack of gold coins (representing cloud costs) on the left, and the same stack reduced by 40% on the right, with three arrows pointing down labeled with small icons: a spot/auction symbol, a gear/tune symbol, and a compress/compact symbol. Clean corporate illustration, navy blue background, gold coins, green savings arrows. Minimal, no text, LinkedIn-appropriate.

---

## 🎯 Interview Q&A

**Q: How would you approach cost optimization for a Spark-on-EMR workload?**

A: I start with Cost Explorer to identify WHERE money is going — usually it's over-provisioned nodes, on-demand pricing for interruptible workloads, and S3 API costs from small files. My three quick wins: (1) Spot instances for task nodes with diverse instance types and on-demand fallback, (2) Adaptive Query Execution to eliminate wasted partitions and handle skew, (3) file compaction to reduce S3 API calls. These typically yield 30-40% savings without re-architecting anything.

**Q: How do you handle Spot interruptions in production EMR jobs?**

A: Four mechanisms. First, keep a baseline of on-demand core nodes (enough to complete the job slowly if all Spot is lost). Second, use multiple instance types in the fleet (4+ types) with capacity-optimized allocation — reduces interruption probability significantly. Third, enable Spark speculative execution so if a task on an interrupted node stalls, another node picks it up. Fourth, set a timeout fallback that switches to on-demand if Spot capacity is unavailable for N minutes.

**Q: What's Adaptive Query Execution and when does it help most?**

A: AQE optimizes Spark queries at RUNTIME based on actual data statistics, not just optimizer estimates. Three key features: auto-coalesce (merges tiny post-shuffle partitions), skew join handling (splits oversized partitions), and dynamic join strategy switching (broadcast when one side is small). It helps most with heterogeneous workloads where different stages process wildly different data volumes — you no longer need to guess static partition counts. In our case, it reduced average job time by 38%.

---
