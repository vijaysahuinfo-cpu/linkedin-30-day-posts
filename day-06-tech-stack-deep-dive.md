# Day 6: The Ultimate Tech Stack Deep Dive — Storage, Compute, Orchestration, Query

---

"What's your tech stack?"

I get asked this in every interview. Every coffee chat. Every LinkedIn DM.

So here it is. The full stack powering a tax compliance platform processing 2.4B records/day across 14 countries.

No vendor names hidden. No ambiguity. This is what actually runs in production.

---

## The Stack At a Glance

```
┌─────────────────────────────────────────────────────────────┐
│                    QUERY & SERVING                           │
│  Trino (interactive)  │  Redshift Spectrum  │  Athena (adhoc)│
├─────────────────────────────────────────────────────────────┤
│                    ORCHESTRATION                             │
│  Apache Airflow (MWAA) — 200+ DAGs, country-specific flows  │
├─────────────────────────────────────────────────────────────┤
│                    COMPUTE                                   │
│  Apache Spark on EMR (batch + CDC merge)                    │
│  Apache Flink (streaming path)                              │
├─────────────────────────────────────────────────────────────┤
│                    TABLE FORMAT                              │
│  Apache Iceberg (ACID, schema evolution, time-travel)       │
├─────────────────────────────────────────────────────────────┤
│                    STORAGE                                   │
│  Amazon S3 (three zones: raw, curated, reporting)           │
│  Lifecycle: Standard → IA (30d) → Glacier IR (90d)         │
├─────────────────────────────────────────────────────────────┤
│                    METADATA & GOVERNANCE                     │
│  AWS Glue Catalog  │  Lake Formation  │  Schema Registry    │
├─────────────────────────────────────────────────────────────┤
│                    INGESTION                                 │
│  Debezium + Kafka Connect (CDC)  │  Kafka (event stream)   │
├─────────────────────────────────────────────────────────────┤
│                    MONITORING & QUALITY                      │
│  CloudWatch  │  Deequ  │  Great Expectations  │  PagerDuty  │
└─────────────────────────────────────────────────────────────┘
```

---

## Why Each Choice (Not What — WHY)

### Storage: S3 (Not HDFS, Not Warehouse)

**Why:** Infinite scale, 11 9s durability, pay-per-GB, decoupled from compute. We store 4.2 PB across all zones. At warehouse pricing, that's $25M/year. On S3 with lifecycle policies, it's $890K.

**Real lesson:** We initially had hot/cold in separate buckets. Nightmare to manage. Moved to single bucket with S3 lifecycle rules. Same path, auto-tiered. One less thing to think about.

### Table Format: Apache Iceberg (Not Hive, Not Delta)

**Why:**
- ACID transactions → concurrent Spark jobs writing to same table without corruption
- Time-travel → regulators ask "what did this table look like on March 15?" → one SQL query
- Schema evolution → upstream teams rename columns quarterly, Iceberg handles it by field ID
- Hidden partitioning → users write `WHERE invoice_date = '2024-03-15'` and Iceberg routes to the right files automatically
- Engine-agnostic → Spark writes, Trino reads, Athena queries. Same table, same metadata.

**What we rejected:** Delta Lake (too tied to Databricks ecosystem). Hive (no ACID, schema-on-read nightmares).

### Compute: EMR Spark (Not Glue, Not Serverless)

**Why provisioned EMR over serverless:**
- Our jobs run 14-18 hours/day. Serverless per-DPU-hour pricing would cost 3x more than reserved EMR.
- We need fine-grained Spark tuning: custom memory configs, adaptive query execution tweaks, speculative execution for stragglers.
- Spot instances for 80% of task nodes → 60% cost reduction.

**Cluster strategy:** 3 clusters — one for CDC merge (always-on, 24/7), one for country-specific transforms (8 AM - 10 PM), one for ad-hoc/backfill (on-demand).

### Orchestration: Airflow on MWAA

**Why:** 200+ DAGs. Country-specific scheduling (India files daily, EU monthly, Brazil quarterly). Complex dependencies. Dynamic DAG generation from config. Sensors for upstream data arrival.

**Real lesson:** We use Airflow for orchestration ONLY. No heavy computation in Airflow tasks. Every task is a thin trigger: "submit this Spark job" or "start this EMR step." The compute happens elsewhere.

### Query: Trino + Redshift Spectrum + Athena (Three Engines, One Table)

**Why three?**
- **Trino**: Interactive queries for analysts (sub-5s on curated tables)
- **Redshift Spectrum**: Existing BI tools (Tableau, QuickSight) that speak Redshift JDBC
- **Athena**: Ad-hoc exploration, auditor queries, one-off investigations

All three read from the same Iceberg tables via Glue Catalog. No data duplication. No ETL between query engines.

### Data Quality: Deequ + Great Expectations

**Why both?**
- **Deequ**: Runs inside Spark jobs (same JVM). Checks row-level constraints during ETL. Fast, zero overhead.
- **Great Expectations**: Post-load validation. Human-readable expectations. Auto-generates data docs for auditors.

### CDC Ingestion: Debezium + Kafka

**Why:** Financial source systems (Oracle ERP, SAP) change records in place. We need to capture every INSERT, UPDATE, DELETE as an event. Debezium watches the database transaction log — zero impact on source system performance. Kafka buffers and distributes events to multiple consumers.

---

## The Costs (Real Numbers, Annual)

| Component | Cost/Year | % of Total |
|-----------|-----------|------------|
| S3 Storage (4.2 PB) | $890K | 26% |
| EMR Spark (3 clusters) | $1.4M | 41% |
| Trino cluster | $180K | 5% |
| MWAA (Airflow) | $95K | 3% |
| Kafka (MSK) | $340K | 10% |
| Other (monitoring, networking) | $495K | 15% |
| **TOTAL** | **$3.4M** | 100% |

Previous warehouse-only setup: $5.8M/year. That's a 41% reduction with 10x more capability.

---

## What I'd Change If Starting Today

1. **Flink instead of Spark for CDC merge** — Flink's exactly-once + lower latency is better for continuous CDC
2. **Iceberg REST catalog instead of Glue** — more portable, fewer AWS lock-in assumptions
3. **dbt for transformation layer** — we wrote raw Spark. dbt's lineage and testing would've saved months
4. **OpenMetadata instead of custom lineage** — we built lineage tracking from scratch. Wouldn't do that again.

---

## The Takeaway

A tech stack isn't a list of logos. It's a set of trade-off decisions.

Every tool earned its place by solving a specific problem better than the alternatives. If you can't explain WHY each component is there — and what you rejected — you don't understand your architecture.

---

What's YOUR production data stack? I'm always curious how others solve the same problems differently. Drop your stack below 👇

---

#DataEngineering #TechStack #ApacheSpark #ApacheIceberg #Airflow #DataArchitecture

---

## 🤖 DALL-E Image Prompt

A tall, layered isometric diagram showing a modern data platform stack as distinct horizontal layers stacked vertically (like a building cross-section). Bottom layer: blue storage blocks (S3). Above: purple table format layer (Iceberg). Above: orange compute blocks (Spark, Flink). Above: green orchestration layer (Airflow). Top: teal query engines (Trino, Athena). Each layer has clean icons and connecting arrows between layers. Color palette: distinct color per layer, white background, sleek corporate tech style, minimal, no text.

---

## 🎯 Interview Q&A

**Q: Walk me through your ideal data platform tech stack and justify each choice.**

A: Storage: S3 (infinite scale, 11 9s, cheapest $/GB). Table format: Iceberg (ACID, time-travel, schema evolution, engine-agnostic). Compute: Spark on EMR for batch (tunable, spot-instance friendly), Flink for streaming (exactly-once, low latency). Orchestration: Airflow (DAG-based, sensor support, dynamic generation). Query: Trino for interactive, Athena for ad-hoc. Governance: Glue Catalog + Lake Formation for fine-grained access. Quality: Deequ in-pipeline + Great Expectations post-load. Key principle: decouple every layer so you can swap components without rebuilding.

**Q: Why Iceberg over Delta Lake or Hudi?**

A: Iceberg is truly engine-agnostic (Spark, Trino, Flink, Athena all native support). Delta is optimized for Databricks. Hudi is optimized for Uber's use case (record-level upserts). Iceberg's killer features for compliance: hidden partitioning (users don't need to know partition scheme), time-travel with snapshot isolation (auditors query historical state), and field-ID-based schema evolution (renames don't break anything). Also: Iceberg's metadata format scales to millions of files without listing.

**Q: When would you choose Glue over EMR for ETL?**

A: Glue for: simple transforms, teams without Spark tuning expertise, sporadic workloads (<4 hrs/day). EMR for: long-running jobs (>6 hrs/day — provisioned is cheaper), complex tuning needs (memory configs, AQE, custom shuffle partitions), mixed workloads on same cluster, and when you need SSH access for debugging. Our 14-18 hr/day workload makes EMR 3x cheaper than Glue's per-DPU pricing.

---
