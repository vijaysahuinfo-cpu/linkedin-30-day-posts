# Day 3: Stream vs. Batch — Why "Just Make It Real-Time" Almost Got Us Fined

---

"Just make it real-time."

— said the product manager who didn't know that streaming a single incorrect tax record could trigger a ₹2 Crore penalty.

Here's why batch isn't dead, and why streaming isn't always the answer.

---

## The Story

We tried going full streaming first. The architecture looked beautiful on the whiteboard:

Kafka → Spark Structured Streaming → Iceberg → Dashboard

Leadership loved it. "Real-time tax visibility!" Slides were made. VPs nodded approvingly.

Then reality hit.

An upstream ERP team deployed a schema change on a Tuesday afternoon. They renamed `tax_amount` to `tax_amt`. No notification. No Slack message. Nothing.

Our streaming job didn't crash — that would've been easy to catch. Instead, it mapped the missing column to NULL. And happily wrote 140,000 invoice records with NULL tax amounts into our curated Iceberg table.

For 6 hours.

By the time our alerting caught it (checking for NULL rates in a downstream aggregate), we had 140K bad records in an append-only, immutable, ACID-compliant table.

Rolling back those records without breaking the Iceberg snapshot chain? That was a 3 AM conversation I never want to have again.

---

## What We Built Instead

We call it the "Trust Layer" pattern. Not Lambda architecture — simpler.

```
┌─────────────────────────────────────────────────────────┐
│  SPEED LAYER (Streaming)                                │
│  Kafka → Flink → S3 Landing Zone (raw, UNVALIDATED)    │
│  → Operational dashboards (clearly labeled PROVISIONAL) │
│  Purpose: "What's happening right now?" (directional)   │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│  TRUTH LAYER (Micro-Batch, hourly)                      │
│  S3 Raw → Spark (schema validation + reconciliation)    │
│  → Iceberg Curated (ACID, schema-enforced, tested)      │
│  → Tax filings, Audit exports, Regulatory reports       │
│  Purpose: "What actually happened?" (legally binding)   │
└─────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────┐
│  RECONCILIATION (every hour)                            │
│  Compare streaming counts vs batch counts               │
│  If delta > 0.01% → PagerDuty alert → human review     │
└─────────────────────────────────────────────────────────┘
```

---

## The Key Design Decisions

**1. Streaming feeds PROVISIONAL dashboards only**

Every real-time dashboard has a small disclaimer: "Provisional data. Unaudited. Do not use for regulatory reporting."

Sounds small. Saved us twice. When audit asked about a number, we pointed them to the Truth Layer.

**2. The Truth Layer has validation gates**

Before any record lands in the curated Iceberg table:
- Schema contract check (expected columns, types, non-null constraints)
- Business rule validation (tax_amount must be > 0, currency must be ISO 4217)
- Cross-reference check (entity_id must exist in dim_entity)

If ANY check fails → record goes to dead letter queue, not curated zone.

**3. Reconciliation catches drift**

Every hour, an Airflow DAG compares:
- Streaming record count vs. Batch record count
- If they diverge by more than 0.01% → alert fires
- This caught the schema rename issue within 1 hour (not 6) in our new system

---

## What I Learned

The hardest conversation in data engineering isn't technical. It's telling your product manager:

"Real-time and correct are competing objectives in regulated domains."

You can have both — but not from the same pipeline. Build two paths. Label them honestly. Let the batch layer be the legal source of truth.

---

## The Real Numbers

| Metric | Full Streaming (old) | Hybrid (new) |
|--------|---------------------|--------------|
| Bad record incidents/quarter | 7 | 0 |
| Time to detect quality issue | 6 hours | 47 minutes |
| Dashboard freshness | 30 seconds | 30 seconds (provisional) |
| Filing accuracy | 99.2% | 99.99% |
| Engineer sleep quality | Terrible | Excellent |

---

How do you handle the pressure for "real-time everything" when your domain demands data validation gates?

Do you push back, or build hybrid? Curious to hear how others navigate this. 👇

---

#StreamProcessing #DataEngineering #ApacheKafka #Fintech #BatchVsStreaming

---

## 🤖 DALL-E Image Prompt

A modern isometric illustration showing two parallel data flow paths. Top path: fast glowing neon green arrows flowing through a Kafka icon landing in a dashboard with a caution symbol. Bottom path: steady solid blue arrows flowing through validation checkpoints (shield icons) into a secure vault. Both paths originate from the same source database on the left. Navy blue background section for batch, lighter section for streaming, neon accents, clean white background. Corporate tech style, no text.

---

## 🎯 Interview Q&A

**Q: When would you choose streaming over batch processing?**

A: Streaming for: fraud detection (seconds matter), operational dashboards (directional awareness), event-driven triggers (send alert when threshold crossed). Batch for: financial reporting (accuracy > speed), ML training (full dataset needed), regulatory filings (must be validated before submission). In regulated domains, I often build both — streaming for awareness, batch for truth.

**Q: How do you ensure exactly-once processing in a streaming pipeline?**

A: Three levels: (1) Source: Kafka consumer with committed offsets — only advance offset after successful processing, (2) Processing: Idempotent writes using business keys (upsert/merge instead of append), (3) Sink: Transactional writes — Iceberg's ACID commits mean partial writes get rolled back atomically. Plus checkpointing in Spark Structured Streaming to recover from failures without reprocessing.

**Q: What's a dead letter queue and when would you use one?**

A: A DLQ is where records go when they fail validation or processing — instead of crashing the whole pipeline or silently dropping data. I use them for: malformed records (schema violations), business rule failures (negative amounts, invalid currencies), and transient errors after max retries. Key: every DLQ record gets metadata (why it failed, when, which validation rule). A separate process reviews DLQ daily — some get fixed and replayed, some get flagged as source system bugs.

---
