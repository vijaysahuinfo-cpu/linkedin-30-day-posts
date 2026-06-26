# Day 23: The Human Elements — When the Lawyer and the Engineer Disagree on Data Retention

---

The most heated meeting I've ever been in wasn't about architecture. It wasn't about scaling. It wasn't about which tool to use.

It was about whether to keep data or delete it.

The lawyer said: "Delete everything after 7 years. GDPR. Legal risk."

The engineer said: "Keep everything forever. Storage is cheap. We might need it."

They were both right. And both wrong.

---

## The Context

European tax data. Invoices, receipts, transaction records for VAT compliance across 12 countries.

The legal requirement: Retain tax records for 7-10 years (varies by country). After that? Legally, you SHOULD delete. Holding data beyond retention creates liability — if breached, you're liable for data you had no reason to keep.

The engineering reality: Our historical data powered:
- Trend analysis dashboards going back 15 years
- ML models trained on 10 years of transaction patterns
- Audit defense — "show me every invoice from this vendor since 2015"
- Backfill capabilities when upstream systems change

Deleting old data doesn't just remove rows. It breaks downstream systems that expect those rows to exist.

---

## The Arguments (Both Valid)

**Legal team:**
- GDPR Article 5(1)(e): "kept no longer than necessary"
- Each record retained beyond need is a liability in a breach
- Regulatory fines up to 4% of global revenue
- "If we can't justify keeping it, we shouldn't have it"

**Engineering team:**
- ML model training requires historical data
- Audit requests can span 10+ years
- Rebuilding downstream aggregates from partial data is months of work
- "You can't un-delete data. Once it's gone, it's gone."

---

## What We Actually Built

The answer wasn't "keep" or "delete." It was "transform."

```
RETENTION POLICY IMPLEMENTATION:

Year 0-7:  FULL RECORDS (raw + curated)
           → All PII, all fields, all granularity
           → Queryable by any authorized user

Year 7-10: PSEUDONYMIZED
           → Replace vendor_name, contact_info, bank_details with hashes
           → Retain: amounts, dates, tax_codes, country, aggregates
           → Only accessible via legal hold request

Year 10+:  AGGREGATED ONLY
           → Monthly summaries by country/tax_type
           → Zero PII, zero individual records
           → Used for trend analysis and ML features
```

---

## The Implementation Details

```python
# Airflow DAG: runs monthly, applies retention policy
def apply_retention_policy(execution_date):
    cutoff_7y = execution_date - relativedelta(years=7)
    cutoff_10y = execution_date - relativedelta(years=10)

    # Phase 1: Pseudonymize records between 7-10 years
    spark.sql(f"""
        UPDATE invoices
        SET vendor_name = sha256(vendor_name),
            contact_email = sha256(contact_email),
            bank_account = sha256(bank_account),
            retention_tier = 'PSEUDONYMIZED'
        WHERE invoice_date < '{cutoff_7y}'
          AND invoice_date >= '{cutoff_10y}'
          AND retention_tier = 'FULL'
    """)

    # Phase 2: Aggregate and purge records older than 10 years
    spark.sql(f"""
        INSERT INTO invoice_aggregates
        SELECT country, tax_type, DATE_TRUNC('month', invoice_date) as month,
               COUNT(*) as record_count,
               SUM(amount) as total_amount,
               AVG(amount) as avg_amount
        FROM invoices
        WHERE invoice_date < '{cutoff_10y}'
          AND retention_tier != 'AGGREGATED'
        GROUP BY country, tax_type, DATE_TRUNC('month', invoice_date)
    """)

    # Phase 3: Delete individual records (only after aggregates confirmed)
    validate_aggregates(cutoff_10y)  # Must pass before deletion
    spark.sql(f"""
        DELETE FROM invoices
        WHERE invoice_date < '{cutoff_10y}'
          AND retention_tier = 'PSEUDONYMIZED'
    """)
```

---

## The Hard Conversations

Building this required conversations nobody in engineering wanted to have:

1. **With ML team**: "Your model trained on 15 years of data? It now trains on 7 years of granular + 8 years of aggregates. Accuracy dropped 0.3%. Acceptable?"

2. **With finance**: "That 12-year audit query you run quarterly? It now hits pseudonymized data after year 7. You'll see amounts and dates but not vendor names. You need a legal hold to de-pseudonymize."

3. **With the CISO**: "We're deleting data we used to keep. This means some backfill scenarios are no longer possible. If a source system changes schema, we can only rebuild the last 7 years."

4. **With legal**: "We can't delete instantaneously. The pipeline runs monthly. There's a 30-day window where data slightly beyond retention exists. Is that acceptable?" (Answer: yes, with documentation.)

---

## Lessons Learned

The biggest realization: **data retention is not an engineering problem with a technical solution. It's a business decision with technical implementation.**

The engineer who says "keep everything" is avoiding hard conversations.
The lawyer who says "delete everything" doesn't understand cascade failures.

The solution lives in the middle — and getting there requires both sides at the table.

---

## What This Taught Me About Being Senior

Junior engineers build pipelines. Senior engineers navigate organizational complexity.

This project required:
- 6 meetings with legal
- 3 design reviews with security
- 2 "what if" workshops with finance
- 1 very uncomfortable conversation about ML model degradation

The code was 200 lines. The alignment took 3 months.

---

As a DE, have you ever had to implement a retention policy that broke existing functionality? How did you handle the stakeholder conversations? 👇

---

#DataRetention #GDPR #DataEngineering #Compliance #DataGovernance

---

## 🤖 DALL-E Image Prompt

A tug-of-war illustration: on one side, a figure in a legal suit pulling a glowing data record toward a shredder; on the other, an engineer pulling it toward a glowing data lake. In the middle, the record splits into three layers: full (bright), pseudonymized (muted), and aggregated (outline only). Navy background, warm gold for legal side, cool blue for engineering side. No text, corporate minimal style.

---

## 🎯 Interview Q&A

**Q: How do you implement data retention policies in a lakehouse without breaking downstream consumers?**

A: Tiered approach. Phase 1: Pseudonymize PII beyond the retention window — hash names, emails, bank details — but keep analytical fields (amounts, dates, categories) intact. This preserves aggregations and trend queries. Phase 2: After a longer period, aggregate individual records into monthly/quarterly summaries and purge the originals. Key safeguard: validate aggregates exist and reconcile totals BEFORE deleting source records. Notify downstream teams in advance with migration timelines so they can adjust queries. Version the retention policy in code alongside the pipeline.

**Q: A legal team asks you to delete all records for a specific customer under GDPR "right to erasure." How do you handle this in a lakehouse with immutable files?**

A: Iceberg/Delta/Hudi support row-level deletes — they write new data files excluding the target rows and update metadata to point to the new files. Old files containing the customer's data become orphaned and are removed during compaction/vacuum. For truly immutable stores (raw zone), maintain a "deletion registry" — a table of customer IDs flagged for erasure. Any query against raw data joins against this registry to exclude flagged records at read time. Then during the next compaction cycle, physically rewrite files without those records. Document the process end-to-end for audit trail.

**Q: How do you balance ML model training needs (wants more historical data) with compliance requirements (wants less data retained)?**

A: Three strategies. First: train models on pseudonymized data — replace PII with hashes before feeding to ML; the model learns patterns from amounts, dates, and categories, not from who the vendor is. Second: use differential privacy or synthetic data generation from historical distributions to create training data that has no real records. Third: feature stores that retain computed features (aggregates, embeddings) without retaining source records. The key principle: separate the analytical value of data from the identity within it. You can often keep the signal and delete the person.

---
