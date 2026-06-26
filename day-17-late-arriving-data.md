# Day 17: The Invoice That Arrived 3 Weeks Late — Handling Late-Arriving Data in Tax Pipelines

---

March 31st. Quarter closed. Books sealed. Tax filing submitted.

April 21st. An invoice dated March 15th shows up in the source system.

€340K of VAT we didn't report. The filing is already with the authority.

Now what?

---

## Why Late-Arriving Data Happens

In tax systems, "late" doesn't mean your pipeline is slow. It means the BUSINESS PROCESS is slow:

- A vendor sends an invoice 3 weeks after delivering goods (legal in most EU countries — up to 15 days, often violated)
- An ERP system syncs invoices from a subsidiary with a 2-week lag due to manual approval workflows
- A credit note issued on March 28th doesn't hit the AP system until April 5th because finance was on holiday
- Inter-company transactions get booked after the period closes because transfer pricing reviews take time

You can't control when upstream systems produce records. You CAN control how your pipeline handles them.

---

## The Naive Approach (What We Had Initially)

```python
# THE BROKEN APPROACH
def calculate_vat_liability(period: str):
    """Run on the 5th of the following month."""
    invoices = spark.read.table("curated.invoices") \
        .filter(f"invoice_date BETWEEN '{period_start}' AND '{period_end}'")

    liability = invoices.groupBy("country", "vat_rate") \
        .agg(sum("vat_amount").alias("total_vat"))

    liability.write.mode("overwrite").saveAsTable(f"reporting.vat_liability_{period}")
```

Problem: This runs ONCE. If an invoice arrives after this job runs, it's invisible until someone manually notices during the next quarter's reconciliation. By then, you've filed an incorrect return.

---

## The Solution: Incremental Catch-Up + Amendment Detection

### Layer 1: CDC Watermarks, Not Invoice Dates

```python
def process_invoices_incremental():
    """Runs every hour. Processes ALL new records regardless of their business date."""
    last_processed = get_watermark("invoices_cdc")

    new_records = spark.read.table("raw.invoices_cdc") \
        .filter(f"_hoodie_commit_time > '{last_processed}'")

    # Key insight: a record committed TODAY might have invoice_date = 3 weeks ago
    # We process it NOW and attribute it to the CORRECT period

    for record in new_records.collect():
        target_period = derive_period(record.invoice_date)  # March, not April
        upsert_to_curated(record, target_period)

    update_watermark("invoices_cdc", new_records.max("_hoodie_commit_time"))
```

The trick: process based on ARRIVAL TIME (when CDC captured it), but attribute based on BUSINESS TIME (invoice date). These are two different clocks and you need both.

---

### Layer 2: Period State Machine

Every reporting period has a lifecycle:

```
OPEN → PRELIMINARY → FILED → AMENDED → FINAL
```

```python
PERIOD_STATES = {
    "OPEN": "Accepting new records, liability being calculated",
    "PRELIMINARY": "Filing deadline approaching, draft report generated",
    "FILED": "Submitted to authority, any new records trigger amendment",
    "AMENDED": "Amendment filed, re-opened window",
    "FINAL": "Statute of limitations passed, no changes possible"
}

def handle_late_record(record, target_period):
    period_state = get_period_state(target_period)

    if period_state == "OPEN":
        # Normal processing — just include it
        upsert_to_curated(record)

    elif period_state in ("PRELIMINARY", "FILED"):
        # Late arrival! Record it, flag for amendment
        upsert_to_curated(record)
        create_amendment_flag(
            period=target_period,
            record_id=record.invoice_id,
            impact=record.vat_amount,
            reason="LATE_ARRIVAL"
        )
        notify_tax_team(
            f"Late invoice {record.invoice_id} ({record.vat_amount} EUR) "
            f"affects already-filed period {target_period}"
        )

    elif period_state == "FINAL":
        # Can't amend — log as known discrepancy
        log_discrepancy(record, target_period, "PERIOD_CLOSED_FINAL")
```

---

### Layer 3: Materiality Threshold + Batched Amendments

You don't file an amendment for every late invoice. That would bankrupt your compliance team with paperwork.

```python
def check_amendment_threshold(period: str, country: str):
    """Daily check: have late arrivals exceeded materiality threshold?"""
    pending_amendments = get_amendment_flags(period, country, status="PENDING")

    total_impact = sum(a.vat_amount for a in pending_amendments)
    original_liability = get_filed_liability(period, country)

    materiality_pct = abs(total_impact) / original_liability * 100

    if materiality_pct > THRESHOLDS[country]:  # e.g., 1% for Germany, 2% for Italy
        trigger_amendment_workflow(period, country, pending_amendments)
    else:
        logger.info(
            f"{country} {period}: {len(pending_amendments)} late records, "
            f"impact {total_impact} EUR ({materiality_pct:.2f}%) — below threshold"
        )
```

---

## The Iceberg Time-Travel Advantage

When you DO need to file an amendment, you need to answer: "What did we originally report vs what's correct now?"

```sql
-- What we filed (snapshot at filing time)
SELECT country, vat_rate, SUM(vat_amount) as filed_amount
FROM curated.invoices FOR SYSTEM_TIME AS OF '2025-04-05 12:00:00'
WHERE invoice_period = '2025-Q1'
GROUP BY country, vat_rate;

-- What's correct now (current state)
SELECT country, vat_rate, SUM(vat_amount) as correct_amount
FROM curated.invoices
WHERE invoice_period = '2025-Q1'
GROUP BY country, vat_rate;

-- The delta IS your amendment
```

Without time-travel, you'd need shadow tables, audit logs, or manual reconstruction. With Iceberg, the amendment calculation is one query.

---

## Metrics That Matter

| Metric | Our Numbers |
|--------|-------------|
| Average late arrival window | 8 days after period close |
| Longest late arrival | 47 days (inter-company from Japan) |
| Amendment frequency | ~1 per country per quarter |
| Auto-detected vs manually caught | 94% auto / 6% manual |
| Time from detection to amendment filing | < 48 hours |

---

## The Key Insight

Late-arriving data isn't a bug in your pipeline. It's a FEATURE of business processes.

Your pipeline has to be designed around the assumption that records will arrive late. Not "handle it as an exception" — handle it as the NORMAL path that just happens to trigger a different workflow.

The moment you assume your data is complete at T+5 days, you've introduced a ticking compliance bomb.

---

How does your team handle late-arriving records? Do you have automated amendment detection, or is it still a manual reconciliation process? 👇

---

#DataEngineering #LateArrivingData #TaxCompliance #DataPipeline #ApacheIceberg

---

## 🤖 DALL-E Image Prompt

A timeline visualization showing a closed gate (representing a filed period) with a document/invoice squeezing through a gap in the gate after it's been shut. The document has a clock showing it's late. On the other side of the gate: a neat stack of filed reports with one highlighted in amber showing "amendment needed." Colors: navy blue timeline, amber/orange for the late document, green for the original filing. Clean corporate illustration, no text, minimal.

---

## 🎯 Interview Q&A

**Q: How do you handle late-arriving data in a pipeline that has already produced downstream reports?**

A: I separate ARRIVAL TIME from BUSINESS TIME. The pipeline processes records based on when CDC captures them (arrival), but attributes them to the correct business period. Every period has a state machine (OPEN → FILED → AMENDED). Records arriving after filing trigger an amendment flag, accumulate against a materiality threshold, and batch into amendments when significant. Iceberg's time-travel lets me diff "what we reported" vs "what's correct now" with a single query.

**Q: What's a materiality threshold and why does it matter for late data?**

A: It's the percentage below which discrepancies don't warrant action. If you filed €10M in VAT and a €50 late invoice arrives, you don't amend — the compliance cost exceeds the tax impact. Each jurisdiction has different rules: Germany ~1%, Italy ~2%, UK uses absolute thresholds. I batch late arrivals and only trigger the amendment workflow when cumulative impact exceeds the country-specific threshold. This prevents drowning the tax team in trivial corrections.

**Q: How do you prevent late-arriving records from being missed entirely?**

A: Three mechanisms. First, hourly incremental processing keyed on CDC commit timestamp — anything new gets processed regardless of its business date. Second, a daily reconciliation that compares source system record counts against curated layer counts per period. Third, a weekly "staleness alert" that checks for periods in FILED state with zero late arrivals — suspiciously clean periods often mean the CDC stream dropped records, not that everything arrived on time.

---
