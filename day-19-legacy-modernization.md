# Day 19: Killing 847 Oracle Stored Procedures — The Migration to Event-Driven CDC

---

847 stored procedures. Some written in 2012. One had 4,200 lines of PL/SQL with nested cursors six levels deep.

The Oracle license renewal quote? $1.2M/year. For a database that was 80% batch ETL logic — not even serving transactional workloads anymore.

We had 9 months to migrate everything. Here's how we actually did it.

---

## The Horror We Inherited

The Oracle DB wasn't just storage. It was the entire ETL engine:

```sql
-- Actual production procedure (simplified, but this is the STYLE)
CREATE OR REPLACE PROCEDURE P_CALC_VAT_LIABILITY_DE AS
  CURSOR c_invoices IS
    SELECT i.invoice_id, i.amount, i.vat_rate, v.entity_name
    FROM T_INVOICES i
    JOIN T_VENDORS v ON i.vendor_id = v.vendor_id
    WHERE i.country_code = 'DE'
    AND i.processing_status = 'VALIDATED'
    AND i.period = TO_CHAR(ADD_MONTHS(SYSDATE, -1), 'YYYY-MM');
  
  v_total_vat NUMBER := 0;
  v_record_count NUMBER := 0;
BEGIN
  FOR rec IN c_invoices LOOP
    -- 200 lines of business logic, edge cases, special tax rates
    -- Nested IF statements for reverse charge, intra-community, etc.
    UPDATE T_INVOICES SET processing_status = 'CALCULATED' WHERE invoice_id = rec.invoice_id;
    v_total_vat := v_total_vat + (rec.amount * rec.vat_rate / 100);
    v_record_count := v_record_count + 1;
  END LOOP;
  
  INSERT INTO T_VAT_LIABILITY (country, period, total_vat, record_count, calc_date)
  VALUES ('DE', TO_CHAR(ADD_MONTHS(SYSDATE, -1), 'YYYY-MM'), v_total_vat, v_record_count, SYSDATE);
  
  COMMIT;
END;
```

Multiply this by 14 countries × ~60 procedures each = 847 procedures.

The problems:
- **Untestable** — logic coupled to Oracle DB. No unit tests. Changes tested by running against prod copy.
- **Un-scalable** — one DB instance doing all the work. Peak processing took 14 hours.
- **Un-observable** — no metrics, no lineage, no way to see intermediate state.
- **Un-recoverable** — if a procedure failed mid-way through a cursor loop, partial state was committed. Restart = duplicates.

---

## The Migration Strategy: Strangler Fig Pattern

We didn't do a big-bang rewrite. We strangled the old system gradually:

```
Phase 1 (Month 1-3): CDC shadow mode
  Oracle (still running) → Debezium CDC → S3 Raw → Compare outputs

Phase 2 (Month 4-6): Dual-write verification
  CDC pipeline produces SAME output → automated comparison daily
  
Phase 3 (Month 7-8): Cutover by country
  Country by country, disable Oracle procs, switch to new pipeline

Phase 4 (Month 9): Decommission Oracle
  All procs disabled, DB in read-only for 90 days, then terminated
```

---

## Step 1: Catalog Every Procedure

Before touching any code, we mapped the entire dependency graph:

```python
# What we built to understand 847 procedures
procedure_catalog = {
    "P_CALC_VAT_LIABILITY_DE": {
        "inputs": ["T_INVOICES", "T_VENDORS", "T_TAX_RATES"],
        "outputs": ["T_VAT_LIABILITY", "T_AUDIT_LOG"],
        "mutations": ["T_INVOICES.processing_status"],
        "schedule": "DBMS_SCHEDULER daily 02:00",
        "dependencies": ["P_VALIDATE_INVOICES_DE"],
        "country": "DE",
        "complexity": "HIGH",  # >200 lines or nested cursors
        "last_modified": "2019-03-14",  # nobody's touched this in 6 years
        "owner": "UNKNOWN"  # original developer left in 2020
    }
}
```

Classification result:
- 312 procedures (37%) — simple INSERT/UPDATE, direct port to Spark SQL
- 289 procedures (34%) — moderate logic, port to PySpark with business rules
- 156 procedures (18%) — complex multi-step, redesign as Airflow DAGs
- 90 procedures (11%) — dead code (no scheduler, no caller, no output consumers)

We deleted the 90 dead ones first. Instant 11% reduction. Nobody noticed.

---

## Step 2: CDC Instead of Batch Dumps

**Before:** Oracle procedures read from Oracle tables. Nightly batch dump into Redshift.

**After:** Debezium captures every INSERT/UPDATE/DELETE in real-time:

```json
{
  "op": "u",
  "before": {"invoice_id": 4521, "processing_status": "NEW", "amount": 1500.00},
  "after": {"invoice_id": 4521, "processing_status": "VALIDATED", "amount": 1500.00},
  "source": {
    "ts_ms": 1711234567890,
    "table": "T_INVOICES",
    "scn": "12345678"
  }
}
```

This meant:
- No more nightly dumps (3-day lag → sub-minute)
- Full change history (every mutation captured, not just latest state)
- Decoupled from Oracle (pipeline reads from S3/Kafka, not from the DB)

---

## Step 3: Translate Business Logic to Spark

The key insight: most "complex" stored procedures were actually simple transformations buried under layers of Oracle-specific syntax.

**Oracle PL/SQL:**
```sql
CASE
  WHEN v.country_code = 'DE' AND i.vat_rate = 0 AND i.reverse_charge_flag = 'Y' THEN
    v_vat_amount := 0;
    v_reporting_code := 'RC_INTRA_EU';
  WHEN v.country_code = 'DE' AND i.vat_rate = 19 THEN
    v_vat_amount := i.net_amount * 0.19;
    v_reporting_code := 'STANDARD';
  WHEN v.country_code = 'DE' AND i.vat_rate = 7 THEN
    v_vat_amount := i.net_amount * 0.07;
    v_reporting_code := 'REDUCED';
```

**PySpark equivalent:**
```python
from pyspark.sql import functions as F

tax_rules = spark.read.table("config.tax_rules")  # externalized, not hardcoded

invoices_with_vat = invoices.join(
    tax_rules,
    on=["country_code", "vat_rate", "transaction_type"],
    how="left"
).withColumn(
    "vat_amount",
    F.col("net_amount") * F.col("effective_rate")
).withColumn(
    "reporting_code",
    F.coalesce(F.col("rule_code"), F.lit("UNMAPPED"))
)
```

Differences that matter:
- Tax rules externalized to a CONFIG TABLE, not hardcoded in logic
- Unmapped combinations flagged (not silently defaulted)
- Runs on 2.4B records in parallel, not row-by-row cursor

---

## Step 4: Shadow Mode Verification

For 3 months, both systems ran in parallel:

```python
def daily_comparison(country: str, period: str):
    oracle_output = read_oracle_result(country, period)
    spark_output = read_spark_result(country, period)

    discrepancies = oracle_output.join(
        spark_output,
        on="invoice_id",
        how="full_outer"
    ).filter(
        (F.col("oracle_vat") != F.col("spark_vat")) |
        F.col("oracle_vat").isNull() |
        F.col("spark_vat").isNull()
    )

    if discrepancies.count() > 0:
        alert_team(f"{discrepancies.count()} mismatches for {country}/{period}")
        discrepancies.write.mode("overwrite").parquet(
            f"s3://validation/mismatches/{country}/{period}/"
        )
```

First week: 2,400 mismatches. Root causes:
- Oracle's `ROUND(x, 2)` rounds 0.005 UP. Python's `round()` rounds to even. Fix: use `HALF_UP` rounding explicitly.
- Oracle `NVL(null_field, 0)` vs Spark's null propagation. Fix: explicit `coalesce`.
- Oracle `TRUNC(SYSDATE)` vs Spark using UTC. Fix: timezone-aware date handling.

By month 3: zero mismatches for 14 consecutive days. Green light for cutover.

---

## The Result

| Metric | Oracle (Before) | Spark + Airflow (After) |
|--------|----------------|------------------------|
| Processing time | 14 hours | 47 minutes |
| Latency (source → report) | 3 days (batch) | 47 minutes (CDC) |
| Annual license cost | $1.2M | $0 (OSS) |
| EMR compute cost | — | $28K/month ($336K/year) |
| Testability | Zero unit tests | 94% coverage |
| Recovery from failure | Manual intervention | Automatic retry + checkpoint |

Net savings: $864K/year. Paid for the 9-month migration effort in the first year.

---

## The Lesson

Legacy modernization isn't about rewriting code. It's about:
1. **Understanding what the code actually does** (not what the docs say it does)
2. **Running both systems in parallel** until you PROVE equivalence
3. **Cutting over incrementally** (country by country, not big-bang)

The scariest part wasn't the migration itself. It was the 3 months of shadow mode where we found all the "quirks" that had become features — rounding differences, timezone assumptions, null handling — that were silently producing results nobody questioned for years.

---

Has anyone else migrated off Oracle stored procedures? What was the gnarliest hidden behavior you discovered during comparison testing? 👇

---

#DataEngineering #LegacyModernization #CDC #ApacheSpark #OracleMigration

---

## 🤖 DALL-E Image Prompt

A visual showing a massive, tangled old machine (representing Oracle stored procedures) on the left, with pipes gradually being rerouted to a clean, modern modular system on the right (representing event-driven microservices). The old machine is dark, rusted, complex. The new system is bright, clean, simple blocks connected by thin lines. A "strangler vine" grows from right to left, slowly covering the old machine. Colors: dark amber/rust for legacy, bright teal/white for modern. Corporate tech style, no text.

---

## 🎯 Interview Q&A

**Q: How would you approach migrating from Oracle stored procedures to a modern data platform?**

A: Strangler fig pattern. First, catalog every procedure (inputs, outputs, mutations, schedule, complexity). Delete dead code immediately. Set up CDC (Debezium) to capture changes in real-time instead of batch dumps. Translate business logic to Spark/PySpark with externalized config (not hardcoded rules). Run both systems in parallel for 2-3 months with automated daily comparison. Cut over incrementally (country by country or domain by domain). Keep Oracle in read-only for 90 days post-cutover as safety net.

**Q: What are the common pitfalls when translating PL/SQL to PySpark?**

A: Three categories. Numeric precision: Oracle ROUND uses HALF_UP by default, Python rounds to even — causes penny-level mismatches that compound over millions of records. Null handling: Oracle's NVL silently converts nulls, Spark propagates them — need explicit coalesce everywhere. Date/time: Oracle TRUNC(SYSDATE) uses server timezone, Spark uses UTC — need timezone-aware handling. The fix for all three: run shadow comparison for weeks until zero mismatches.

**Q: Why use CDC instead of just replacing the batch dump with a faster batch dump?**

A: CDC solves three problems batch can't. First, latency: sub-minute vs hours. Second, completeness: captures every intermediate state change (not just the final state at dump time) — critical for audit trails. Third, decoupling: the pipeline reads from S3/Kafka, not from Oracle directly, so you can decommission Oracle without touching the pipeline. The bonus: CDC gives you a full mutation log, which becomes your audit trail for free.

---
