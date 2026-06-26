# Day 14: Data Lineage — Tracing a Number From Source to Tax Filing in 30 Seconds

---

"Vijay, the German VAT return shows €4,237,891.42. The finance controller says it should be €4,237,103.17. That's a €788.25 difference. Find it."

In a 47-table lakehouse processing 4.2 million records daily across 3 source systems, finding where €788.25 went wrong is like finding a specific grain of rice in a biryani pot.

Without lineage, this takes 2-3 days of detective work. SQL archaeology. Slack threads. "Hey, does anyone know which job feeds this table?"

With proper lineage? 30 seconds. Click, click, found it.

---

## What Data Lineage Actually Means

Lineage answers three questions:
1. **Where did this number come from?** (upstream trace)
2. **What transformations were applied?** (logic trace)
3. **What would break if this source changes?** (downstream impact)

Think of it like a food delivery receipt on Swiggy. You can see:
- Restaurant (source system)
- Kitchen preparation steps (transformations)
- Delivery route (pipeline stages)
- Your plate (final report)

If the food tastes wrong, you trace back: was it the recipe? The ingredients? The delivery delay?

---

## Our Lineage Architecture

```
Oracle ERP (source) → Debezium CDC → Kinesis → Spark (raw)
                                                     ↓
                                              Spark (prepared)
                                                     ↓
                                              Spark (curated)
                                                     ↓
                                              Trino (reports)
                                                     ↓
                                           QuickSight Dashboard
                                                     ↓
                                            SAP Tax Filing
```

Each arrow is a transformation with:
- Input table(s) + columns used
- Transformation logic (SQL/PySpark)
- Output table(s) + columns produced
- Execution timestamp + row counts

---

## How We Captured Lineage

### Option 1: OpenLineage + Spark (What We Used)

Every Spark job automatically emits OpenLineage events:

```python
spark = SparkSession.builder \
    .config("spark.openlineage.transport.type", "http") \
    .config("spark.openlineage.transport.url", "http://marquez:5000/api/v1/lineage") \
    .config("spark.openlineage.namespace", "tax-emea-prod") \
    .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener") \
    .getOrCreate()
```

That's it. No code changes to your Spark jobs. The listener intercepts the query plan and emits:
- Which tables/columns were read (inputs)
- What SQL/DataFrame operations were applied
- Which tables/columns were written (outputs)
- Row counts, byte sizes, schema

### Option 2: dbt Lineage (For SQL-heavy pipelines)

```yaml
# models/curated/vat_liability.sql
SELECT
    entity_code,
    tax_jurisdiction,
    SUM(tax_amount) as total_vat
FROM {{ ref('prepared_invoices') }}  -- dbt tracks this reference
WHERE tax_type = 'VAT'
GROUP BY 1, 2
```

dbt automatically builds a DAG from `ref()` and `source()` calls. Zero manual metadata.

### Option 3: AWS Glue DataBrew / Glue Studio (Visual)

Glue jobs with visual ETL capture lineage in the Glue Data Catalog automatically. But it's limited to Glue-only transformations.

---

## The 30-Second Root Cause

Back to our €788.25 discrepancy. Here's how lineage solved it:

**Step 1:** Open Marquez UI → search for table `curated.de_vat_return_q4`

**Step 2:** Click "Upstream" → see the DAG:
```
oracle.ap_invoices → raw.ap_invoices_cdc → prepared.ap_invoices_cleaned → curated.de_vat_liability → curated.de_vat_return_q4
```

**Step 3:** Click each node → check row counts:
```
prepared.ap_invoices_cleaned: 1,247,831 rows (run at 02:15)
curated.de_vat_liability:     1,247,814 rows (run at 03:30)
                              ^^^^^^^^^ 17 rows dropped!
```

**Step 4:** Check the transformation logic for `curated.de_vat_liability`:
```sql
WHERE invoice_status != 'CANCELLED'
  AND tax_amount > 0
  AND posting_date <= '2025-12-31'
```

**Step 5:** Query those 17 dropped rows:
```sql
SELECT invoice_id, tax_amount, invoice_status, posting_date
FROM prepared.ap_invoices_cleaned
WHERE invoice_id NOT IN (SELECT invoice_id FROM curated.de_vat_liability)
  AND tax_jurisdiction = 'DE'
```

Result: 17 invoices with `posting_date = '2026-01-01'` (should have been '2025-12-31' but Oracle timestamp was in UTC, our filter used local time). Total of those 17: exactly €788.25.

**Root cause:** Timezone conversion bug in the prepared→curated transformation. Fixed in 15 minutes.

---

## Column-Level Lineage: The Power Move

Table-level lineage tells you "this table feeds that table." But for a €788.25 discrepancy, you need COLUMN-level:

```
oracle.ap_invoices.posting_date
    → raw.ap_invoices_cdc.posting_date (no transform)
    → prepared.ap_invoices_cleaned.posting_date (CAST to DATE, UTC→CET)  ← BUG HERE
    → curated.de_vat_liability [used in WHERE filter]
    → curated.de_vat_return_q4.total_vat [affected output]
```

This tells you: the `posting_date` column in `prepared` is where the transformation happens, and it feeds into a WHERE clause that determines inclusion/exclusion in the final number.

---

## Impact Analysis: The Other Direction

Lineage also works downstream. When someone asks "If we change the `tax_amount` calculation in Oracle, what reports break?"

```
oracle.ap_invoices.tax_amount
    → curated.de_vat_liability.vat_amount
    → curated.de_vat_return_q4.total_vat
    → quicksight.de_vat_dashboard (3 visuals)
    → sap.tax_filing_q4_de (ACTUAL TAX FILING)
```

Before deploying any change, we run: "Show me everything downstream of `ap_invoices.tax_amount`." If it touches a tax filing, that change needs sign-off from compliance. If it only touches an internal dashboard, it's a standard review.

---

## The Takeaway

Data lineage isn't a "nice to have for mature teams." It's the difference between:
- 2-3 days of detective work per discrepancy (without)
- 30 seconds of click-and-trace (with)

At 4.2M records/day across 47 tables, discrepancies happen weekly. Multiply 2 days × 52 weeks × your hourly rate. That's the cost of not having lineage.

Set up OpenLineage with Spark. It's one config line. The ROI appears the first time someone asks "where does this number come from?"

---

When was the last time someone asked you to explain a number in a report — and how long did it take to trace it? 👇

---

#DataLineage #DataEngineering #OpenLineage #DataGovernance #DataQuality #Observability

---

## 🤖 DALL-E Image Prompt

A flowing data pipeline visualization showing a single highlighted number (€788.25) being traced backwards through multiple transformation stages — like following a thread through a maze. Each stage is represented as a node (database cylinder, spark icon, table icon) connected by glowing blue lines. The traced path is highlighted in gold while other paths remain dimmed. A stopwatch showing "30s" in the corner. Color palette: dark background, blue pipeline flows, gold trace highlight, minimal technical diagram style, no text labels on nodes.

---

## 🎯 Interview Q&A

**Q: What is data lineage and why is it critical for production data pipelines?**

A: Data lineage tracks the complete lifecycle of data — where it originated, what transformations were applied, and where it ends up. It's critical for three operational needs: root cause analysis (tracing discrepancies to the exact transformation that introduced them), impact analysis (knowing what breaks downstream before deploying changes), and compliance (proving to auditors that reported numbers are derived correctly from authoritative sources). Without lineage, debugging a single number discrepancy in a 50-table pipeline takes days of manual SQL archaeology. With lineage, it takes seconds.

**Q: How does OpenLineage work with Spark?**

A: OpenLineage provides a Spark listener (`OpenLineageSparkListener`) that hooks into Spark's query execution lifecycle. When a job runs, the listener intercepts the logical and physical query plans, extracts input/output datasets (tables, columns, partitions), transformation logic, and execution metadata (row counts, duration, errors). It emits standardized JSON events to a backend (Marquez, DataHub, Atlan) via HTTP. Zero code changes to existing jobs — just add the listener JAR and config properties. It captures both DataFrame and SparkSQL operations, and handles complex scenarios like UDFs and multi-output jobs.

**Q: How would you implement column-level lineage in a complex pipeline with 50+ tables?**

A: Start with automatic extraction: OpenLineage for Spark/Airflow (parses query plans), dbt's built-in lineage (from ref/source macros), and Glue Catalog lineage for Glue jobs. For custom transformations where automatic parsing fails, add manual lineage annotations via OpenLineage's custom facets. Store in a lineage backend (Marquez/DataHub) that supports both table-level and column-level graphs. Key design decisions: emit lineage events synchronously during pipeline execution (not async batch discovery), tag columns with classification metadata (PII, financial, derived), and build alerting for "lineage breaks" when a table's upstream dependency disappears or schema changes.

---