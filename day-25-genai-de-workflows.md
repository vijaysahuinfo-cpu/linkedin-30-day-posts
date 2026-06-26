# Day 25: GenAI in Data Engineering Workflows — When an LLM Drafts Your SQL Transforms

---

Last month, I gave Claude a schema diagram and said: "Write me a Spark SQL transformation that joins these 4 tables, handles SCD Type 2 slowly changing dimensions, and outputs a fact table with surrogate keys."

It produced 140 lines of perfectly syntactically correct SQL.

That was also completely wrong for our use case.

Here's what I learned about where LLMs accelerate DE workflows — and where they'll silently ruin your data if you're not careful.

---

## Where LLMs Actually Help (The 80% That's Boring)

Most of my day isn't solving novel architecture problems. It's:

- Writing boilerplate ETL logic (read → filter → transform → write)
- Generating test fixtures from schema definitions
- Writing documentation for existing pipelines
- Converting business requirements into initial SQL drafts
- Generating Airflow DAG skeletons from descriptions

For THIS work, LLMs are legitimately 3-5x faster:

```
PROMPT: "Generate a PySpark job that reads invoice data from
s3://raw/invoices/, filters for status='COMPLETED',
deduplicates on invoice_id keeping the latest updated_at,
casts amount to decimal(18,2), and writes to
s3://curated/invoices/ as Iceberg with daily partitioning."

LLM OUTPUT: (functional PySpark in ~10 seconds)
```

I could write this myself in 15 minutes. The LLM does it in 10 seconds. Over 20 such tasks a week, that's 5 hours saved.

---

## Where LLMs Fail Dangerously (The 20% That Matters)

The 140-line SCD Type 2 query the LLM generated? Here's what was wrong:

```sql
-- LLM-generated (looks correct, subtly broken)
MERGE INTO dim_vendor AS target
USING staged_vendors AS source
ON target.vendor_id = source.vendor_id
   AND target.is_current = true
WHEN MATCHED AND target.vendor_name != source.vendor_name THEN
    UPDATE SET is_current = false, end_date = current_date()
WHEN NOT MATCHED THEN
    INSERT (vendor_id, vendor_name, start_date, end_date, is_current)
    VALUES (source.vendor_id, source.vendor_name, current_date(), null, true)
```

**What's missing:** After closing the old record, it doesn't INSERT the new current record. Classic SCD-2 requires TWO operations for a change: close the old row AND insert a new row. The LLM did half the pattern.

Also: it used `current_date()` instead of the source system's effective date. In tax systems, backdated changes are common — a vendor name correction effective 3 months ago. Using `current_date()` makes the history inaccurate.

These aren't syntax errors. The code RUNS. It produces output. The output is subtly wrong in ways that surface during quarterly audits, not during code review.

---

## My Workflow: LLM as First Draft, Human as Editor

```
Step 1: LLM generates initial SQL/PySpark (~10 seconds)
Step 2: I validate business logic against requirements doc
Step 3: I check edge cases the LLM missed:
        - NULL handling (LLM almost never handles NULLs correctly)
        - Timezone conversions (LLM defaults to UTC naively)
        - Duplicate handling (LLM often deduplicates wrong)
        - Late-arriving data (LLM assumes data arrives in order)
Step 4: I add monitoring and alerting the LLM didn't include
Step 5: I write tests for the edge cases I found in Step 3
```

The LLM saves me Step 1 time. Steps 2-5 still require domain expertise.

---

## Practical Use Cases That Work Today

**1. Schema documentation generation:**
```
INPUT: DDL for 47 tables
PROMPT: "Generate column-level documentation explaining
what each field means in a tax/finance context"
OUTPUT: First draft of data dictionary (80% accurate,
needs human review for domain-specific nuances)
```

**2. Test data generation:**
```
PROMPT: "Given this schema, generate 50 rows of realistic
test data for European invoices with edge cases:
null vendor names, negative amounts, future dates,
duplicate invoice_ids"
OUTPUT: Perfectly usable test fixtures
```

**3. SQL optimization suggestions:**
```
INPUT: Slow query (45 seconds on 2B rows)
PROMPT: "Suggest optimizations for this query on an
Iceberg table partitioned by date and country"
OUTPUT: Partition pruning hints, predicate pushdown
suggestions, join reordering recommendations
```

**4. Incident RCA documentation:**
```
INPUT: CloudWatch logs + timeline of events
PROMPT: "Draft an incident report summarizing root cause,
impact, and remediation steps"
OUTPUT: 80% complete RCA document (I add nuance
and organizational context)
```

---

## What I Don't Trust LLMs With

- **Business rule implementation.** "Calculate VAT for cross-border B2B transactions" has 47 country-specific exceptions. LLMs hallucinate tax rules confidently.
- **Performance-critical query tuning.** LLMs suggest generic optimizations but don't know your data distribution, partition layout, or cluster size.
- **Idempotency guarantees.** LLMs rarely generate truly idempotent pipelines. They'll miss the "what happens if this runs twice?" case.
- **Security.** LLMs suggest overly permissive IAM policies and forget encryption/VPC requirements.

---

## The Productivity Equation

```
WITHOUT LLM:
  Boilerplate tasks: 15-20 min each × 20/week = 5-7 hours
  Complex logic: 2-4 hours each (unchanged)
  Total: ~35 hours productive work/week

WITH LLM (used correctly):
  Boilerplate tasks: 2-5 min each × 20/week = 1-2 hours
  Complex logic: 2-4 hours each (LLM draft saves ~30 min)
  Review LLM output: +30 min/week
  Total: ~30 hours productive work → 5 hours freed for design/architecture
```

The gain isn't "LLM writes my code." It's "LLM handles the boring parts so I can focus on the parts that require judgment."

---

Are you using LLMs in your DE workflow? What tasks do you trust them with, and where do you draw the line? 👇

---

#GenAI #DataEngineering #LLM #AIProductivity #SQLDevelopment

---

## 🤖 DALL-E Image Prompt

A split workflow illustration: on the left, an AI brain generating code (glowing lines of SQL flowing out); on the right, a human engineer with a magnifying glass reviewing and editing the output, catching red-highlighted errors. Between them, a conveyor belt carries code from AI → Human Review → Approved (green checkmark). Navy background, purple AI glow, warm amber for human review, green for approved output. No text, minimal corporate style.

---

## 🎯 Interview Q&A

**Q: How are you using GenAI/LLMs in your data engineering work today?**

A: As a first-draft generator for boilerplate: ETL skeletons, DAG structures, test fixtures, documentation. This saves 5+ hours weekly on repetitive work. But I NEVER ship LLM-generated code without review — especially for business logic. LLMs miss NULL handling, timezone edge cases, idempotency, and domain-specific rules. My workflow: LLM generates draft, I validate against requirements, add edge case handling, write tests specifically targeting what the LLM likely missed. The productivity gain is real but requires experienced review to be safe.

**Q: What are the risks of using LLMs to generate data pipeline code?**

A: Three main risks. First: subtle logical errors that pass syntax checks but produce wrong results — like incomplete SCD-2 patterns or incorrect join conditions. These don't crash; they silently corrupt data. Second: hallucinated business rules — LLMs confidently apply tax rules or compliance logic that doesn't exist. Third: security gaps — overly permissive IAM policies, missing encryption, hardcoded credentials in examples. The mitigation is treating LLM output exactly like a junior developer's PR: thorough review, test coverage requirements, and never merging without validation against actual business requirements.

**Q: Where do you see GenAI having the most impact on data engineering in the next 2-3 years?**

A: Three areas. First: automated data quality rule generation — LLMs that profile your data and suggest validation rules you didn't think of. Second: natural language to pipeline — business users describing what they want in English, with DEs reviewing and approving generated pipelines rather than writing from scratch. Third: intelligent incident response — LLMs that correlate alerts, read logs, and draft RCAs in real-time during outages. The pattern is consistent: AI handles first drafts and pattern matching, humans handle judgment calls and edge cases. The DE role shifts from "writer" to "reviewer and architect."

---
