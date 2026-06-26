# Day 27: AI Pipeline Generation — When an LLM Writes Your Spark Code (With Human Review Gates)

---

"What if you could describe a pipeline in English and get working Spark code?"

6 months ago, I'd have laughed. Today, I have a prototype that generates 70% of our standard ETL patterns from natural language descriptions.

But — and this is the critical part — it NEVER runs without human review. Never.

Here's why that balance matters, and how we built a system where AI generates and humans approve.

---

## The Pattern We're Automating

80% of our ETL jobs follow this template:

```
1. Read from source (S3/Redshift/API)
2. Apply business filters
3. Transform columns (rename, cast, derive)
4. Deduplicate on key
5. Handle SCD logic (if dimensional)
6. Write to target (Iceberg/Redshift)
7. Run DQ checks
8. Update lineage metadata
```

The specifics vary (table names, filter conditions, column mappings), but the STRUCTURE is identical across 120+ jobs.

This repetition is exactly what LLMs excel at.

---

## The Generation System

```python
# pipeline_generator.py — orchestrates LLM code generation

def generate_pipeline(spec: PipelineSpec) -> GeneratedPipeline:
    """
    Takes a structured spec and produces a reviewed-ready PySpark job.
    """
    # Step 1: Build the prompt with schema context
    prompt = build_prompt(
        source_schema=get_glue_schema(spec.source_table),
        target_schema=get_glue_schema(spec.target_table),
        business_rules=spec.transformation_rules,
        template=load_team_template(spec.pattern_type),
        examples=get_similar_approved_jobs(spec, n=3)
    )

    # Step 2: Generate with Claude/Bedrock
    response = bedrock_client.invoke_model(
        modelId="anthropic.claude-3-haiku-20240307-v1:0",
        body=json.dumps({
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 4000
        })
    )

    generated_code = extract_code(response)

    # Step 3: Static validation (BEFORE human review)
    validation_result = validate_generated_code(generated_code, spec)

    return GeneratedPipeline(
        code=generated_code,
        spec=spec,
        validation=validation_result,
        confidence_score=calculate_confidence(response, spec)
    )
```

---

## The Prompt Engineering That Actually Works

The key insight: don't just say "write me a Spark job." Give the LLM:

1. **The exact source and target schemas** (from Glue Catalog)
2. **3 similar approved jobs** from our codebase (few-shot examples)
3. **Our team's template** with required patterns (error handling, logging, idempotency)
4. **Anti-patterns to avoid** (things our code review always catches)

```
PROMPT STRUCTURE:

[SYSTEM] You are generating PySpark ETL code for a tax data pipeline.
Follow these MANDATORY patterns:
- Always use Iceberg merge-on-read for updates
- Always include _hoodie_commit_time filter for incremental reads
- Always wrap in try/except with structured logging
- Always make jobs idempotent (re-runnable without duplication)
- NEVER use df.collect() on large tables
- NEVER hardcode dates — use Airflow macros or parameters

[CONTEXT]
Source schema: {glue_catalog_ddl}
Target schema: {target_ddl}
Similar approved job: {example_1}
Similar approved job: {example_2}

[TASK]
Generate a PySpark job that: {natural_language_description}

Business rules:
- {rule_1}
- {rule_2}
- {rule_3}
```

---

## The Human Review Gate

This is non-negotiable. Generated code goes through:

```
GENERATION → STATIC ANALYSIS → HUMAN REVIEW → TEST EXECUTION → DEPLOY

         ↓                 ↓               ↓              ↓
    AI generates      Automated:       DE reviews:    Tests must pass:
    first draft      - Syntax check    - Logic        - Unit tests
                     - Import check    - Edge cases   - Integration test
                     - Pattern match   - Security     - DQ validation
                     - Complexity      - Business     - Idempotency test
                                         correctness
```

The AI's confidence score determines review depth:

| Confidence | Review Level |
|-----------|-------------|
| > 90% | Light review (similar to approved patterns) |
| 70-90% | Standard review (check edge cases) |
| < 70% | Full review + pair programming session |

---

## What The LLM Gets Right (And Wrong)

**Consistently correct:**
- Boilerplate: imports, SparkSession creation, read/write
- Simple transformations: renames, casts, filters
- Standard patterns: deduplication, null handling on simple columns
- Code structure and organization

**Consistently wrong:**
- Complex temporal logic (SCD-2, bi-temporal joins)
- Timezone handling across EU countries
- Tax-specific business rules (VAT reverse charge, triangulation)
- Idempotency in edge cases (what if source replays 3 days of data?)
- Performance optimization for specific data distributions

---

## Real Example: Invoice Reconciliation Pipeline

**Input spec:**
```yaml
name: ar_invoice_reconciliation
source: andes.c_ar_customer_trx (incremental, daily)
target: curated.ar_invoice_fact (Iceberg, merge)
business_rules:
  - Join with dim_vendor on vendor_id
  - Convert amount from source currency to EUR using daily FX rate
  - Flag invoices where amount differs >5% from PO amount as "VARIANCE"
  - Deduplicate on invoice_id, keep latest by dw_update_dt
pattern: incremental_merge
```

**Generated output (abbreviated):**
```python
def run_ar_reconciliation(spark, execution_date):
    # Incremental read with commit time filter
    invoices = spark.read.format("iceberg") \
        .load("andes.c_ar_customer_trx") \
        .filter(col("_hoodie_commit_time") > get_last_watermark())

    # Join with vendor dimension
    vendors = spark.read.format("iceberg").load("curated.dim_vendor") \
        .filter(col("is_current") == True)

    enriched = invoices.join(vendors, "vendor_id", "left")

    # Currency conversion (LLM correctly used broadcast for small FX table)
    fx_rates = broadcast(
        spark.read.format("iceberg").load("reference.daily_fx_rates")
            .filter(col("rate_date") == execution_date)
    )

    converted = enriched.join(fx_rates, "currency_code") \
        .withColumn("amount_eur", col("amount") * col("to_eur_rate"))

    # Variance detection
    with_variance = converted.withColumn(
        "variance_flag",
        when(abs(col("amount_eur") - col("po_amount")) / col("po_amount") > 0.05,
             lit("VARIANCE")).otherwise(lit("OK"))
    )

    # Dedup and merge (HUMAN REVIEW NEEDED: verify merge condition)
    deduped = with_variance.dropDuplicates(["invoice_id"])
    # ... merge into target
```

**What human review caught:**
- `dropDuplicates` doesn't guarantee "keep latest" — need `row_number() OVER (PARTITION BY invoice_id ORDER BY dw_update_dt DESC)`
- FX rate join should use invoice_date, not execution_date (invoices may be backdated)
- Missing NULL handling on po_amount (division by zero in variance calc)

---

## The Productivity Impact

| Pipeline Type | Without AI Gen | With AI Gen + Review |
|--------------|---------------|---------------------|
| Standard incremental ETL | 2-3 hours | 30 min (gen) + 20 min (review) |
| Complex reconciliation | 6-8 hours | 30 min (gen) + 2-3 hours (review + fixes) |
| New pattern (no template) | 8+ hours | Not suitable for AI gen |

Net: ~40% time reduction on standard patterns. Negligible for novel work.

---

## The Honest Assessment

AI pipeline generation is not "no-code data engineering." It's "accelerated first-draft engineering."

The DE role doesn't disappear. It shifts:
- Less time writing boilerplate → More time reviewing logic
- Less time on structure → More time on correctness
- Less typing → More thinking

And frankly? The thinking was always the hard part.

---

Would you trust AI-generated pipeline code in your production environment? What review gates would you require? 👇

---

#GenAI #DataEngineering #AICodeGeneration #PySpark #DataPipelines

---

## 🤖 DALL-E Image Prompt

A conveyor belt factory scene: on the left, raw English text enters a glowing AI processor; on the right, neatly formatted code blocks emerge. In the middle, a human inspector at a review station examines each code block with a checklist, stamping some green (approved) and marking others orange (needs fixes). Navy background, purple AI glow, amber human review station, green approved stamps. No text, industrial-corporate hybrid style.

---

## 🎯 Interview Q&A

**Q: How would you use AI/LLMs to accelerate data pipeline development while maintaining production quality?**

A: Structured generation with mandatory human gates. The LLM receives: actual source/target schemas from the catalog, 2-3 similar approved jobs as few-shot examples, team-specific templates with required patterns (error handling, idempotency, logging), and an explicit anti-pattern list. It generates a first draft. Then: automated static analysis catches syntax and import issues, confidence scoring determines review depth, and a human DE reviews business logic, edge cases, and security. Tests (unit + integration + DQ) must pass before deployment. The AI doesn't replace the engineer — it eliminates 40% of the typing so the engineer focuses on correctness.

**Q: What are the risks of AI-generated data pipeline code, and how do you mitigate them?**

A: Three categories. Correctness risks: LLMs produce syntactically valid but logically wrong code — incorrect deduplication, wrong temporal logic, missing NULL handling. Mitigation: mandatory human review on business logic + integration tests that validate output data, not just job success. Security risks: overly permissive IAM, hardcoded values, missing encryption. Mitigation: static security scanning + team templates that enforce secure patterns. Reliability risks: generated code that works on happy path but fails on edge cases (late data, duplicates, empty partitions). Mitigation: chaos-style testing — run the generated job with intentionally bad inputs and verify graceful handling.

**Q: A stakeholder says "with AI writing code, we don't need as many data engineers." How do you respond?**

A: AI accelerates the EASY parts of DE work — boilerplate, standard patterns, documentation. These were never where engineers spent critical time anyway. The hard parts remain fully human: understanding business requirements, designing for edge cases, performance tuning for specific data distributions, incident diagnosis, architecture decisions, and cross-team coordination. In fact, AI generation creates MORE need for senior review expertise — someone has to evaluate whether generated code is correct for the business context. The role shifts from "pipeline writer" to "pipeline architect and reviewer" — which is a more valuable, not less valuable, position.

---
