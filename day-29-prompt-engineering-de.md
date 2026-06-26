# Day 29: Prompt Engineering for Data Engineers — The Difference Between "Write Me a Spark Job" and Production-Ready Code

---

"Write a PySpark job that reads from S3 and writes to Redshift."

I typed that into an LLM last month. What I got back was syntactically correct, would technically run, and would absolutely destroy our production environment within 24 hours.

Then I rewrote the prompt. Same task. 10x more specific. The output was deployable with minor tweaks.

The gap between those two prompts? That's the skill nobody's teaching data engineers yet.

---

## The Vague Prompt (And Why It's Dangerous)

```
"Write a PySpark job that reads invoice data from S3 Parquet files
and loads it into a Redshift table."
```

What the LLM produces:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("InvoiceLoad").getOrCreate()

df = spark.read.parquet("s3://my-bucket/invoices/")
df.write \
    .format("jdbc") \
    .option("url", "jdbc:redshift://cluster:5439/db") \
    .option("dbtable", "public.invoices") \
    .option("user", "admin") \
    .option("password", "password123") \
    .mode("overwrite") \
    .save()
```

This code has SEVEN production-killing problems:
1. Hardcoded credentials in source code
2. `mode("overwrite")` — deletes all existing data every run
3. No incremental logic — rereads entire history daily
4. No error handling — one bad row kills the whole job
5. No partitioning on write — single JDBC connection bottleneck
6. No schema validation — upstream schema change = silent corruption
7. No idempotency — rerun after partial failure = duplicates

Would it run? Yes. Would your on-call page you at 3 AM? Also yes.

---

## The Production Prompt (Same Task, 10x Better)

```
Write a PySpark job for EMR 6.x with these requirements:

CONTEXT:
- Source: s3://tax-data-lake/invoices/ (Parquet, partitioned by date=YYYY-MM-DD)
- Target: Redshift schema tax_curated.ar_invoices (existing table)
- Schedule: Daily at 06:00 UTC via Airflow
- Volume: ~2M rows/day, 500M total in source

REQUIREMENTS:
- Incremental: only read partitions for execution_date (passed as Airflow macro)
- Idempotent: safe to rerun — delete target partition before insert
- Error handling: wrap in try/except, log failures with structured JSON, exit non-zero on failure
- Credentials: use IAM role (no hardcoded secrets), Redshift accessed via IAM temporary credentials
- Schema: validate source schema matches expected before processing — fail fast if columns missing
- Write strategy: use COPY via S3 unload (not JDBC) for Redshift — 100x faster at this volume
- Partitioning: write to temp S3 path, then COPY with manifest
- Monitoring: emit custom CloudWatch metric for rows_processed and execution_time_seconds
- Logging: Python logging module, INFO level, include job_name and execution_date in every line

CONSTRAINTS:
- Do NOT use df.collect() — data too large for driver memory
- Do NOT use mode("overwrite") on the full table — only partition-level replace
- Do NOT hardcode any connection strings — use Spark conf or SSM Parameter Store
- Do NOT use pandas — pure PySpark for memory safety

OUTPUT: Complete runnable script with main() function and if __name__ == "__main__" entry point.
```

---

## What Changes In The Output

The detailed prompt produces code that:

```python
import sys
import json
import logging
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp

logger = logging.getLogger("ar_invoice_load")

def validate_schema(df, expected_columns):
    """Fail fast if source schema has drifted"""
    missing = set(expected_columns) - set(df.columns)
    if missing:
        raise ValueError(f"Schema drift detected. Missing columns: {missing}")

def get_redshift_url():
    """Retrieve connection from SSM — never hardcoded"""
    import boto3
    ssm = boto3.client('ssm')
    param = ssm.get_parameter(Name='/tax/redshift/jdbc-url', WithDecryption=True)
    return param['Parameter']['Value']

def main(execution_date):
    spark = SparkSession.builder \
        .appName(f"ar_invoice_load_{execution_date}") \
        .getOrCreate()

    try:
        # Incremental read — only today's partition
        source_path = f"s3://tax-data-lake/invoices/date={execution_date}/"
        df = spark.read.parquet(source_path)

        # Schema validation
        validate_schema(df, EXPECTED_COLUMNS)

        # Transform + add audit columns
        result = df.withColumn("load_timestamp", current_timestamp()) \
                   .withColumn("source_partition", lit(execution_date))

        # Write to staging S3 (for COPY command)
        staging_path = f"s3://tax-staging/ar_invoices/{execution_date}/"
        result.write.mode("overwrite").parquet(staging_path)

        # Redshift: delete partition then COPY
        delete_and_copy(execution_date, staging_path)

        # Emit success metric
        emit_metric("rows_processed", result.count())
        logger.info(json.dumps({
            "status": "SUCCESS",
            "execution_date": execution_date,
            "rows": result.count()
        }))

    except Exception as e:
        logger.error(json.dumps({"status": "FAILED", "error": str(e)}))
        emit_metric("job_failures", 1)
        sys.exit(1)

    finally:
        spark.stop()
```

Night and day difference. Same LLM. Same task. Better prompt.

---

## The Prompt Engineering Patterns That Matter for DE

**Pattern 1: Specify the ANTI-PATTERNS explicitly**

LLMs default to the most common pattern they've seen in training data. Most training data is tutorials. Tutorials use `mode("overwrite")` and `df.collect()`. You MUST tell it what NOT to do.

**Pattern 2: Include volume and schedule context**

"2M rows daily" changes the architecture completely. Without it, the LLM might suggest JDBC row-by-row insert. With it, it knows to use bulk COPY.

**Pattern 3: Name the failure modes**

"What happens if this runs twice?" forces idempotency. "What happens if source has a new column?" forces schema validation. Ask the failure questions IN the prompt.

**Pattern 4: Reference your team's standards**

"Use structured JSON logging" and "emit CloudWatch metrics" aren't obvious defaults. The LLM will use `print()` unless told otherwise. Paste your team's logging template.

---

## A Cheat Sheet for DE Prompts

Every production DE prompt should include:

```
1. CONTEXT: source, target, volume, schedule, existing infrastructure
2. REQUIREMENTS: incremental strategy, idempotency, error handling
3. CONSTRAINTS: what NOT to do (collect, overwrite, hardcode, pandas)
4. STANDARDS: logging format, metric emission, credential management
5. FAILURE MODES: rerun behavior, schema drift, empty source, late data
6. OUTPUT FORMAT: main() function, entry point, type hints, docstrings
```

Skip any of these and you get tutorial code dressed up as production.

---

## The Uncomfortable Truth

Prompt engineering for data engineering isn't a "nice to have" skill. It's the difference between:

- Spending 3 hours writing a job from scratch
- Spending 30 minutes prompting + 30 minutes reviewing

But ONLY if your prompts are specific enough. Vague prompts produce vague code. And vague code in production produces 3 AM pages.

The LLM is as good as the requirements you feed it. Sound familiar? It's the same principle as building pipelines: garbage in, garbage out.

---

What's the worst LLM-generated code you've seen deployed to production? And what was missing from the prompt that caused it? 👇

---

#PromptEngineering #DataEngineering #PySpark #GenAI #ProductionCode

---

## DALL-E Image Prompt

Split-screen comparison: left side shows a messy, scribbled sticky note ("write spark job") leading to a tangled, sparking, smoking machine with warning lights. Right side shows a detailed architectural blueprint leading to a clean, glowing, well-organized machine running smoothly. Navy background, red/orange chaos on left, green/blue order on right. Visual metaphor for prompt quality = output quality.

---

## Interview Q&A

**Q: How do you use LLMs effectively for writing production data pipelines vs. just getting tutorial-quality code?**

A: The prompt must mirror a real technical specification. I include six elements: context (source/target/volume/schedule), requirements (incremental strategy, idempotency, error handling), explicit constraints (no collect, no overwrite, no hardcoded credentials), team standards (structured JSON logging, CloudWatch metrics, IAM-based auth), failure modes (what happens on rerun, schema drift, empty partition), and output format (main function, type hints, docstrings). Without these, LLMs default to training data patterns — which are mostly tutorials using print statements and mode("overwrite"). The specificity of the prompt directly determines whether the output needs 10 minutes of review or a complete rewrite.

**Q: Give an example where a vague prompt would produce dangerous code in a data engineering context.**

A: "Write a Spark job to load data into Redshift" produces JDBC writes with hardcoded credentials, mode("overwrite") that nukes the entire target table, no incremental logic (rereads full history every run), no error handling (one bad row kills the job), and no idempotency (partial failure + rerun = duplicates). Any of these alone could cause a production incident. Together, it's guaranteed. The fix isn't abandoning AI — it's being explicit about what production means: partition-level operations, IAM credentials, structured error handling, schema validation, and defined rerun behavior.

**Q: How would you establish prompt engineering standards for a data engineering team?**

A: Create a prompt template library — team-specific, version-controlled, reviewed like code. Each template includes the six elements (context, requirements, constraints, standards, failure modes, output format) pre-filled with team defaults: our logging format, our metric namespace, our credential management pattern, our anti-pattern list. New engineers start from templates rather than blank prompts. We also maintain a "prompt review" step in our workflow: before someone takes LLM output to production, a peer reviews the PROMPT (not just the code) — because a bad prompt will keep producing bad code no matter how many times you regenerate. The prompt IS the specification.

---
