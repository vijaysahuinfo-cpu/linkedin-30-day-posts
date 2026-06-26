# Day 22: Data Quality Frameworks — How Great Expectations + Deequ Caught Negative Invoices Worth $2.3M

---

Nobody talks about the boring part of data engineering.

Not the Spark jobs. Not the architecture diagrams. Not the Kafka clusters.

The boring part: validating that invoice_amount > 0.

Until the day it isn't. And finance files a report based on negative invoices that should never have existed.

Here's how we caught $2.3M in phantom negative invoices using two frameworks most teams ignore until it's too late.

---

## The Incident

Monday morning. Finance calls: "Why does the Q2 tax liability report show we OWE money to a vendor?"

Investigation: A source system migration flipped the sign on 847 invoice records. Amounts like -45,000.00 flowed through our pipeline, passed through 3 transformation layers, and landed in the curated zone as valid records.

Nobody checked. For 11 days.

The pipeline was "working perfectly" — zero errors, zero failures, green dashboards.

---

## Why Traditional Validation Fails

Most pipelines have validation like this:

```python
# The "we have validation" approach
if df.count() > 0:
    write_to_target()
```

Or maybe:

```python
if df.filter(col("invoice_id").isNull()).count() == 0:
    write_to_target()
```

That catches nulls. It doesn't catch negative amounts. Or amounts that are 1000x the historical average. Or dates from 1970. Or country codes that don't exist.

You're checking "is the data present?" not "is the data correct?"

---

## Great Expectations: The Python-First Approach

We use Great Expectations for batch validation at ingestion boundaries:

```python
import great_expectations as gx

context = gx.get_context()

# Define what "good" looks like
expectation_suite = context.add_expectation_suite("invoice_quality")

# The rule that would have caught the negative invoices
expectation_suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="invoice_amount",
        min_value=0.01,
        max_value=50_000_000,  # No single invoice > 50M
        mostly=0.999           # Allow 0.1% tolerance for edge cases
    )
)

# Statistical rules — catch sudden distribution shifts
expectation_suite.add_expectation(
    gx.expectations.ExpectColumnMeanToBeBetween(
        column="invoice_amount",
        min_value=500,    # Historical avg never below 500
        max_value=25000   # Never above 25K
    )
)

# Freshness: data should be from last 48 hours
expectation_suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="event_date",
        min_value={"$PARAMETER": "now() - timedelta(days=2)"},
        max_value={"$PARAMETER": "now()"}
    )
)
```

Great Expectations runs at the END of a pipeline stage. If validation fails, data doesn't promote to the next zone.

---

## Deequ: The Spark-Native Statistical Engine

For in-flight checks inside Spark jobs, we use Deequ (Amazon's open-source DQ library):

```python
from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite, VerificationResult

check = Check(spark, CheckLevel.Error, "invoice_checks") \
    .isPositive("invoice_amount") \
    .isContainedIn("currency_code", ["USD", "EUR", "GBP", "INR"]) \
    .isUnique("invoice_id") \
    .hasCompleteness("vendor_id", lambda x: x >= 0.99) \
    .hasApproxQuantile("invoice_amount", 0.5, lambda x: x > 100)

result = VerificationSuite(spark) \
    .onData(df) \
    .addCheck(check) \
    .run()

if result.status != "Success":
    # Quarantine bad records, alert, stop pipeline
    bad_records = VerificationResult.checkResultsAsDataFrame(spark, result)
    bad_records.write.mode("overwrite").parquet("s3://quarantine/invoices/")
    raise DataQualityException(f"DQ check failed: {result.status}")
```

Deequ is better for Spark-native pipelines because it runs as a Spark transformation — no data leaves the cluster.

---

## The Layered Strategy

After the negative invoice incident, we implemented checks at three boundaries:

| Layer | Tool | What It Catches | Action on Failure |
|-------|------|----------------|-------------------|
| Ingestion | Great Expectations | Schema drift, missing columns, type changes | Block load |
| Transformation | Deequ | Business rule violations, statistical anomalies | Quarantine + alert |
| Serving | Great Expectations | Aggregate consistency, cross-table integrity | Block publish to dashboard |

The key insight: DQ checks at ONE layer aren't enough. A bad record can pass ingestion checks (valid schema, non-null) but fail business rules (negative amount, impossible date).

---

## The Result

After deploying this 3-layer approach:

- Caught 3 data quality issues in the first week alone (all would have reached finance)
- Mean time to detection: 11 days → 4 minutes
- False positive rate: ~2% (tuned over 3 sprints)
- Zero negative invoices have reached reporting since deployment

---

## The Lesson

Your pipeline isn't "working" just because it ran without errors. It's working when the DATA it produces is correct.

The difference between a junior and senior DE? Juniors build pipelines that run. Seniors build pipelines that fail LOUDLY when the data is wrong.

---

What's the most expensive data quality bug you've caught (or missed)? Was it caught by automated checks or a human? 👇

---

#DataQuality #GreatExpectations #Deequ #DataEngineering #DataReliability

---

## 🤖 DALL-E Image Prompt

A layered shield protecting a flowing data pipeline. Three translucent blue barriers (labeled Ingestion, Transform, Serve) block red anomaly particles while green valid data passes through cleanly. One red particle is caught mid-flight by the middle shield with a spark effect. Clean corporate style, deep navy background, teal/green data flow, red blocked particles. No text, minimal.

---

## 🎯 Interview Q&A

**Q: How would you design a data quality framework for a financial data pipeline?**

A: Three layers. At ingestion: schema validation and freshness checks using Great Expectations — reject data that doesn't match expected structure or is stale. During transformation: business rule validation with Deequ inside Spark — check positivity, uniqueness, referential integrity, and statistical bounds (mean, quantile). At the serving layer: aggregate consistency checks before data reaches dashboards. Each layer has different failure actions: block, quarantine with alert, or soft-flag for review. The key is that DQ rules are version-controlled alongside pipeline code — they evolve together.

**Q: How do you handle false positives in data quality checks without disabling the rules?**

A: Use the `mostly` parameter — allow a small tolerance (0.1-1%) so that genuine edge cases don't block the entire batch. Track false positive rates per rule weekly. If a rule trips more than 5% false positives, the rule needs tuning, not disabling. Also separate blocking checks (stop pipeline) from alerting checks (flag but continue). Negative invoice amounts = blocking. Average slightly outside historical range = alerting only. And always quarantine failed records separately — never silently drop them.

**Q: What's the difference between Deequ and Great Expectations? When would you choose one over the other?**

A: Deequ is Spark-native — runs as a Spark transformation, supports constraint suggestions from data profiling, integrates with Glue Data Quality natively. Best for in-flight validation inside Spark/EMR jobs where data stays on-cluster. Great Expectations is Python-first, framework-agnostic, has a richer ecosystem of expectations and data docs (HTML reports). Best for boundary validation (before/after a stage), multi-engine environments, and when you need human-readable quality reports for stakeholders. We use both: GE at zone boundaries, Deequ inside Spark transformations.

---
