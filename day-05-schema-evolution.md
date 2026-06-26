# Day 5: Schema Evolution — The 2 AM Friday That Changed Everything

---

At 2 AM on a Friday, an upstream team added a column to the invoice table.

By 6 AM, our entire EU VAT pipeline was producing reports with NULL tax amounts.

Nobody got alerted until a compliance analyst opened the Monday morning report and saw zeros where millions should be.

Here's the framework we built so this never happens again.

---

## Why This Hits Different in Fintech

In a social media analytics pipeline, a schema change might mean a dashboard shows "N/A" for a few hours. Annoying but survivable.

In a tax compliance pipeline, a schema change means:
- NULL tax amounts → filed as ZERO → you just told the government you owe nothing
- Incorrect invoice types → wrong tax treatment → potential fraud flag
- Missing entity codes → transactions fall out of consolidation → underreporting

Each of these is a regulatory violation. Not a bug ticket.

---

## What Happened (The Incident)

Timeline:
- **Thursday 11 PM**: ERP team deploys schema change. `tax_amount` renamed to `tax_amt`. No communication.
- **Friday 2 AM**: Our hourly Spark job runs. Reads old column name. Gets NULL (column doesn't exist). No error — Spark returns NULL for missing columns by default.
- **Friday 2 AM - 6 AM**: 4 batch runs write records with NULL tax amounts into Iceberg curated zone.
- **Friday 6 AM**: Automated aggregate check passes (it checked for negative values, not NULLs).
- **Monday 9 AM**: Compliance analyst opens VAT report. "Why does Germany show €0?"
- **Monday 9:30 AM**: All-hands war room. 140K records need correction.

Root cause: Spark's schema-on-read silently returns NULL for columns that don't exist in the source. It doesn't fail. It doesn't warn. It just... puts NULL.

---

## The 4-Layer Schema Defense Framework

After the incident, we built a defense-in-depth approach. No single layer is enough.

### Layer 1: Schema Registry + Breaking Change Detection

```
Every source system publishes its schema to AWS Glue Schema Registry.

Schema changes are classified:
- BACKWARD_COMPATIBLE: Adding a new column → auto-approved
- BACKWARD_INCOMPATIBLE: Renaming/removing/type-narrowing → BLOCKED

The source team's CI/CD pipeline CANNOT deploy a breaking change 
until all downstream consumers acknowledge it.
```

This alone would've caught the `tax_amount` → `tax_amt` rename.

### Layer 2: Iceberg Schema Evolution

Apache Iceberg handles schema changes gracefully:
- Adding columns → just works (old data reads as NULL for new column)
- Widening types (int → long) → just works
- Column renaming → tracked in metadata (field IDs, not names)

We configure our Spark jobs to read by **field ID**, not column name. Iceberg assigns stable IDs when columns are created. Even if a column gets renamed, the ID stays the same.

### Layer 3: Data Contract Validation (Airflow)

Every DAG starts with a schema contract check:

```python
@task
def validate_schema_contract(table_name: str):
    """Runs BEFORE any transformation. Fails fast."""
    current_schema = glue_client.get_table(
        DatabaseName='curated', Name=table_name
    )['Table']['StorageDescriptor']['Columns']
    
    current_cols = {c['Name'] for c in current_schema}
    contract = load_contract(f"contracts/{table_name}.json")
    required = set(contract['required_columns'])
    
    missing = required - current_cols
    if missing:
        raise SchemaBreakingChange(
            f"CRITICAL: Required columns missing: {missing}. "
            f"Pipeline halted. Investigate upstream change."
        )
    
    added = current_cols - set(contract['all_known_columns'])
    if added:
        slack_alert(
            f"⚠️ New columns in {table_name}: {added}. "
            f"Review needed — may need to add to transformations."
        )
```

This runs at the START of every DAG. If a required column is gone, the pipeline stops immediately. No silent NULLs.

### Layer 4: Shadow Comparison (Weekly)

Every Sunday, a monitoring job compares this week's output schema against last week's:
- New NULL columns that were previously populated? → Alert.
- Column cardinality dropped by >50%? → Alert.
- Data type inference changed? → Alert.

This catches subtle drift that individual record checks miss.

---

## The Results

| Metric | Before Framework | After |
|--------|-----------------|-------|
| Schema-related incidents/quarter | 4 | 0 |
| Time to detect schema issue | 3 days (Monday morning) | 47 seconds (DAG start) |
| Blast radius of schema change | 140K+ records | 0 (stopped before write) |
| Upstream team communication | "Oops, forgot to tell you" | Automated registry notification |

---

## The Lesson I Keep Repeating

In multi-team environments, assume every upstream schema WILL change without notice.

Your defense isn't a Slack message saying "please don't." It's:
1. Automated contracts that fail loudly
2. Safe evolution formats (Iceberg field IDs)
3. Early detection that fires BEFORE data reaches production

Hope is not a schema strategy.

---

What's your worst "schema surprise" story? I know everyone has one. The 2 AM ones are always the best (worst?) stories. 👇

---

#SchemaEvolution #DataContracts #ApacheIceberg #DataQuality #DataEngineering

---

## 🤖 DALL-E Image Prompt

A modern tech illustration showing a data pipeline as a clean horizontal flow. In the middle, a golden shield icon with four concentric defense rings (layers 1-4). On the left: a database icon with a red warning symbol showing a schema change. The shield blocks the breaking change while allowing safe changes (green arrow) to pass through to the right side (reporting dashboard). Deep blue background gradient, gold shield rings, red warning on left, green pass-through arrows on right. Clean corporate style, no text, minimal, professional.

---

## 🎯 Interview Q&A

**Q: How do you handle schema evolution in a data lake?**

A: I use Apache Iceberg which tracks columns by internal field IDs (not names), so renames don't break reads. For defense, I implement 4 layers: schema registry blocking breaking changes at deploy time, Iceberg's built-in safe evolution, Airflow contract validation at DAG start (required columns check), and weekly shadow comparison detecting subtle drift. The goal: fail fast and loudly, never silently produce NULLs.

**Q: What's a data contract?**

A: A data contract is an explicit agreement between a producer and consumer about schema, data types, SLAs, and quality expectations — enforced by code, not by trust. It includes: required columns and their types, NOT NULL constraints, valid value ranges, freshness SLA (data must arrive by X), and volume bounds (expect 1M-2M records/day). If violated, the pipeline stops rather than producing garbage.

**Q: How does Iceberg handle schema changes differently from Hive?**

A: Hive uses schema-on-read with column position — add a column in the middle and everything shifts. Rename a column and old data becomes invisible. Iceberg assigns each column a stable integer ID at creation time. Reads map by ID, not name or position. So you can rename columns (ID stays same), reorder columns (position doesn't matter), and add/drop columns (IDs are never reused). Old data files just return NULL for newly added columns.

---
