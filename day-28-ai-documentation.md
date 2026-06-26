# Day 28: AI Documentation — How We Documented 400 Undocumented Tables Without Losing Our Minds

---

"What does this table actually contain?"

Every data engineer has asked this question while staring at a table named `stg_trx_dtl_v2_final_BACKUP`. No description. No column comments. No lineage. Just vibes.

We had 400 tables like this. Legacy pipelines built by people who left years ago. Tribal knowledge evaporated. Documentation? Nobody had time.

Then we pointed an LLM at the problem — and it worked better than expected.

---

## The Scale of the Problem

Our data lake had grown organically over 3 years:

```
Total tables in Glue Catalog: 847
Tables with descriptions: 312 (37%)
Tables with column comments: 189 (22%)
Tables with NO documentation: 435 (51%)
Tables where the original creator has LEFT: 280+
```

Manually documenting 400 tables at ~30 minutes each = 200 hours of pure grunt work.

Nobody was going to do that. Ever. It would sit in the backlog until the heat death of the universe.

---

## The AI Documentation Pipeline

Here's what we built:

```python
# catalog_documenter.py — AI-powered table documentation
class TableDocumenter:
    def __init__(self, glue_client, bedrock_client):
        self.glue = glue_client
        self.bedrock = bedrock_client

    def gather_evidence(self, database, table_name):
        """Collect everything we CAN know about a table"""

        # 1. Schema analysis
        schema = self.glue.get_table(DatabaseName=database, Name=table_name)
        columns = schema['Table']['StorageDescriptor']['Columns']

        # 2. Sample data (first 100 rows via Athena)
        sample = self.query_athena(f"SELECT * FROM {database}.{table_name} LIMIT 100")

        # 3. Column statistics
        stats = self.get_column_stats(database, table_name)

        # 4. Upstream lineage (what writes to this table?)
        writers = self.find_writing_jobs(table_name)

        # 5. Downstream consumers (what reads from it?)
        readers = self.find_reading_jobs(table_name)

        # 6. Naming pattern analysis
        naming = self.analyze_naming_convention(table_name, columns)

        return {
            'schema': columns,
            'sample_data': sample,
            'statistics': stats,
            'writers': writers,
            'readers': readers,
            'naming': naming
        }
```

---

## The Prompt That Actually Works

Garbage in, garbage out. The prompt engineering mattered enormously:

```
[SYSTEM] You are a data catalog documentation specialist.
Generate table and column descriptions based on evidence.

RULES:
- State ONLY what evidence supports. Never guess.
- If uncertain, say "Likely represents X based on [evidence]"
- Use business language, not technical jargon
- Note data quality observations (NULLs, cardinality, patterns)
- Flag columns that might contain PII
- Keep descriptions under 2 sentences

[EVIDENCE]
Table: ar_stg.c_ar_customer_trx
Columns: customer_trx_id (BIGINT), trx_date (DATE), amount (DECIMAL),
         currency_code (STRING), vendor_id (BIGINT), invoice_num (STRING),
         dw_insert_dt (TIMESTAMP), dw_update_dt (TIMESTAMP)

Sample data: [5 representative rows]
Statistics: customer_trx_id is unique, currency_code has 12 distinct values
Writers: Airflow DAG 'ar_invoice_daily_load' writes daily at 06:00 UTC
Readers: 3 downstream jobs consume this table
Naming: 'ar' = Accounts Receivable, 'stg' = staging, 'c_' = current snapshot

[TASK] Generate a table description and individual column descriptions.
```

---

## What The AI Produced (Real Example)

**Table description:**
> Staging table containing current snapshot of Accounts Receivable customer transactions. Loaded daily from source ERP system. Each row represents one invoice or credit memo. Used as source for downstream AR analytics and reconciliation pipelines.

**Column descriptions:**
| Column | AI-Generated Description |
|--------|------------------------|
| customer_trx_id | Unique transaction identifier from source ERP. Primary key. |
| trx_date | Date the transaction was recorded in the source system. |
| amount | Transaction amount in original currency. Can be negative (credit memos). |
| currency_code | ISO 4217 currency code. 12 distinct values observed (EUR, GBP, USD dominant). |
| vendor_id | Foreign key to vendor dimension. Links to dim_vendor.vendor_id. |
| invoice_num | Human-readable invoice reference number. Not unique (versioned invoices share same number). |
| dw_insert_dt | Timestamp when row was first loaded into the data lake. System-generated. |
| dw_update_dt | Timestamp of last update. Used for incremental extraction watermark. |

Honestly? That's better than most human-written documentation I've seen.

---

## The Confidence Scoring System

Not all AI-generated descriptions are equal. We score confidence:

```python
def calculate_confidence(evidence, generated_description):
    score = 0.0

    # Strong evidence sources
    if evidence['writers']:  # We know what produces it
        score += 0.3
    if evidence['sample_data']:  # We can see actual values
        score += 0.2
    if evidence['statistics']:  # We know distributions
        score += 0.2
    if evidence['naming']['pattern_matched']:  # Name follows convention
        score += 0.15
    if evidence['readers']:  # We know what consumes it
        score += 0.15

    return score  # 0.0 to 1.0
```

| Confidence | Action |
|-----------|--------|
| > 0.8 | Auto-publish to catalog |
| 0.5 - 0.8 | Flag for light human review |
| < 0.5 | Requires manual review — evidence too thin |

---

## The Results

After 2 weeks of running the pipeline:

```
Tables processed: 435
Auto-documented (high confidence): 187 (43%)
Light review needed: 168 (39%)
Manual review needed: 80 (18%)

Human time spent: ~40 hours (vs. estimated 200 hours manual)
Accuracy (spot-checked 50 tables): 91% correct descriptions
```

The 9% errors were mostly:
- Confusing staging vs. curated semantics (table held derived data, not raw)
- Missing context on deprecated columns still in schema
- PII flags that were false positives (phone_number column that held internal extension codes)

---

## Lessons Learned

**1. Evidence quality > prompt quality.** The best prompt with no sample data produces garbage. Five rows of actual data beats a paragraph of instructions.

**2. Naming conventions are gold.** If your org uses consistent prefixes (`stg_`, `dim_`, `fact_`, `c_` for current, `h_` for history), the AI gets 80% right from the name alone.

**3. Don't auto-publish everything.** Our 0.8 confidence threshold was right. The 43% auto-published had zero complaints. The flagged-for-review ones had a 15% error rate that would have eroded trust.

**4. Run it continuously.** New tables get documented at creation time now. The backlog never grows again.

---

The embarrassing truth? AI didn't document our tables because it's brilliant. It documented them because it's PATIENT enough to read 400 schemas, look at sample data, and write 2 sentences per column.

That patience — that's what no human had. And that's a perfectly valid use of AI.

---

How do you handle documentation debt in your data catalog? Is your lake more documented or more "good luck"? 👇

---

#DataCatalog #DataDocumentation #GenAI #DataGovernance #DataEngineering

---

## DALL-E Image Prompt

A vast library with hundreds of unlabeled file cabinets stretching into the distance. In the foreground, a glowing AI assistant robot methodically opens each drawer, reads the contents, and attaches a neatly printed label. Behind it, dozens of newly-labeled drawers glow green. Navy and amber color scheme, warm lighting, satisfying sense of order emerging from chaos.

---

## Interview Q&A

**Q: You have 400 undocumented tables in your data lake. How would you approach documenting them systematically?**

A: AI-assisted documentation pipeline. For each table, gather evidence: schema, sample data (100 rows via Athena), column statistics, upstream/downstream lineage from job code, and naming convention patterns. Feed all evidence to an LLM with strict rules — describe only what evidence supports, flag uncertainty, note PII risk. Score confidence based on evidence strength. Auto-publish high-confidence descriptions (>0.8), flag medium for light review, queue low-confidence for manual documentation. This reduced 200 hours of manual work to 40 hours while maintaining 91% accuracy. Key insight: evidence quality matters more than prompt engineering.

**Q: How do you ensure AI-generated documentation stays accurate as tables evolve?**

A: Continuous validation loop. Schema change detection triggers re-documentation — if columns are added, removed, or types change, the description is re-generated with fresh evidence. Weekly drift detection compares actual column statistics against what the description claims (e.g., if description says "12 distinct currencies" but now there are 25, flag for update). Version history on descriptions so you can see what changed and when. And a feedback mechanism: consumers can mark a description as "inaccurate" which queues it for re-evaluation with fresh sample data.

**Q: What are the risks of using AI to generate data documentation, and how do you mitigate them?**

A: Three main risks. First, hallucinated business context — AI might infer "this is a revenue table" when it's actually a test fixture. Mitigation: confidence scoring + never auto-publishing without strong evidence from lineage and sample data. Second, stale documentation — auto-generated descriptions that become wrong as pipelines evolve. Mitigation: schema change triggers + periodic re-validation against live statistics. Third, false confidence — teams trusting AI descriptions that are subtly wrong (e.g., "primary key" when duplicates exist). Mitigation: include evidence source in the description metadata so readers can assess trustworthiness, and run automated DQ checks against documented constraints.

---
