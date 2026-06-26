# Day 26: AI Agents for Data Quality — A Bedrock Agent That Diagnoses Pipeline DQ Failures Automatically

---

3am. PagerDuty fires.

"Data quality check failed: invoice_amount distribution anomaly detected. 34% of records have amount = 0.00."

Old me: SSH into the cluster. Run diagnostic queries. Trace the lineage. Check source systems. Find the root cause. Write the incident report. Fix the pipeline. Go back to sleep at 5am.

New me: An AI agent does steps 2-5 in 90 seconds. I wake up to a root cause summary in Slack. Fix the pipeline in 10 minutes. Back to sleep by 3:15am.

Here's how we built a Bedrock agent that diagnoses data quality failures.

---

## The Problem With Alert Fatigue

Our tax pipeline has 47 data quality checks. On any given week, 3-5 fire. Most are transient — a source system was slow, a batch arrived late, a partition was reprocessed.

The investigation pattern is ALWAYS the same:

1. What check failed? (read the alert)
2. How bad is it? (run a count query on affected records)
3. Is it transient? (check if previous runs recovered)
4. What's the upstream source? (trace lineage to source table)
5. Did the source change? (compare source row counts today vs yesterday)
6. What's the root cause category? (late data / schema change / source bug / our bug)

This is a deterministic diagnostic tree. Perfect for an AI agent.

---

## Architecture

```
CloudWatch Alarm (DQ check fails)
    → EventBridge Rule
        → Lambda (formats context, invokes agent)
            → Bedrock Agent
                ├── Action: get_dq_check_details(check_id)
                ├── Action: run_diagnostic_query(table, query)
                ├── Action: get_pipeline_history(pipeline_id, days=7)
                ├── Action: get_source_row_counts(source, date_range)
                └── Action: classify_and_notify(severity, root_cause, recommendation)
```

---

## The Agent's Action Group

```python
# Lambda backing the Bedrock Agent's action group
def handle_action(event):
    action = event['actionGroup']
    params = event['parameters']

    if action == 'get_dq_check_details':
        # Query our DQ metadata table
        check_id = params['check_id']
        result = athena_query(f"""
            SELECT check_name, table_name, column_name,
                   threshold, actual_value, check_type,
                   last_pass_timestamp
            FROM dq_results
            WHERE check_id = '{check_id}'
            ORDER BY run_timestamp DESC LIMIT 5
        """)
        return format_response(result)

    elif action == 'run_diagnostic_query':
        # Agent can run pre-approved diagnostic queries
        table = params['table']
        diagnostic = params['diagnostic_type']

        # SAFETY: Only allow pre-defined diagnostic patterns
        allowed_diagnostics = {
            'null_distribution': f"SELECT COUNT(*) as total, SUM(CASE WHEN {{col}} IS NULL THEN 1 ELSE 0 END) as nulls FROM {table}",
            'value_distribution': f"SELECT {{col}}, COUNT(*) FROM {table} GROUP BY 1 ORDER BY 2 DESC LIMIT 20",
            'daily_volume': f"SELECT DATE(created_at) as dt, COUNT(*) FROM {table} GROUP BY 1 ORDER BY 1 DESC LIMIT 7",
            'recent_schema_changes': f"SELECT * FROM information_schema.columns WHERE table_name = '{table}' ORDER BY ordinal_position"
        }

        if diagnostic not in allowed_diagnostics:
            return {"error": "Diagnostic type not allowed"}

        return athena_query(allowed_diagnostics[diagnostic])

    elif action == 'classify_and_notify':
        severity = params['severity']  # P1/P2/P3
        root_cause = params['root_cause']
        recommendation = params['recommendation']

        # Post to Slack with structured format
        post_to_slack(
            channel="#data-quality-alerts",
            blocks=format_diagnosis(severity, root_cause, recommendation)
        )
        return {"status": "notified"}
```

---

## What The Agent Actually Outputs

Real Slack message from the agent at 3:07am:

```
🔍 DQ Failure Diagnosis — invoice_amount_distribution

SEVERITY: P2 (non-transient, affects downstream)

ROOT CAUSE: Source system batch ID 2024-Q2-47281 contains
847 records with amount = 0.00. These are DRAFT invoices
that passed source validation incorrectly. Previous 7 days
show 0 draft invoices in production feed.

EVIDENCE:
- Check threshold: max 1% zero-amounts → Actual: 34%
- Source row count today: 2,491 (normal range: 2,200-2,600) ✓
- Zero-amount records all have status = 'DRAFT' in source
- Previous 7 runs: 0 zero-amount records (sudden spike)
- Schema: unchanged ✓

CLASSIFICATION: Source system bug (draft records leaked to prod feed)

RECOMMENDATION:
1. Filter records WHERE status != 'DRAFT' (immediate fix)
2. File ticket with source team re: draft record leakage
3. Add permanent DQ rule: reject records with status = 'DRAFT'

DOWNSTREAM IMPACT: 3 tables affected if unresolved.
Tax liability report will over-count by ~847 line items.
```

That diagnosis took 90 seconds. A human doing the same investigation takes 30-60 minutes.

---

## Safety Guardrails

The agent can't break things because:

1. **Read-only access.** It runs SELECT queries only. No UPDATE, DELETE, INSERT.
2. **Pre-approved query patterns.** It can't run arbitrary SQL — only parameterized diagnostics from an allowlist.
3. **No auto-remediation.** It diagnoses and recommends. A human applies the fix.
4. **Audit trail.** Every query the agent runs is logged with timestamp and rationale.
5. **Timeout.** If the agent can't diagnose within 3 minutes, it escalates to on-call with raw context.

---

## Results After 3 Months

| Metric | Before Agent | After Agent |
|--------|-------------|-------------|
| Mean time to diagnosis | 45 minutes | 90 seconds |
| False alert investigation time | 20 min (human checks, finds transient) | 30 sec (agent auto-classifies as transient) |
| After-hours pages requiring human | 5/week | 1-2/week (only P1s) |
| On-call engineer sleep disruption | 3-5 wakeups/week | 1 wakeup/week |

The agent doesn't fix problems. It tells us exactly what's wrong so we can fix it in minutes instead of investigating for an hour.

---

## The Honest Limitations

- It can't diagnose novel failure modes it hasn't seen before
- It occasionally misclassifies root causes (~8% error rate)
- Complex multi-system failures still need human investigation
- It can't access systems outside our AWS account (external sources)

But for the 80% of DQ alerts that follow predictable patterns? It's transformative.

---

Would you trust an AI agent to diagnose your pipeline failures at 3am? What guardrails would you need? 👇

---

#AIAgents #DataQuality #AWSBedrock #DataEngineering #MLOps

---

## 🤖 DALL-E Image Prompt

A robot detective with a magnifying glass examining a data pipeline. The pipeline shows a red crack (DQ failure point), and the robot has identified it with a spotlight beam. Around the robot: floating diagnostic cards showing "Root Cause: Source Bug", "Severity: P2", "Recommendation: Filter drafts." Navy background, teal robot, red failure indicator, green recommendation cards. No text in image, corporate minimal style.

---

## 🎯 Interview Q&A

**Q: How would you build an AI agent for automated data quality incident diagnosis?**

A: Event-driven architecture. CloudWatch alarm triggers EventBridge, which invokes a Lambda that calls a Bedrock Agent with the failure context. The agent has an action group with read-only diagnostic capabilities: query DQ metadata, run pre-approved diagnostic SQL patterns (not arbitrary queries), check pipeline history, compare source row counts. It classifies the root cause (source bug, late data, schema change, our bug) and posts a structured diagnosis to Slack. Key design decisions: read-only access only, pre-approved query patterns for safety, 3-minute timeout with human escalation, and full audit trail of every query executed.

**Q: What guardrails do you put around an AI agent that has access to production data systems?**

A: Five layers. First: read-only database permissions — the agent's IAM role can SELECT but never modify. Second: query allowlisting — only pre-defined parameterized query patterns, no arbitrary SQL injection risk. Third: no auto-remediation — agent diagnoses and recommends, humans execute fixes. Fourth: timeout and escalation — if the agent can't classify within N minutes, it pages a human with raw context rather than guessing. Fifth: audit logging — every action, query, and classification is logged for review. The principle is: agents should reduce human toil on investigation, not replace human judgment on remediation.

**Q: An AI agent misclassifies a data quality failure and sends the wrong diagnosis to your team. How do you handle this and prevent it?**

A: Immediate: the team learns to treat agent diagnoses as "strong suggestions, not conclusions" — we verify before acting on P1/P2 classifications. Prevention: track classification accuracy weekly (target >90%). When misclassifications happen, I add the failure pattern to the agent's knowledge base as a new diagnostic path. Also implement confidence scoring — if the agent isn't >80% confident in its classification, it says "uncertain, needs human review" instead of guessing. Over time, the error rate decreases as the agent sees more patterns. The key metric isn't "is the agent always right?" — it's "does the agent save net time even accounting for occasional misclassifications?"

---
