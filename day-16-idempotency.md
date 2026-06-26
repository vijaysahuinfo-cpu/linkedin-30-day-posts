# Day 16: The €2.3M Duplicate VAT Payment — Why Idempotency Isn't Optional

---

A retry. That's all it was. A single HTTP retry.

Our payment service timed out calling the tax authority's API. The orchestrator retried. Both requests went through.

We paid €2.3M in VAT. Twice.

On a Friday evening. The authority's refund process? 6-8 weeks. Manual paper form.

Here's how we made sure this never happened again.

---

## What Actually Happened

The flow was simple:

```
Airflow DAG → Calculate VAT liability → Generate XML filing → POST to tax authority API
```

The POST succeeded on the authority's side (they debited our account), but the HTTP response timed out at 30 seconds. Our retry logic saw "no 200 response" and fired again.

The authority's system? No duplicate detection. They happily accepted both payments.

€2.3M sitting in a government account we couldn't touch for two months. Our CFO's exact words: "How is this even possible in 2025?"

Fair question.

---

## The Root Cause: Retry Without Idempotency

Our retry logic was:

```python
# THE BROKEN VERSION
for attempt in range(3):
    try:
        response = requests.post(
            TAX_AUTHORITY_URL,
            data=filing_xml,
            timeout=30
        )
        if response.status_code == 200:
            return response
    except requests.Timeout:
        logger.warning(f"Timeout, retry {attempt + 1}")
        continue

raise PaymentFailedException("All retries exhausted")
```

The problem: every retry sends the SAME payload with NO way for the receiver to know it's a duplicate. The tax authority treats each POST as a new payment instruction.

---

## The Fix: Idempotency Keys + Local State Machine

```python
import hashlib
from datetime import datetime

def generate_idempotency_key(entity_id: str, period: str, amount: Decimal) -> str:
    """Deterministic key from business attributes — same input = same key always."""
    raw = f"{entity_id}|{period}|{amount}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]

def submit_vat_payment(entity_id: str, period: str, amount: Decimal):
    idempotency_key = generate_idempotency_key(entity_id, period, amount)

    # Check local state first — have we already submitted this?
    existing = db.query(
        "SELECT status, authority_ref FROM payments WHERE idempotency_key = %s",
        (idempotency_key,)
    )

    if existing and existing.status == "CONFIRMED":
        logger.info(f"Already confirmed: {existing.authority_ref}")
        return existing.authority_ref

    if existing and existing.status == "SUBMITTED":
        # We submitted but never got confirmation — check with authority
        return reconcile_with_authority(idempotency_key, existing)

    # First attempt — record BEFORE sending
    db.execute(
        "INSERT INTO payments (idempotency_key, status, amount, submitted_at) "
        "VALUES (%s, 'SUBMITTED', %s, %s)",
        (idempotency_key, amount, datetime.utcnow())
    )

    # Now send with idempotency key in header
    response = requests.post(
        TAX_AUTHORITY_URL,
        data=filing_xml,
        headers={"X-Idempotency-Key": idempotency_key},
        timeout=30
    )

    if response.status_code == 200:
        db.execute(
            "UPDATE payments SET status = 'CONFIRMED', authority_ref = %s "
            "WHERE idempotency_key = %s",
            (response.json()["reference"], idempotency_key)
        )

    return response
```

---

## The Three Layers of Idempotency We Implemented

### Layer 1: Deterministic Keys

The idempotency key is derived from BUSINESS attributes (entity + period + amount), NOT from timestamps or UUIDs. Same business event = same key = same outcome regardless of how many times you retry.

### Layer 2: Local State Machine

Before calling any external API:
1. Check if we've already sent this exact request
2. If yes + confirmed → return cached result
3. If yes + unconfirmed → reconcile (don't resend blindly)
4. If no → record intent, THEN send

This handles the case where the external system doesn't support idempotency keys.

### Layer 3: Reconciliation Jobs

A daily DAG that:
- Pulls our "SUBMITTED" records
- Pulls the authority's statement of received payments
- Matches them
- Flags any mismatches for manual review

```python
def reconcile_payments():
    """Daily safety net — catches anything the real-time flow missed."""
    our_submitted = get_submitted_payments(last_24h=True)
    authority_received = fetch_authority_statement()

    for payment in our_submitted:
        match = authority_received.get(payment.idempotency_key)
        if match:
            update_status(payment, "CONFIRMED", match.reference)
        elif payment.submitted_at < (now() - timedelta(hours=4)):
            # Submitted 4+ hours ago with no match — likely failed silently
            flag_for_review(payment, "NO_AUTHORITY_MATCH")
```

---

## The Broader Pattern: Idempotency in Data Pipelines

This isn't just about API calls. The same principle applies to your Spark jobs:

| Operation | Non-Idempotent (Dangerous) | Idempotent (Safe) |
|-----------|---------------------------|-------------------|
| Write records | INSERT (creates duplicates on retry) | MERGE on business key |
| Update counter | `counter += batch_count` | `counter = SELECT COUNT(*)` |
| Send notification | Fire-and-forget | Check sent_notifications table first |
| File S3 data | Write to timestamped path | Write to deterministic path (overwrite safe) |

---

## The Mindset Shift

Think about it this way: in distributed systems, EVERY operation will be retried eventually. Networks fail. Pods restart. Timeouts happen.

The question isn't "will this be called twice?" It's "WHEN this is called twice, what happens?"

If the answer is "duplicate payment" or "double-counted revenue" — you have a ticking time bomb.

---

After the €2.3M incident, we audited every single external API call in our platform. Found 7 more places where a retry could cause real financial damage. Fixed all of them in one sprint.

What's the most expensive duplicate you've seen caused by a retry? I'm curious if anyone's beaten our €2.3M record... 👇

---

#Idempotency #DataEngineering #DistributedSystems #Fintech #SoftwareArchitecture

---

## 🤖 DALL-E Image Prompt

A visual metaphor showing two identical arrows hitting a shield/gateway, but only one passes through to the target (a payment icon). The second arrow bounces back with a "duplicate detected" indicator. Clean tech style with navy blue, orange warning colors, and green success path. Isometric 3D, minimal, no text, corporate tech aesthetic.

---

## 🎯 Interview Q&A

**Q: How do you ensure idempotency in a data pipeline that calls external APIs?**

A: Three layers. First, generate deterministic idempotency keys from business attributes (entity + period + amount) — not UUIDs or timestamps. Second, maintain a local state machine: record intent BEFORE the API call, check state BEFORE retrying. If already submitted, reconcile instead of resending. Third, run daily reconciliation jobs that match your submitted records against the external system's confirmations to catch any edge cases the real-time flow missed.

**Q: What's the difference between idempotency at the API level vs the data pipeline level?**

A: At the API level, it means the same request with the same key produces the same result (no side effects on retry). At the pipeline level, it means re-running a DAG or Spark job on the same input produces identical output — no duplicate records, no double-counted metrics. Implementation differs: APIs use idempotency key headers + server-side dedup; pipelines use MERGE/upsert on natural keys, deterministic output paths, and watermark tracking to avoid reprocessing committed data.

**Q: How would you handle the case where an external system doesn't support idempotency keys?**

A: You build it yourself on your side. Before calling: check your local "outbox" table for a matching business key. If found and confirmed, return cached result. If found but unconfirmed, query the external system's status endpoint (if available) before retrying. If not found, record the intent locally, then call. After: run reconciliation against the external system's statements/reports to catch any discrepancies. The key insight: YOU own the deduplication, not the external system.

---
