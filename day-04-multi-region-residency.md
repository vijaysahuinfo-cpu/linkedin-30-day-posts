# Day 4: Multi-Region Data Replication Under Strict Regulatory Boundaries

---

India's tax data cannot leave India.
EU's tax data cannot leave the EU.
Brazil's tax data cannot leave Brazil.

But our Global Tax Director wants ONE dashboard showing total liability across all 14 countries.

"Just replicate everything centrally."

That's literally illegal. Here's how we solved the impossible.

---

## The Backstory

I remember the meeting where this requirement dropped. Our CTO was on the call. The Global Tax Director said:

"I need to see consolidated tax liability across all entities. One number. Real-time. Every morning before the London office opens."

Our architect started sketching cross-region replication. I raised my hand.

"We can't move Indian invoice data to Ireland. DPDPA Section 16. We also can't move EU data to the US — Schrems II killed that."

Silence.

"So... how?"

That became my project for the next 3 months.

---

## The Regulatory Landscape (Real Constraints)

| Country | Law | What It Means |
|---------|-----|---------------|
| 🇮🇳 India | DPDPA 2023 | Personal financial data must stay on Indian servers |
| 🇪🇺 EU | GDPR + Schrems II | Data transfer to non-adequate countries prohibited without SCCs |
| 🇧🇷 Brazil | LGPD | Similar to GDPR — local storage mandated for certain categories |
| 🇸🇦 Saudi Arabia | PDPL | Financial services data must be stored locally |
| 🇮🇩 Indonesia | PDP Law | Data localization for public service data |

These aren't suggestions. They're laws with teeth. Violations = 4% of global revenue as fine.

---

## The Solution: Federated Aggregation Push

The insight: **Regulators care about granular PII staying local. They don't care about aggregated, anonymized statistics crossing borders.**

```
Region: ap-south-1 (India)        Region: eu-west-1 (EU)
┌────────────────────────┐       ┌────────────────────────┐
│ FULL DATA (PII, invoices,│     │ FULL DATA (PII, invoices,│
│ customer names, PANs)    │     │ customer names, VAT IDs) │
│ NEVER leaves this region │     │ NEVER leaves this region │
└──────────┬─────────────┘       └──────────┬─────────────┘
           │ Aggregation DAG                  │ Aggregation DAG
           ▼                                  ▼
┌────────────────────────────────────────────────────────────┐
│              Global Region: us-east-1                       │
│  fact_global_tax_summary                                   │
│  (country, entity_code, tax_type, period, amount_USD)      │
│                                                            │
│  ❌ NO customer names  ❌ NO invoice numbers               │
│  ❌ NO PAN/VAT IDs     ❌ NO transaction-level records     │
│  ✅ ONLY pre-aggregated amounts by country + entity        │
└────────────────────────────────────────────────────────────┘
```

---

## Implementation Details That Mattered

**1. Data Classification Tags (Lake Formation)**

Every column in our catalog has a tag:
- `pii: true/false`
- `residency: local-only / aggregate-ok / public`
- `sensitivity: high / medium / low`

Any cross-region Spark job that tries to SELECT a `residency: local-only` column? Denied at the catalog level. Not at code review. Not by policy. By infrastructure.

**2. Regional DAG Ownership**

Each country's aggregation DAG is owned by the local team. They decide what gets pushed to global. This isn't just technical — it's political. The India team trusts the system because THEY control what leaves.

**3. Legal Review Gate**

Adding a new dimension to the global table requires legal sign-off. When product asked "can we add customer_segment to the global view?" — legal reviewed it, confirmed it's non-PII, and approved in 2 days.

**4. Aggregation Threshold**

We never push data where any single aggregation bucket has fewer than 5 entities. This prevents re-identification attacks. (If only one company in India had tax_type = "digital_services", that aggregate IS the company's data.)

---

## The Global Dashboard (What the Tax Director Actually Sees)

```
┌──────────────────────────────────────────────┐
│  GLOBAL TAX LIABILITY — Q2 2024              │
│                                              │
│  India (5 entities)      ₹340Cr  ($40.8M)   │
│  EU (8 entities)         €28.4M  ($30.7M)   │
│  Brazil (3 entities)     R$95M   ($18.2M)   │
│  Saudi Arabia (2 entities) SAR 12M ($3.2M)  │
│  ─────────────────────────────────────────   │
│  TOTAL                            $92.9M     │
│                                              │
│  ⚠️ This view contains AGGREGATED data only │
│  For transaction detail, access regional     │
│  dashboards with appropriate clearance.      │
└──────────────────────────────────────────────┘
```

The Tax Director got exactly what she needed. Zero laws broken.

---

## The Lesson

Data residency isn't a networking problem — it's a data modeling problem.

Design your schema so that aggregates are meaningful without PII, and you can build global views without breaking a single law.

---

How does your team handle multi-region data residency? Federated queries, aggregate push, or something else?

I'm genuinely curious — every company I talk to has a different (often messy) solution. 👇

---

#DataGovernance #GDPR #DataResidency #DataEngineering #CloudArchitecture

---

## 🤖 DALL-E Image Prompt

A world map illustration in clean corporate tech style showing three regional data centers (India, EU, Brazil) as glowing secure vault icons. Thin purple arrows (representing aggregates only) flow from each vault to a central global dashboard icon in the US. Each regional vault has a shield/lock icon and thick data arrows staying WITHIN the region. Color palette: deep navy map background, teal regional highlights, purple connection lines, gold dashboard glow, clean white frame. Minimal, professional, no text.

---

## 🎯 Interview Q&A

**Q: How would you handle data residency requirements in a multi-region data platform?**

A: I use the "federated aggregation push" pattern. Granular PII stays in the local region — enforced by catalog-level access controls (Lake Formation column tags), not just policy. Only pre-aggregated, anonymized summaries cross borders to a global reporting layer. Each region owns its aggregation DAG. Legal reviews any new dimension before it's added to the global schema. Infrastructure enforces what policy mandates.

**Q: What's the difference between data residency and data sovereignty?**

A: Residency = where data is stored physically (must be in India's AWS region). Sovereignty = which country's laws govern the data regardless of location (EU's GDPR applies to EU citizens' data even if processed elsewhere). In practice, most regulated companies solve both by keeping data in-region — it satisfies residency AND avoids cross-border sovereignty conflicts.

**Q: How do you prevent re-identification in aggregated datasets?**

A: k-anonymity principle — never publish an aggregate where fewer than k entities contribute (we use k=5). If only one company in a country has a specific tax type, that aggregate IS that company's data. Also: suppress small counts, add noise to very small groups, and have legal review any new aggregation dimension for re-identification risk.

---
