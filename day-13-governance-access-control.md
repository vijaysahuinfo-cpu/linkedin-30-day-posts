# Day 13: Lake Formation — Column & Row-Level Security That Stopped a ₹14 Lakh GDPR Fine

---

"Vijay, the marketing team can see customer Aadhaar numbers in the analytics table."

My stomach dropped. Our `customer_master` table had 2.3 million rows with PII columns: aadhaar_number, pan_number, bank_account, phone_number. And 47 analysts across 6 teams had SELECT * access because we'd given them table-level permissions.

One of those analysts had exported 50,000 rows to a CSV for a "quick analysis." That CSV was now sitting on a shared drive.

We had 72 hours to prove we had access controls in place — or face a DPDPA (Digital Personal Data Protection Act) violation notice.

---

## The Problem With Table-Level Security

In traditional data lakes, access control is binary: you either have access to a table or you don't.

```
GRANT SELECT ON TABLE customer_master TO marketing_analysts
```

This gives marketing access to ALL columns including:
- `customer_name` ✅ (they need this)
- `email` ✅ (they need this)
- `purchase_history` ✅ (they need this)
- `aadhaar_number` ❌ (PII — they should NEVER see this)
- `pan_number` ❌ (PII — they should NEVER see this)
- `bank_account` ❌ (financial PII — absolutely not)

The workaround? Create views for each team. But we had 6 teams × 47 tables = 282 views to maintain. Every schema change meant updating dozens of views. It was unsustainable.

---

## Lake Formation Column-Level Security

AWS Lake Formation lets you grant access at the column level:

```python
import boto3

lf = boto3.client('lakeformation')

# Marketing team: can see customer info, NOT PII
lf.grant_permissions(
    Principal={'DataLakePrincipal': {'DataLakePrincipalIdentifier': 'arn:aws:iam::477322658813:role/MarketingAnalystRole'}},
    Resource={
        'TableWithColumns': {
            'DatabaseName': 'curated',
            'Name': 'customer_master',
            'ColumnNames': ['customer_id', 'customer_name', 'email', 'city', 'state', 'purchase_history', 'segment']
        }
    },
    Permissions=['SELECT']
)

# Compliance team: can see everything (they handle PII for audits)
lf.grant_permissions(
    Principal={'DataLakePrincipal': {'DataLakePrincipalIdentifier': 'arn:aws:iam::477322658813:role/ComplianceTeamRole'}},
    Resource={
        'Table': {
            'DatabaseName': 'curated',
            'Name': 'customer_master'
        }
    },
    Permissions=['SELECT']
)
```

When a marketing analyst runs `SELECT * FROM customer_master`, they get 7 columns. Aadhaar, PAN, bank_account are invisible — not masked, not null, literally absent from the result set.

---

## Row-Level Security: The Tax Jurisdiction Problem

Column-level solved the PII problem. But we had another issue.

Our EU tax team should only see European entities. Our India tax team should only see Indian entities. Both query the same `tax_transactions` table.

Without row-level security, the India team could see German VAT calculations (which they shouldn't, for regulatory segregation reasons).

```python
# Row filter for EU team: only see EU jurisdictions
lf.create_data_cells_filter(
    TableData={
        'TableCatalogId': '477322658813',
        'DatabaseName': 'curated',
        'TableName': 'tax_transactions',
        'Name': 'eu_only_filter',
        'RowFilter': {
            'FilterExpression': "tax_jurisdiction IN ('DE', 'FR', 'NL', 'SE', 'BE', 'IT', 'ES')"
        },
        'ColumnNames': ['transaction_id', 'entity_code', 'tax_jurisdiction', 'tax_amount', 'invoice_date', 'filing_status']
    }
)

# Grant with the filter applied
lf.grant_permissions(
    Principal={'DataLakePrincipal': {'DataLakePrincipalIdentifier': 'arn:aws:iam::477322658813:role/EUTaxTeamRole'}},
    Resource={
        'DataCellsFilter': {
            'TableCatalogId': '477322658813',
            'DatabaseName': 'curated',
            'TableName': 'tax_transactions',
            'Name': 'eu_only_filter'
        }
    },
    Permissions=['SELECT']
)
```

Now when the EU team queries `tax_transactions`:
- They see only rows where `tax_jurisdiction` is EU
- They see only the 6 columns listed (not `customer_bank_details` or `internal_notes`)
- Combined: column-level + row-level in one grant

---

## Tag-Based Access Control (The Scalable Way)

Granting per-table, per-team doesn't scale. With 47 tables and 6 teams, that's potentially 282 permission grants to manage.

Lake Formation tags solve this:

```python
# Create classification tags
lf.create_lf_tag(TagKey='sensitivity', TagValues=['public', 'internal', 'pii', 'restricted'])
lf.create_lf_tag(TagKey='domain', TagValues=['tax-eu', 'tax-india', 'finance', 'marketing'])

# Tag columns
lf.add_lf_tags_to_resource(
    Resource={'TableWithColumns': {
        'DatabaseName': 'curated',
        'Name': 'customer_master',
        'ColumnNames': ['aadhaar_number', 'pan_number', 'bank_account']
    }},
    LFTags=[{'TagKey': 'sensitivity', 'TagValue': 'pii'}]
)

# Grant based on tags (applies to ALL current and FUTURE tables with these tags)
lf.grant_permissions(
    Principal={'DataLakePrincipal': {'DataLakePrincipalIdentifier': 'arn:aws:iam::477322658813:role/MarketingAnalystRole'}},
    Resource={
        'LFTagPolicy': {
            'ResourceType': 'TABLE',
            'Expression': [
                {'TagKey': 'sensitivity', 'TagValues': ['public', 'internal']},
                {'TagKey': 'domain', 'TagValues': ['marketing']}
            ]
        }
    },
    Permissions=['SELECT']
)
```

Now when someone adds a new table tagged `sensitivity=internal, domain=marketing`, the marketing team automatically gets access. No manual grant needed. When someone tags a new column as `pii`, it's automatically excluded from non-compliance roles.

---

## The Audit Response

Within 72 hours, we:
1. Applied column-level security to all 47 tables (PII columns excluded for non-compliance roles)
2. Applied row-level filters for jurisdictional segregation on 8 multi-region tables
3. Generated a Lake Formation access report showing exactly who can see what
4. Revoked the analyst's broad access and deleted the exported CSV

The compliance officer's response: "This is exactly what the DPDPA framework requires. Document this as your access control policy."

---

## The Takeaway

If your data lake has table-level permissions only, you have a ticking compliance bomb.

Every PII column visible to every analyst is a potential fine. Every cross-jurisdiction data leak is a regulatory violation waiting to happen.

Lake Formation's column + row + tag-based security isn't complex to implement. 47 tables took us 3 days. The fine it prevented? ₹14 lakhs minimum under DPDPA Section 18.

---

How do you handle fine-grained access in your data lake? Views? Row-level security? Something else? 👇

---

#DataGovernance #LakeFormation #DataSecurity #GDPR #DPDPA #DataEngineering #AWS

---

## 🤖 DALL-E Image Prompt

A security shield protecting a data table. The table shows some columns clearly visible (green glow) and others blocked/redacted (red lock icons). Multiple user role silhouettes surround the table, each with different colored access beams reaching only specific columns and rows. A tag/label system (like luggage tags) connects roles to data elements. Color palette: security blue/gray tones, green for allowed, red for blocked, corporate clean style, isometric perspective, no text.

---

## 🎯 Interview Q&A

**Q: How does Lake Formation column-level security differ from using views for access control?**

A: Views require creating and maintaining separate objects per team per table (N teams × M tables = N×M views). Schema changes require updating all dependent views. Lake Formation applies permissions at the catalog level — one permission grant per role covers all current and future queries. The analyst queries the real table name; restricted columns are silently excluded from results. It also integrates with Athena, Redshift Spectrum, and EMR without application changes. Most importantly, views can be bypassed by querying the underlying table directly; Lake Formation cannot.

**Q: Explain Lake Formation tag-based access control (LF-TBAC). When would you use it?**

A: LF-TBAC lets you attach classification tags (like `sensitivity=pii` or `domain=finance`) to databases, tables, and columns, then grant permissions based on tag expressions rather than specific resource names. Use it when: (1) you have many tables with similar access patterns; (2) new tables are created frequently and should auto-inherit permissions; (3) multiple teams need different slices of the same data. The key benefit is that tagging a new column as `pii` immediately excludes it from all non-compliance roles without any permission change. It scales from 10 tables to 10,000 tables with the same policy.

**Q: How would you implement multi-tenant data isolation in a shared data lake?**

A: Use Lake Formation data cell filters combining row-level and column-level restrictions. Create one physical table with a `tenant_id` or `jurisdiction` column. Define a data cells filter per tenant with a `FilterExpression` (e.g., `tenant_id = 'EU'`) and the specific columns that tenant can see. Grant the filter to the tenant's IAM role. Each tenant queries the same table but sees only their rows and their permitted columns. This avoids the anti-pattern of separate tables per tenant (which causes catalog explosion and complicates cross-tenant analytics for platform admins). Combine with tag-based access for auto-scaling as new tables are onboarded.

---