# Day 24: Technical Debt in Data Engineering — We Built Custom Lineage for 6 Months When OpenMetadata Took 2 Weeks

---

I spent 6 months building a custom data lineage tool.

Column-level tracking. DAG visualization. Impact analysis. Slack alerts when upstream changes.

It was elegant. It was comprehensive. It was completely unnecessary.

Two months after we shipped it, a teammate spun up OpenMetadata in 2 weeks and it did 80% of what our custom tool did. With a UI. With API support. With an active community fixing bugs we were still discovering.

Here's what I learned about the most expensive form of technical debt in data engineering: building things that already exist.

---

## What We Built (The Custom Monster)

The requirement was simple: "We need to know which downstream tables break when an upstream column changes."

Our solution:

```python
# Custom lineage parser — parsed Spark SQL plans
class LineageExtractor:
    def extract_from_spark_plan(self, logical_plan):
        """Parse Spark's analyzed logical plan to extract column-level lineage."""
        sources = self._find_source_relations(logical_plan)
        targets = self._find_target_relations(logical_plan)
        transformations = self._map_column_expressions(logical_plan)
        return LineageGraph(sources, targets, transformations)

    def _map_column_expressions(self, plan):
        """Walk the expression tree to trace column A → column B."""
        # 847 lines of recursive expression parsing
        # Handles: aliases, CASE WHEN, UDFs, window functions,
        # subqueries, CTEs, lateral views, explode...
        pass
```

Plus:
- A custom graph database (Neo4j) for storing relationships
- A Flask API for querying lineage
- A React frontend for visualization
- A Slack bot for impact notifications
- An Airflow operator to capture lineage on each DAG run

Total: ~12,000 lines of code. 6 months of my time. 3 months of a frontend engineer.

---

## What Actually Happened

Month 1: Works for simple SELECT...FROM...WHERE queries. Team impressed.

Month 3: Doesn't handle UNION ALL, window functions, or CTEs correctly. I'm deep in Spark internals debugging expression tree traversal.

Month 5: Handles 90% of our SQL patterns. But the remaining 10% includes our most complex financial reconciliation queries — the ones that MOST need lineage.

Month 7: A teammate says, "Hey, have you seen OpenMetadata? They have column-level lineage."

---

## The 2-Week Alternative

```bash
# Week 1: Deploy OpenMetadata
docker-compose -f docker-compose.yml up -d

# Configure Glue connector
# Configure Airflow connector
# Configure Redshift connector

# Week 2: Fine-tune and validate
# - Verify lineage accuracy on 5 critical pipelines
# - Set up ingestion schedules
# - Configure Slack alerts via webhooks
```

What OpenMetadata gave us out of the box:
- Column-level lineage from Glue catalog parsing
- Airflow DAG integration (shows DAG → table relationships)
- Impact analysis UI ("what breaks if I change this column?")
- Data discovery and documentation
- Ownership and tagging
- API for programmatic access

What it DIDN'T do:
- Spark expression-level tracking (our custom tool was better here)
- Real-time lineage capture during job execution
- Custom notification rules based on business priority

---

## The Math That Hurts

| Metric | Custom Tool | OpenMetadata |
|--------|-------------|--------------|
| Time to initial value | 6 months | 2 weeks |
| Engineering cost | ~9 person-months | ~0.5 person-months |
| Feature coverage | 90% of OUR patterns | 80% of general patterns |
| Maintenance burden | 2-3 hrs/week (me) | Community-maintained |
| Bus factor | 1 (me) | Open source community |
| Documentation | My Confluence pages | Official docs + community |

We spent 9x the effort for 10% more coverage. And that 10% was diminishing — OpenMetadata kept shipping features we'd hand-coded.

---

## Why We Built It Anyway (The Real Reasons)

Being honest with myself:

1. **It was technically interesting.** Parsing Spark logical plans is genuinely hard and intellectually satisfying.
2. **I didn't research alternatives first.** Started building before spending a week evaluating what existed.
3. **Scope crept.** Started as "simple lineage extraction," became "full observability platform."
4. **Nobody asked "should we build this?"** The question was always "how should we build this?"

---

## The Framework I Use Now

Before building anything custom, I run through this checklist:

```
[ ] Have I spent 2 full days evaluating existing tools?
[ ] Is our use case genuinely unique, or do we just THINK it is?
[ ] If I build custom, who maintains it when I leave?
[ ] Does the 80% solution from an existing tool let us
    ship value 6 months earlier?
[ ] Am I building this because the team needs it,
    or because I want to build it?
```

If I can't answer "genuinely unique" on question 2 with specific examples, I don't build custom.

---

## The Lesson

Technical debt in data engineering isn't just messy code. It's also the code that shouldn't exist at all.

The best code you'll ever write is the code you don't write — replaced by a well-chosen tool that someone else maintains, someone else improves, and someone else fixes at 2am.

Build custom only where your competitive advantage lives. For everything else, there's probably an open-source project with 200 contributors who collectively know more about the problem than you do alone.

---

What's the most expensive "built it ourselves" mistake you've seen on a data team? Was there an existing solution you discovered too late? 👇

---

#TechnicalDebt #DataEngineering #OpenMetadata #BuildVsBuy #DataLineage

---

## 🤖 DALL-E Image Prompt

Split-screen illustration: left side shows a single exhausted developer surrounded by towering stacks of code (12,000 lines, tangled wires, complex diagrams); right side shows a team calmly using a clean, pre-built dashboard with simple connectors. A clock above shows "6 months" on the left and "2 weeks" on the right. Navy background, warm orange for custom effort, cool green for efficient solution. No text, corporate minimal style.

---

## 🎯 Interview Q&A

**Q: How do you decide between building a custom data tool vs. adopting an open-source solution?**

A: I use a 4-part framework. First: is our requirement genuinely unique? If 80% of the need is standard (metadata, lineage, quality), use existing tools. Second: maintenance math — who maintains custom code when the builder leaves? Third: time-to-value — if an existing tool gets us 80% in 2 weeks vs. 100% in 6 months, ship the 80% and build the 20% as extensions. Fourth: community trajectory — is the open-source project actively maintained with a roadmap that covers our remaining gaps? I default to "adopt" unless I can prove uniqueness with specific examples.

**Q: You chose an open-source metadata tool. 6 months later, it doesn't support a critical feature you need. What do you do?**

A: Three options in order of preference. First: contribute the feature upstream — submit a PR, get it into the mainline. We benefit, community benefits, maintenance is shared. Second: build a lightweight extension that integrates with the tool's API — our custom logic sits alongside it, not replacing it. Third (last resort): fork and maintain locally, but only if the gap is critical AND the project is stagnant. The key anti-pattern is abandoning the tool entirely and starting from scratch — that resets the build-vs-buy clock.

**Q: How do you manage technical debt in data pipelines specifically? How is it different from application tech debt?**

A: Data tech debt has a unique characteristic: it compounds silently. Application debt causes errors users report. Data debt causes incorrect results nobody notices for weeks. My approach: quarterly "pipeline health reviews" where we audit — are there custom scripts doing what managed services now offer? Are there hardcoded transformations that should be config-driven? Are there single-maintainer components? I prioritize debt by blast radius (how many downstream consumers) times detection latency (how long until someone notices if it breaks). High blast radius + high latency = fix first.

---
