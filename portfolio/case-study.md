# Case Study: ERP-to-Cloud Integration Workflow

**Architect:** Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)  
**Context:** Integration foundation layer for cloud AI and analytics workloads  
**Audience:** Apple IS&T, Google Solutions Architect, Netflix Enterprise Systems, ERP Architect interviews

---

## The Business Problem

AI and cloud projects fail upstream of the model because the data pipeline is unreliable.

I have seen this pattern repeatedly: a team deploys a forecasting model, a demand-planning dashboard, or an inventory optimization service. The Azure architecture is sound. The model trains well on sample data. Then production arrives — and ERP data shows up late, duplicated, or missing the rows that matter most. The model does not fail loudly. It fails quietly, with wrong predictions that look plausible until someone compares them to the warehouse floor.

If ERP data does not get to the cloud cleanly, consistently, and with proper validation — every downstream AI project built on it inherits the problem.

This project is the **foundation layer** the rest of my portfolio depends on. Every cloud AI project I have built assumes data arrives from an operational system. This project makes that assumption explicit, deployable, and auditable.

---

## The Domain Credibility Argument

I spent three years inside Sage 100 running a regulated healthcare manufacturing operation. I know which tables hold inventory transactions. I know how purchase orders relate to receipts. I know why the `ModifiedDate` field is unreliable in certain ERP configurations — and what to do instead.

The `erp-data-model.md` document in this project is not sourced from vendor documentation. It is sourced from operational experience:

- Which columns have trailing whitespace from legacy entry
- When batch posting jobs backfill `DateUpdated` and break naive watermark logic
- How WMS double-posting creates business-duplicate transactions that pass primary key checks
- Which SQL exception queries caught Scanco integration failures before they reached production scheduling

In 2024, I led the Scanco/Sage 100 WMS integration. That implementation required exactly this kind of integration thinking: mapping the WMS data model to the ERP data model, validating that barcode scans updated the right tables, and building exception reports when they did not. I built SQL-based exception dashboards that operations ran daily. This project encodes that same discipline into a deployable integration architecture.

---

## What This Project Proves

| Capability | Evidence |
|------------|----------|
| **Integration architecture thinking** | Watermark-based incremental sync, staging promotion gates, error stores, retry with exponential backoff — not just moving data, but moving it reliably |
| **ERP domain depth** | Extractor designed around how Sage 100 data actually behaves — `DateUpdated` caveats, line-level PO/SO watermarks, WMS dedup rules |
| **Azure enterprise scale path** | Python prototype with explicit ADF mapping, Bicep templates, Event Grid for real-time paths, tumbling window triggers |
| **Operational observability** | Pipeline monitor with alert payloads, data quality checks before production promotion, JSONL audit log |
| **Failure-safe semantics** | Watermark never advances on failure; failed records preserved in error zone for triage |

---

## Architecture Highlights

1. **Watermark-based incremental extraction** — Delta sync protects ERP performance; watermark updates only after full pipeline success (idempotent retries)
2. **Staging zone validation gate** — Transformed data must pass quality checks before promotion to production zone
3. **Sage 100 event workaround** — `integration_outbox` table + polling gateway approximates event-driven behavior where native webhooks do not exist
4. **Five-entity canonical model** — inventory_transactions, purchase_orders, sales_orders, item_master, vendor_master mapped across Sage 100, NetSuite, SAP
5. **ADF enterprise upgrade path** — Every Python pipeline step maps to an ADF activity with tumbling window and event triggers documented

Full architecture: [`docs/integration-architecture.md`](../docs/integration-architecture.md)

---

## Interview Talk Track

**Interviewer:** *"How do you get data from a legacy ERP system into a cloud AI pipeline reliably?"*

**Dr. Gilliam:**

*"You start by accepting that the ERP was never designed for this job. Sage 100, SAP, Oracle — their tables are optimized for transactional processing, not analytical pipelines. The first thing I do is not write code. I map the data model from operational experience: which tables matter, how they relate, and where the dirty data hides.*

*For ongoing sync, I use watermark-based incremental extraction — not full load. You track the last successful extraction timestamp per table, pull only records modified since then, and paginate in batches so you do not spike ERP CPU during business hours. The critical rule: you update the watermark only after extract, validate, transform, load, and promote all succeed. If anything fails, the watermark stays put and the next run retries the same delta. That is idempotent recovery.*

*In Sage 100 specifically, I do not trust `DateUpdated` blindly. Batch posting jobs backfill dates. I use a 24-hour overlap window and deduplicate on primary key during staging. If the SQL Server team can enable CDC, that is better — but you design for what the ERP actually does, not what the manual says.*

*Before data reaches your AI pipeline, it passes through a staging zone with validation gates: null checks on keys, duplicate detection, business rule validation. Failed records go to an error store for operations to triage — the same exception dashboard thinking I built during the Scanco WMS integration.*

*For enterprise scale, this Python pipeline maps directly to Azure Data Factory: Copy Activity for extraction, Mapping Data Flow for transformation, Stored Procedure for watermark updates, tumbling window trigger every four hours. Real-time paths use an outbox table with SQL triggers — because Sage 100 does not have native webhooks — feeding Azure Event Grid.*

*The point is: the AI model is the visible part of the project. The integration layer is what makes it trustworthy. I have run the ERP. I know what breaks. This architecture is built for that reality."*

Extended talk track: [`interview-talk-track.md`](interview-talk-track.md)

---

## Target Role Alignment

| Role | What They Care About | How This Project Answers |
|------|---------------------|--------------------------|
| **Apple IS&T (Ops Technology)** | Reliable operational data movement | Watermark sync, WMS integration patterns, exception handling |
| **Google Solutions Architect** | End-to-end data platform design | Layered architecture, ADF scale path, Event Grid |
| **Netflix Enterprise Systems** | Legacy-to-cloud integration | ERP domain depth, failure-safe pipelines, observability |
| **ERP Architect** | Data model and cross-system mapping | Sage 100 operational reference, canonical entity model |

---

## Related Portfolio Projects

This project is the upstream dependency for cloud AI workloads. Without reliable ERP integration, forecasting models, inventory optimization, and demand planning inherit silent data failures. Every other portfolio project assumes this layer exists — this project proves I can build it.
