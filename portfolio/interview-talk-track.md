# Interview Talk Track — ERP-to-Cloud Integration

**Architect:** Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)

---

## Primary Question

**"How do you get data from a legacy ERP system into a cloud AI pipeline reliably?"**

### 60-Second Version

I treat ERP integration as infrastructure, not a one-time script. I map the data model from operational experience — not vendor docs — then choose the right extraction pattern. For ongoing sync, that is watermark-based incremental extraction with batch pagination to protect ERP performance. Data passes through a staging zone with validation gates before it reaches production. Watermarks advance only after every step succeeds, so failed runs retry safely. For Sage 100 specifically, I have workarounds for unreliable `DateUpdated` fields and limited webhook support. At enterprise scale, the same logic maps to Azure Data Factory with tumbling window triggers and Event Grid for real-time paths.

### 3-Minute Version

**Frame the problem:**

ERP systems are not cloud-friendly. Their data lives in normalized tables optimized for transactions, not analytics or ML feature stores. Every cloud AI project I have built depends on data getting from the operational system to Azure reliably — and that dependency is usually invisible in the portfolio. This project makes it explicit.

**Extraction pattern:**

I use three patterns depending on the requirement:

1. **Full load** — initial migration or backfill. Simple but expensive. I paginate in batches.
2. **Incremental / delta sync** — ongoing operations. This is the primary pattern. High-watermark per table, extract only changed records.
3. **Event-driven** — when latency matters. Sage 100 does not have native webhooks, so I use an outbox table with SQL triggers and a polling gateway. In Azure, Event Grid routes those events.

**Watermark semantics (the detail that separates architects from script writers):**

The watermark updates only after extract, validate, transform, load, and promote all succeed. If validation fails, the watermark stays put. The next run re-processes the same delta. That is idempotent recovery — no gaps, no silent data loss.

In Sage 100, `DateUpdated` is unreliable when batch jobs backfill dates. I use a 24-hour overlap window and deduplicate on primary key. If CDC is available, I prefer that.

**Validation and failure handling:**

Before data reaches downstream AI consumers, it passes staging quality checks: null keys, duplicate detection, business rules (transaction types, quantity signs). Failed records go to an error store. Operations triages them — same discipline as the SQL exception dashboards I built during the Scanco WMS integration.

**Enterprise scale:**

The Python pipeline is the proof. Azure Data Factory is the production path. Copy Activity for extraction, Mapping Data Flow for transformation, Stored Procedure for watermark updates, tumbling window every four hours. I have Bicep templates and a full mapping document.

**Close:**

The AI model is the visible part. The integration layer is what makes it trustworthy. I have run the ERP for three years. This architecture is built for that reality.

---

## Follow-Up Questions

### "Why watermark instead of full load every time?"

Full load on a 2-million-row inventory transaction table every four hours will contend with WMS scanners and MRP jobs. In regulated manufacturing, that is not acceptable. Watermark-based delta sync typically pulls 0.1–2% of rows per run. ERP performance stays stable, cloud transfer costs stay proportional to change volume, and you can retry failures without re-processing the entire table.

### "What happens when the pipeline fails mid-run?"

Any step failure stops the entity. The watermark does not advance. Failed records write to the error zone. The pipeline monitor emits an alert. On retry, exponential backoff handles transient failures (network, connection pool). The next successful run picks up from the same watermark — no gap, no duplicate promotion.

### "How do you handle ERP schema changes?"

Schema changes surface as validation failures — missing columns, unexpected nulls, row count anomalies. The pipeline fails safe: data does not promote, watermark does not advance, alert fires. I also run periodic full loads on small master data tables (items, vendors) as a drift check. In ADF production, Mapping Data Flow schema drift handling catches column additions.

### "Sage 100 doesn't have webhooks. What do you do?"

I learned this during the Scanco WMS integration. We created an `integration_outbox` table with SQL triggers on key ERP tables. When inventory or orders change, the trigger writes a row to the outbox. The FastAPI gateway polls every 30–60 seconds, converts outbox rows to events, and routes them. In Azure, those events publish to Event Grid. It is not true real-time — 30–60 second latency floor — but it works without ERP vendor changes.

### "When would you use ADF vs the Python pipeline?"

Python for proof of concept: single ERP source, developer-managed, rapid iteration. ADF for enterprise production: SLA-bound integration, audit trail, non-technical operators, multiple data sources. The decision is not about language preference — it is about operational maturity. I document both paths so the interviewer sees I can operate at either level.

### "How does this connect to your other portfolio projects?"

Every cloud AI project assumes operational data arrives reliably. Forecasting models, inventory optimization, demand planning — they all inherit whatever quality the integration layer delivers. This project is the foundation. If I cannot explain how ERP data gets to Azure, the AI architecture above it is built on hope.

---

## Questions to Ask the Interviewer

1. "What ERP system is in scope, and is there an existing integration layer or is this greenfield?"
2. "What is the latency requirement — batch analytics or operational real-time?"
3. "Is there a WMS or MES system that also writes to ERP tables?"
4. "Who owns the ERP database — can we enable CDC or deploy SQL triggers?"
5. "What is the downstream consumer — Databricks, Synapse, or a custom ML pipeline?"

---

## Red Flags to Mention (Shows Operational Experience)

- Trusting `ModifiedDate` without validating against batch job schedules
- Advancing watermarks before load confirmation
- Full load on large transactional tables during business hours
- No error store for failed records — silent data loss
- Assuming vendor documentation matches production behavior
