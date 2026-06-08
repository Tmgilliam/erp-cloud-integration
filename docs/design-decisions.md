# Design Decisions (ADRs)

**Architect:** Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)

---

## ADR-001: Watermark-Based Incremental Extraction

**Status:** Accepted  
**Date:** 2024-06

### Context

ERP tables like `IM_ItemTransaction` contain millions of rows. Full load every sync cycle would contend with WMS scanners, MRP jobs, and user entry during business hours.

### Decision

Use high-watermark incremental extraction per table. Watermark stored in JSON (prototype) or SQL table (ADF production). Watermark updates **only after** successful extract, validate, transform, load, and promote.

### Consequences

- ✅ ERP performance protected; cloud transfer costs proportional to change volume
- ✅ Failed runs are idempotent — retry re-processes same delta
- ⚠️ Requires reliable change detection column (see ADR-002)
- ⚠️ Initial load requires separate full load pipeline

---

## ADR-002: DateUpdated with Overlap Window (Sage 100)

**Status:** Accepted  
**Date:** 2024-06

### Context

Sage 100 `DateUpdated` is unreliable when batch posting jobs backfill dates. A transaction posted today may carry yesterday's timestamp.

### Decision

Use `DateUpdated` as watermark column with a **24-hour overlap window** and deduplicate on primary key during staging promotion. Prefer `RowVersion` or CDC when SQL Server configuration allows.

### Consequences

- ✅ Handles batch posting backfill without missing records
- ✅ Works without DBA changes to enable CDC
- ⚠️ Slightly higher extract volume (overlap rows re-processed)
- ⚠️ Dedup logic required in transform/load

### Alternatives Considered

- **TransactionKey range:** Monotonic but gaps after ERP maintenance. Rejected as primary due to non-timestamp semantics.
- **CDC:** Best fidelity. Deferred to Phase 2 requiring DBA enablement.

---

## ADR-003: Staging Zone Before Production Promotion

**Status:** Accepted  
**Date:** 2024-06

### Context

Downstream AI and analytics pipelines consume production-zone data. Bad ERP data (null keys, duplicate transactions, WMS double-posts) must not reach them.

### Decision

All transformed data lands in `staging/` zone. `DataQualityChecker` validates staging data. Only validated data promotes to `processed/`. Failed records write to `errors/`.

### Consequences

- ✅ Downstream consumers protected from dirty data
- ✅ Failed records preserved for manual triage
- ⚠️ Additional storage for staging copies (short retention)

---

## ADR-004: Sage 100 Event Workaround (Polling Outbox)

**Status:** Accepted  
**Date:** 2024-06

### Context

Sage 100 lacks native webhook support for real-time inventory and order events. Scanco WMS integration required near-real-time awareness of ERP changes.

### Decision

SQL triggers on key ERP tables write to `integration_outbox`. FastAPI gateway polls outbox every 30–60 seconds. Azure Event Grid routes validated events in production.

### Consequences

- ✅ Approximates event-driven behavior without ERP vendor changes
- ✅ Proven pattern from 2024 Scanco/Sage 100 WMS implementation
- ⚠️ 30–60 second latency floor (not true real-time)
- ⚠️ Trigger maintenance is DBA responsibility

---

## ADR-005: Python Prototype with ADF Enterprise Path

**Status:** Accepted  
**Date:** 2024-06

### Context

Portfolio needs to demonstrate integration thinking in runnable code. Enterprise roles expect Azure Data Factory scale thinking.

### Decision

Build production-grade Python pipeline as portable proof. Document explicit ADF mapping in `azure-data-factory-design.md` with Bicep templates for Azure deployment.

### Consequences

- ✅ Runnable artifact for technical interviews
- ✅ Enterprise upgrade path documented and deployable
- ⚠️ Two systems to maintain during migration period

---

## ADR-006: 4-Hour Tumbling Window for Incremental Sync

**Status:** Accepted  
**Date:** 2024-06

### Context

Inventory and order data in manufacturing needs freshness but not sub-minute latency for analytics. ERP batch jobs run 11 PM – 2 AM.

### Decision

ADF tumbling window trigger every 4 hours with 15-minute delay. Avoids batch job collision. WMS-critical paths use event outbox (ADR-004).

### Consequences

- ✅ Predictable ERP load pattern
- ✅ Sufficient freshness for analytics and AI feature stores
- ⚠️ Not suitable for real-time inventory portal (use event path)

---

## ADR-007: Parquet Landing Format

**Status:** Accepted  
**Date:** 2024-06

### Context

Cloud landing zone must serve both Databricks (Spark) and Synapse (SQL) consumers.

### Decision

Land all zones as Parquet with Snappy compression. Partition by entity and date.

### Consequences

- ✅ Columnar format efficient for analytics
- ✅ Native support in Databricks and Synapse
- ⚠️ Requires pyarrow dependency in Python layer
