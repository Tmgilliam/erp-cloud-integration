# ERP-to-Cloud Integration Architecture

**Architect:** Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)  
**Context:** Operational ERP (Sage 100 lineage) → Azure data platform for analytics, AI, and enterprise reporting  
**Audience:** Solutions Architects, Enterprise Systems engineers, ERP Architects

---

## The Integration Problem

ERP systems are not designed to be cloud-friendly. Sage 100, SAP, Oracle — their data lives in relational tables optimized for transactional processing, not analytical pipelines or ML feature stores. Moving data from ERP to cloud requires solving five problems simultaneously:

| Challenge | Why It Matters |
|-----------|----------------|
| **ERP data model comprehension** | Which tables matter, how they relate, what dirty data actually looks like in production |
| **Extraction pattern selection** | Full load vs incremental vs event-driven — wrong choice impacts ERP performance or data freshness |
| **Schema transformation** | ERP normalized schemas must become cloud-friendly (denormalized, typed, partitioned) |
| **Non-disruptive loading** | Extraction cannot lock tables or spike CPU during business hours |
| **Operational observability** | Failures, data drift, and schema changes must be detected before downstream AI projects inherit them |

This project treats integration as **infrastructure**, not a one-time migration script.

---

## Extraction Patterns — Choose the Right One

### Full Load

**When to use:** Initial migration, historical backfill, or tables without reliable change detection.

**How it works:** Extract every record, every run. Simple mental model; highest ERP impact.

**Trade-offs:**
- ✅ Idempotent baseline; easy to reason about
- ❌ Slow; resource-intensive; not viable for large transactional tables in production

**Implementation:** `ERPExtractor.extract_full()` with batch pagination to protect ERP memory and connection pools.

---

### Incremental / Delta Sync (Primary Pattern)

**When to use:** Ongoing operations — inventory, orders, master data refreshes.

**How it works:** Extract only records modified since the last successful run using a **high-watermark** stored per table. Watermark candidates:

| Mechanism | ERP Examples | Reliability Notes |
|-----------|--------------|-------------------|
| `ModifiedDate` / `LastUpdated` | Sage 100 `DateUpdated`, NetSuite `lastmodifieddate` | Unreliable if ERP batch jobs backfill dates or triggers are missing |
| `RowVersion` / `TIMESTAMP` | SQL Server `rowversion`, SAP `TIMESTAMP` | Preferred when available — monotonic, not user-editable |
| Change Data Capture (CDC) | SQL Server CDC, Oracle GoldenGate | Best fidelity; requires DBA enablement and retention management |

**Why watermark-based extraction over full load:**

1. **ERP performance protection** — A 2M-row inventory transaction table full-loaded every 4 hours will contend with WMS scanners and MRP jobs. Delta sync typically pulls 0.1–2% of rows per run.
2. **Predictable cloud costs** — You pay for movement and storage proportional to change volume, not total history.
3. **Recoverable failure semantics** — Watermark updates only after successful extraction mean a failed run can be retried without data loss or duplication (when combined with idempotent load keys).

**Critical rule:** Update the watermark **only after** extraction, validation, and load succeed. A failed pipeline must re-process the same delta on retry.

---

### Event-Driven

**When to use:** Latency-sensitive paths — real-time inventory availability, order status for customer portals, WMS allocation triggers.

**How it works:** ERP fires a webhook or writes to an event queue; integration pipeline consumes and processes immediately.

**Sage 100 reality:** Native webhook support is limited. Production workaround documented in this project:

1. **Polling-based pseudo-events** — FastAPI gateway polls a `integration_outbox` table (populated by ERP triggers or Scanco middleware) every 30–60 seconds.
2. **Change notification table** — Lightweight table written by SQL triggers on `IM_ItemTransaction`, `SO_SalesOrderHeader`, etc.
3. **Azure Event Grid** — Routes validated events to downstream processors once they reach the cloud landing zone.

This approximates event-driven behavior without requiring ERP vendor features that do not exist.

---

## Entity Scope

The pipeline synchronizes five core ERP entities common across Sage 100, NetSuite, and SAP (names vary; semantics align):

| Canonical Entity | Sage 100 | Business Purpose |
|------------------|----------|------------------|
| `inventory_transactions` | `IM_ItemTransaction` | On-hand changes, receipts, issues, adjustments |
| `purchase_orders` | `PO_PurchaseOrderHeader` + `PO_PurchaseOrderDetail` | PO header and line commitments |
| `sales_orders` | `SO_SalesOrderHeader` + `SO_SalesOrderDetail` | SO header and line demand |
| `item_master` | `CI_Item` | SKU definitions, UOM, lot tracking flags |
| `vendor_master` | `AP_Vendor` | Vendor records, payment terms, lead times |

See [`erp-data-model.md`](erp-data-model.md) for field-level operational detail.

---

## Architecture Layers

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         OPERATIONAL ERP (On-Prem)                       │
│   Sage 100 SQL Server  │  WMS (Scanco)  │  MRP Jobs  │  User Entry      │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   EXTRACTION LAYER    │
                    │  erp_extractor.py     │
                    │  Watermark per table  │
                    │  Batch pagination     │
                    └───────────┬───────────┘
                                │
                    ┌───────────▼───────────┐
                    │  TRANSFORM + VALIDATE │
                    │  data_transformer.py  │
                    │  data_quality_checks  │
                    └───────────┬───────────┘
                                │
          ┌─────────────────────┼─────────────────────┐
          │                     │                     │
┌─────────▼─────────┐ ┌─────────▼─────────┐ ┌─────────▼─────────┐
│  FastAPI Gateway  │ │  Python Pipeline  │ │  Webhook / Outbox   │
│  api/main.py      │ │  Orchestrator     │ │  Polling Receiver   │
└─────────┬─────────┘ └─────────┬─────────┘ └─────────┬─────────┘
          │                     │                     │
          └─────────────────────┼─────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   CLOUD LOADER        │
                    │  cloud_loader.py      │
                    │  Staging → Production │
                    └───────────┬───────────┘
                                │
┌───────────────────────────────▼─────────────────────────────────────────┐
│                           AZURE DATA PLATFORM                             │
│                                                                           │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐ │
│  │ ADLS Gen2    │  │ Data Factory │  │ Event Grid   │  │ Databricks / │ │
│  │ Raw/Processed│  │ Orchestration│  │ Real-time    │  │ Synapse      │ │
│  └──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘ │
└───────────────────────────────────────────────────────────────────────────┘
```

---

## Local / Portable Layer (This Codebase)

| Component | Responsibility |
|-----------|----------------|
| **Python ETL** (`connectors/`) | Extract from ERP SQL, transform, load to Azure Blob Storage as Parquet |
| **FastAPI gateway** (`api/`) | Receives webhook events from ERP (or polling results) and routes to downstream processing |
| **Pipeline orchestrator** (`pipelines/`) | Scheduling, retry logic, exponential backoff, failure handling |
| **Monitoring** (`monitoring/`) | Pipeline health checks, data quality rules, alert hooks |

Designed for rapid iteration, single-source proof of concept, and developer-managed deployment.

---

## Azure Native Layer (Enterprise Scale)

| Service | Role | When to Use |
|---------|------|-------------|
| **Azure Data Factory** | Enterprise pipeline orchestration replacing Python orchestrator | SLA-bound integration, audit trail, non-technical operators |
| **Azure Data Lake Storage Gen2** | Landing zone: `raw/`, `staging/`, `processed/` zones | All production paths |
| **Azure Databricks** | Transformation at scale, ML feature engineering | Large volumes, complex transforms, Delta Lake, team knows Spark |
| **Azure Synapse Analytics** | SQL-first analytics, dedicated SQL pools | BI/reporting workloads, T-SQL teams, warehouse-centric orgs |
| **Azure Event Grid** | Event-driven routing for real-time inventory and order updates | Sub-minute latency requirements |

**Databricks vs Synapse guidance:**

- Choose **Databricks** when transforms are code-heavy (Python/Spark), you need Delta Lake MERGE semantics, or ML feature pipelines share the same cluster.
- Choose **Synapse** when the downstream consumer is Power BI + SQL, transforms map cleanly to T-SQL, and the team is warehouse-operations focused.

See [`azure-data-factory-design.md`](azure-data-factory-design.md) for the Python → ADF mapping.

---

## Data Zones (ADLS Gen2)

```
erp-integration/
├── raw/                    # Untouched ERP extracts (Parquet, partition by table/date)
│   └── inventory_transactions/dt=2024-06-08/
├── staging/                # Transformed, validated — not yet promoted
│   └── inventory_transactions/run_id=abc123/
├── processed/              # Production-ready, downstream-consumable
│   └── inventory_transactions/
├── errors/                 # Failed records for manual review
│   └── inventory_transactions/run_id=abc123/
└── watermarks/             # High-watermark state (mirrored to SQL in ADF production)
    └── watermarks.json
```

---

## Failure Handling Principles

Every pipeline step must fail safely:

1. **Stop on failure** — Do not promote partial data or advance watermarks.
2. **Write errors to error store** — Failed records land in `errors/` with run metadata for triage.
3. **Retry with exponential backoff** — Transient network or ERP connection failures get configurable retries (default: 3 attempts, 2^n second backoff).
4. **Alert on terminal failure** — Pipeline monitor emits alert payload for Azure Monitor / Logic App integration.
5. **Idempotent loads** — Production promotion uses merge keys (natural or surrogate) so retries do not duplicate rows.

---

## Security and Compliance (Healthcare Manufacturing Context)

- ERP connection uses read-only SQL principal with table-scoped grants
- No PII in cloud landing zone without classification tags
- Audit log of every extraction run: who, when, row counts, watermark values
- TLS 1.2+ for all Azure Storage and SQL connections
- Managed Identity for ADF → Storage (no connection strings in production)

---

## Related Documents

- [`erp-data-model.md`](erp-data-model.md) — Table-level operational reference
- [`azure-data-factory-design.md`](azure-data-factory-design.md) — Enterprise orchestration mapping
- [`design-decisions.md`](design-decisions.md) — ADRs for watermark store, staging promotion, Sage 100 workarounds
