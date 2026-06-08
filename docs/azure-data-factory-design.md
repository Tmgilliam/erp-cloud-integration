# Azure Data Factory Design — Enterprise Upgrade Path

**Architect:** Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)  
**Context:** Mapping the Python incremental sync prototype to production Azure Data Factory  
**Audience:** Enterprise data platform teams, Solutions Architects

---

## Why This Document Exists

The Python pipeline in this repository proves integration logic: watermark semantics, validation gates, failure handling, and entity mapping. Azure Data Factory is the **enterprise orchestration layer** that operationalizes the same patterns at scale — with audit trails, visual monitoring, and operator-friendly management.

This is not "replace Python because Python is bad." It is "graduate to ADF when SLAs, compliance, and multi-source complexity demand it."

---

## Pipeline Mapping

### Python → ADF Equivalence

| Python Component | ADF Activity | Notes |
|------------------|--------------|-------|
| `IncrementalSyncPipeline.run()` | **Pipeline** (`pl_erp_incremental_sync`) | Top-level orchestration |
| `ERPExtractor.extract_incremental()` | **Copy Activity** (ERP SQL → ADLS raw) | Source: Azure SQL / SQL Server linked service |
| `DataTransformer.transform()` | **Mapping Data Flow** | Column rename, type cast, derived columns |
| `CloudLoader.load_to_staging()` | **Copy Activity** (Data Flow output → staging) | Landing path: `staging/{entity}/` |
| `DataQualityChecker.validate_staging()` | **Data Flow** validation rules + **If Condition** | Failed rows → error path |
| `CloudLoader.promote_to_production()` | **Copy Activity** (staging → processed) | Production zone promotion |
| `ERPExtractor.update_watermark()` | **Stored Procedure Activity** | Updates `integration.watermark` SQL table |
| `PipelineMonitor.log_run_complete()` | **Pipeline run history** + **Azure Monitor alert** | Native ADF observability |

### ADF Pipeline Structure

```
pl_erp_incremental_sync
├── ForEach (entity list)
│   ├── Lookup: get_watermark(entity)
│   ├── Copy: ERP SQL → ADLS raw (incremental query)
│   ├── Data Flow: df_transform_{entity}
│   ├── Copy: transformed → ADLS staging
│   ├── If Condition: staging_validation_passed
│   │   ├── True: Copy staging → processed
│   │   │         Stored Procedure: update_watermark
│   │   └── False: Copy failed rows → errors
│   └── (watermark NOT updated on False branch)
└── Execute Pipeline: pl_send_success_notification (on success)
    Execute Pipeline: pl_send_failure_alert (on failure)
```

### Incremental Copy Query (Watermark Pattern)

```sql
SELECT *
FROM @{entity_config.source_table}
WHERE @{entity_config.date_column} > '@{activity('LookupWatermark').output.firstRow.watermark_value}'
```

**Critical:** The Stored Procedure Activity that updates the watermark runs **only** on the success branch of the If Condition — mirroring the Python rule: watermark advances only after validation and promotion succeed.

### Watermark Table (Production)

```sql
CREATE TABLE integration.watermark (
    entity_name       NVARCHAR(100) PRIMARY KEY,
    source_table      NVARCHAR(100) NOT NULL,
    watermark_column  NVARCHAR(100) NOT NULL,
    watermark_value   NVARCHAR(50)  NOT NULL,
    last_run_id       NVARCHAR(50),
    last_updated_at   DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
);
```

JSON file watermarks in the Python prototype become a SQL table in ADF production for concurrency safety and auditability.

---

## Trigger Strategy

| Trigger | Schedule | Use Case |
|---------|----------|----------|
| **Tumbling Window** | Every 4 hours | Incremental sync for inventory, orders, master data |
| **Manual** | On-demand | Full loads, ad-hoc backfill, testing |
| **Event** | Event Grid subscription | Real-time paths (inventory changes, order status) |

### Tumbling Window Trigger (Incremental)

```json
{
  "name": "trg_incremental_4h",
  "properties": {
    "type": "TumblingWindowTrigger",
    "typeProperties": {
      "frequency": "Hour",
      "interval": 4,
      "startTime": "2024-01-01T00:00:00Z",
      "delay": "00:15:00",
      "maxConcurrency": 1
    },
    "pipelines": [
      { "pipelineReference": { "referenceName": "pl_erp_incremental_sync" } }
    ]
  }
}
```

- **4-hour interval:** Balances freshness against ERP load. Inventory and orders in manufacturing rarely need sub-hour latency except WMS paths.
- **15-minute delay:** Avoids collision with ERP batch jobs (MRP, nightly posting).
- **maxConcurrency: 1:** Prevents overlapping incremental runs that could advance watermarks out of order.

### Event Trigger (Real-Time Path)

```
ERP outbox / webhook → Event Grid → ADF Event Trigger → pl_erp_realtime_{entity}
```

For Sage 100: polling service writes to outbox → Event Grid custom topic → ADF processes single-entity delta immediately.

---

## Data Flow Design (Transformation)

Mapping Data Flow `df_transform_inventory_transactions` implements what `data_transformer.py` does:

| Source Column | Output Column | Transformation |
|---------------|---------------|----------------|
| TransactionKey | transaction_id | cast(string) |
| ItemCode | item_code | trim, upper |
| Quantity | quantity | cast(decimal(18,4)) |
| TransactionDate | transaction_date | cast(timestamp) |
| DateUpdated | modified_at | cast(timestamp) |
| — | _entity | derived: 'inventory_transactions' |
| — | _transformed_at | derived: currentTimestamp() |

Validation rules in Data Flow:
- `transaction_id` isNotNull()
- `item_code` isNotNull()
- duplicate rows on `transaction_id` → route to error stream

---

## Monitoring in ADF

| Capability | Implementation |
|------------|----------------|
| **Pipeline run history** | ADF Monitor → filter by pipeline, status, date range |
| **Activity run details** | Row counts (Copy Activity diagnostics), duration, error messages |
| **Azure Monitor integration** | Diagnostic settings → Log Analytics workspace |
| **Alert on failure** | Metric alert: `PipelineFailedRuns` > 0 in 15 minutes |
| **Email notification** | Logic App triggered by alert → email FinOps + integration owner |

### Sample KQL Alert Query

```kusto
ADFPipelineRun
| where Status == "Failed"
| where PipelineName startswith "pl_erp_"
| project TimeGenerated, PipelineName, RunId, FailureType, ErrorMessage
| order by TimeGenerated desc
```

### Failure Notification Logic App Flow

1. Azure Monitor alert fires on pipeline failure
2. Logic App queries ADF REST API for activity run details
3. Email to `integration-ops@contoso.com` with: pipeline name, run ID, failed activity, error message, link to ADF Monitor

---

## When to Use ADF vs Python

| Factor | Python Pipeline (This Codebase) | Azure Data Factory |
|--------|--------------------------------|-------------------|
| **Maturity stage** | Proof of concept, MVP | Enterprise production |
| **Data sources** | Single ERP SQL source | Multiple sources (ERP + CRM + files) |
| **Operators** | Developer-managed | Non-technical operators via ADF UI |
| **Audit trail** | JSONL log file | Native run history, RBAC, ARM audit logs |
| **SLA** | Best-effort | Contractual integration SLAs |
| **Iteration speed** | Fast — git, PR, deploy | Slower — visual designer, ARM templates |
| **Cost** | Compute wherever Python runs | ADF activity charges + IR for on-prem SQL |

### Decision Framework

**Stay on Python when:**
- Proving integration feasibility with one ERP source
- Team is developer-only and iteration speed matters
- No compliance requirement for ADF audit trail yet

**Move to ADF when:**
- Integration is business-critical with defined SLA
- Multiple teams need to monitor and manage pipelines
- Compliance requires auditable run history and RBAC
- Adding second and third data sources (CRM, flat files, APIs)

---

## Infrastructure (Bicep)

See [`../bicep/`](../bicep/) for deployable templates:

- `data-factory.bicep` — ADF instance, linked services, integration runtime
- `storage-account.bicep` — ADLS Gen2 with zone folders (raw/staging/processed/errors)
- `event-grid.bicep` — Custom topic for real-time ERP events

---

## Migration Checklist: Python → ADF

1. Deploy ADLS Gen2 with zone structure matching Python paths
2. Create linked service to ERP SQL (Self-Hosted IR for on-prem Sage 100)
3. Migrate watermark JSON to `integration.watermark` SQL table
4. Build Data Flows from `data_transformer.py` column maps
5. Implement Copy Activities with watermark query per entity
6. Configure tumbling window trigger (4 hours)
7. Wire Azure Monitor alerts + Logic App notifications
8. Run parallel validation: Python and ADF outputs must match for 2 weeks
9. Cut over; retain Python pipeline as fallback for 30 days

---

## Related Documents

- [`integration-architecture.md`](integration-architecture.md) — Extraction patterns and layering
- [`erp-data-model.md`](erp-data-model.md) — Entity and table reference
- [`design-decisions.md`](design-decisions.md) — ADR: why 4-hour tumbling window, why SQL watermarks in production
