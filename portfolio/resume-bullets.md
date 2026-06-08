# Resume Bullets — ERP-to-Cloud Integration Workflow

**Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)**

---

## Solutions Architect / Enterprise Architect (2)

- Architected ERP-to-cloud integration framework with watermark-based incremental sync, staging validation gates, and Azure Data Factory enterprise upgrade path — establishing the data foundation layer for analytics and AI workloads across inventory, orders, and master data entities

- Designed hybrid integration topology (Python ETL + FastAPI gateway + ADF orchestration + Event Grid) bridging on-premises Sage 100 ERP to Azure Data Lake, with explicit extraction pattern selection (full load, delta sync, event-driven) and failure-safe watermark semantics for idempotent recovery

---

## Cloud / Data Engineer (2)

- Built production-grade Python ETL pipeline with batch-paginated ERP extraction, Parquet landing zones (raw/staging/processed/errors), data quality validation rules, and exponential backoff retry — advancing watermarks only after successful end-to-end promotion

- Mapped incremental sync pipeline to Azure Data Factory activities (Copy, Mapping Data Flow, Stored Procedure watermark updates) with tumbling window triggers, Azure Monitor alerting, and Bicep IaC for Data Factory, ADLS Gen2, and Event Grid deployment

---

## ERP Architect (2)

- Documented Sage 100 operational data model from three years of regulated healthcare manufacturing experience — including `DateUpdated` reliability caveats, WMS double-posting dedup rules, and line-level PO/SO watermark strategy informed by Scanco/Sage 100 WMS integration led in 2024

- Implemented Sage 100 event-driven workaround using SQL-triggered `integration_outbox` table and polling-based FastAPI gateway to approximate real-time inventory and order sync where native ERP webhook support is unavailable
