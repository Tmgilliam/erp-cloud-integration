# ERP-to-Cloud Integration Workflow

**Owner:** Dr. Tatianna Gilliam — Cloud & AI Architect (AZ-305 | AI-102 | AZ-104)  
**Use case:** Production-grade integration layer that moves operational ERP data into Azure reliably — the foundation every cloud AI project depends on but rarely documents.

---

## What This Project Demonstrates

Every AI and analytics workload in the portfolio assumes data arrives from an operational system cleanly and on schedule. This project makes that assumption **explicit, deployable, and auditable**. It reflects three years of running Sage 100 ERP in regulated healthcare manufacturing — including the Scanco/Sage 100 WMS integration led in 2024 — translated into integration architecture that enterprise teams at Apple IS&T, Google, and Netflix would recognize.

---

## Repository Structure

| Path | Purpose |
|------|---------|
| [`docs/integration-architecture.md`](docs/integration-architecture.md) | Core integration architecture — extraction patterns, Azure layering, failure handling |
| [`docs/azure-data-factory-design.md`](docs/azure-data-factory-design.md) | Enterprise upgrade path: Python pipeline → Azure Data Factory |
| [`docs/erp-data-model.md`](docs/erp-data-model.md) | ERP table/entity reference from operational experience |
| [`docs/design-decisions.md`](docs/design-decisions.md) | Architecture Decision Records (ADRs) |
| [`connectors/`](connectors/) | Extract, transform, load modules |
| [`pipelines/`](pipelines/) | Incremental sync, full load, orchestration |
| [`api/`](api/) | FastAPI integration gateway and webhook receiver |
| [`monitoring/`](monitoring/) | Pipeline health checks and data quality validation |
| [`bicep/`](bicep/) | Azure Data Factory, storage, Event Grid infrastructure |
| [`portfolio/`](portfolio/) | Case study, interview talk track, resume bullets |

---

## Quick Start

### Install dependencies

```bash
pip install -r requirements.txt
```

### Run incremental sync (local development)

```bash
# Set ERP connection string and cloud storage credentials via environment
export ERP_CONNECTION_STRING="Driver={ODBC Driver 18 for SQL Server};Server=erp-sql;Database=Sage100;..."
export AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=https;AccountName=..."

python -m pipelines.incremental_sync
```

### Start the integration gateway

```bash
uvicorn api.main:app --reload --port 8080
```

### Deploy Azure infrastructure

```bash
az deployment group create \
  --resource-group rg-erp-integration \
  --template-file bicep/storage-account.bicep

az deployment group create \
  --resource-group rg-erp-integration \
  --template-file bicep/data-factory.bicep

az deployment group create \
  --resource-group rg-erp-integration \
  --template-file bicep/event-grid.bicep
```

---

## Target Roles

- **Apple IS&T** — Operations Technology, ERP-to-cloud integration
- **Google Solutions Architect** — Enterprise data platform design
- **Netflix Enterprise Systems** — Legacy-to-cloud data movement
- **ERP Architect** — Cross-system integration and data model depth

---

## Certifications Referenced

- **AZ-305** — Azure Solutions Architect (integration topology, Data Factory, Event Grid)
- **AI-102** — Azure AI Engineer (feature store and ML pipeline upstream dependencies)
- **AZ-104** — Azure Administrator (storage, monitoring, deployment)
