"""
FastAPI integration gateway for ERP-to-cloud workflows.

Receives webhook events, exposes pipeline triggers, and provides
health endpoints for monitoring integration.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException

from api.schemas import (
    ERPWebhookEvent,
    HealthResponse,
    PipelineTriggerRequest,
    PipelineTriggerResponse,
    PollingEvent,
)
from api.webhook_handler import WebhookHandler
from monitoring.pipeline_monitor import PipelineMonitor
from pipelines.pipeline_orchestrator import PipelineOrchestrator, PipelineType
from pipelines.incremental_sync import PipelineConfig

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="ERP-to-Cloud Integration Gateway",
    description="Webhook receiver and pipeline trigger API for ERP data integration",
    version="1.0.0",
)

webhook_handler = WebhookHandler()
pipeline_monitor = PipelineMonitor()


def _get_orchestrator() -> PipelineOrchestrator:
    """Build orchestrator from environment configuration."""
    erp_conn = os.environ.get("ERP_CONNECTION_STRING")
    if not erp_conn:
        raise HTTPException(
            status_code=503,
            detail="ERP_CONNECTION_STRING not configured",
        )
    config = PipelineConfig(
        erp_connection_string=erp_conn,
        azure_storage_connection_string=os.environ.get("AZURE_STORAGE_CONNECTION_STRING"),
        watermark_store_path=os.environ.get("WATERMARK_STORE_PATH", "data/watermarks.json"),
        local_fallback_path=os.environ.get("LOCAL_FALLBACK_PATH", "data/landing"),
    )
    return PipelineOrchestrator(config)


@app.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    """Pipeline and gateway health endpoint."""
    pipeline_health = pipeline_monitor.health_check()
    status = "healthy" if pipeline_health.get("healthy", False) else "degraded"
    return HealthResponse(
        status=status,
        pipeline_health=pipeline_health,
        timestamp=datetime.now(timezone.utc),
    )


@app.post("/webhooks/erp", response_model=dict[str, Any])
async def receive_erp_webhook(event: ERPWebhookEvent) -> dict[str, Any]:
    """
    Receive ERP or WMS middleware webhook events.

    Routes events to downstream processing (Event Grid in production).
    """
    return webhook_handler.handle_webhook(event)


@app.post("/events/polling", response_model=dict[str, Any])
async def receive_polling_event(event: PollingEvent) -> dict[str, Any]:
    """
    Receive event from integration_outbox polling.

    Sage 100 workaround for limited native webhook support.
    """
    return webhook_handler.handle_polling_event(event)


@app.post("/pipelines/trigger", response_model=PipelineTriggerResponse)
async def trigger_pipeline(request: PipelineTriggerRequest) -> PipelineTriggerResponse:
    """Manually trigger incremental or full load pipeline."""
    orchestrator = _get_orchestrator()

    if request.pipeline_type == "incremental":
        pipeline_type = PipelineType.INCREMENTAL
    else:
        pipeline_type = PipelineType.FULL_LOAD

    try:
        result = orchestrator.run_pipeline(pipeline_type, run_id=request.run_id)
    except Exception as exc:
        logger.error("Pipeline trigger failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return PipelineTriggerResponse(
        run_id=result.get("run_id", "unknown"),
        pipeline=result.get("pipeline", request.pipeline_type),
        status=result.get("status", "unknown"),
        message=f"Pipeline {request.pipeline_type} execution complete",
    )


@app.get("/events/pending")
async def get_pending_events() -> dict[str, Any]:
    """Return pending events in the processing queue."""
    events = webhook_handler.get_pending_events()
    return {"count": len(events), "events": events}
