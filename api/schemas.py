"""
Pydantic schemas for the ERP integration gateway API.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class EventType(str, Enum):
    """ERP event types supported by the integration gateway."""

    INVENTORY_CHANGE = "inventory_change"
    ORDER_CREATED = "order_created"
    ORDER_UPDATED = "order_updated"
    PO_RECEIVED = "po_received"
    ITEM_MASTER_CHANGE = "item_master_change"


class ERPWebhookEvent(BaseModel):
    """Inbound webhook event from ERP or WMS middleware."""

    event_type: EventType
    entity_id: str = Field(..., description="Primary key of affected ERP record")
    source_table: str = Field(..., description="ERP table name (e.g., IM_ItemTransaction)")
    payload: dict[str, Any] = Field(default_factory=dict)
    event_timestamp: datetime
    correlation_id: Optional[str] = None


class PollingEvent(BaseModel):
    """Event from integration_outbox polling (Sage 100 workaround)."""

    outbox_id: int
    event_type: EventType
    entity_id: str
    source_table: str
    created_at: datetime
    processed: bool = False


class PipelineTriggerRequest(BaseModel):
    """Manual pipeline trigger request."""

    pipeline_type: str = Field(..., pattern="^(incremental|full_load)$")
    entities: Optional[list[str]] = None
    run_id: Optional[str] = None


class PipelineTriggerResponse(BaseModel):
    """Pipeline trigger response."""

    run_id: str
    pipeline: str
    status: str
    message: str


class HealthResponse(BaseModel):
    """Gateway health check response."""

    status: str
    pipeline_health: dict[str, Any]
    timestamp: datetime
