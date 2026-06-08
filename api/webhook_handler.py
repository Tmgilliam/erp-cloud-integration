"""
ERP event webhook receiver and polling-based event processor.

Sage 100 has limited native webhook support. This module handles:
1. Direct webhook POSTs from middleware (Scanco, custom triggers)
2. Polling results from integration_outbox table
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional

from api.schemas import ERPWebhookEvent, EventType, PollingEvent

logger = logging.getLogger(__name__)


# Map ERP tables to canonical entities for downstream routing
TABLE_ENTITY_MAP: dict[str, str] = {
    "IM_ItemTransaction": "inventory_transactions",
    "PO_PurchaseOrderHeader": "purchase_orders",
    "SO_SalesOrderHeader": "sales_orders",
    "CI_Item": "item_master",
    "AP_Vendor": "vendor_master",
}


class WebhookHandler:
    """
    Process ERP events and route to downstream pipeline triggers.

    Event-driven path: webhook received → validate → queue for processing.
    Polling workaround: outbox row read → convert to event → queue.
    """

    def __init__(self) -> None:
        self._event_queue: list[dict[str, Any]] = []

    def handle_webhook(self, event: ERPWebhookEvent) -> dict[str, Any]:
        """
        Process inbound webhook event.

        Args:
            event: Validated webhook payload.

        Returns:
            Processing result with routing metadata.
        """
        entity = TABLE_ENTITY_MAP.get(event.source_table)
        if not entity:
            logger.warning("Unknown source table in webhook: %s", event.source_table)
            return {
                "accepted": False,
                "reason": f"Unknown source table: {event.source_table}",
            }

        routed_event = {
            "event_type": event.event_type.value,
            "entity": entity,
            "entity_id": event.entity_id,
            "source_table": event.source_table,
            "payload": event.payload,
            "received_at": datetime.now(timezone.utc).isoformat(),
            "correlation_id": event.correlation_id,
            "routing": "event_grid",  # Production: publish to Azure Event Grid
        }

        self._event_queue.append(routed_event)
        logger.info(
            "Webhook routed: %s → %s (entity_id=%s)",
            event.event_type.value,
            entity,
            event.entity_id,
        )

        return {
            "accepted": True,
            "entity": entity,
            "correlation_id": event.correlation_id,
            "queued": True,
        }

    def handle_polling_event(self, event: PollingEvent) -> dict[str, Any]:
        """
        Convert polling outbox row to event (Sage 100 workaround).

        Approximates event-driven behavior when ERP cannot emit webhooks natively.
        SQL trigger on ERP tables writes to integration_outbox; FastAPI polls
        every 30-60 seconds and processes new rows.

        Args:
            event: Outbox row from polling query.

        Returns:
            Processing result.
        """
        entity = TABLE_ENTITY_MAP.get(event.source_table, "unknown")

        routed_event = {
            "event_type": event.event_type.value,
            "entity": entity,
            "entity_id": event.entity_id,
            "source_table": event.source_table,
            "outbox_id": event.outbox_id,
            "received_at": datetime.now(timezone.utc).isoformat(),
            "routing": "incremental_sync_trigger",
            "note": "Polling-based pseudo-event (Sage 100 workaround)",
        }

        self._event_queue.append(routed_event)
        logger.info(
            "Polling event processed: outbox_id=%d → %s",
            event.outbox_id,
            entity,
        )

        return {
            "accepted": True,
            "entity": entity,
            "outbox_id": event.outbox_id,
            "queued": True,
        }

    def get_pending_events(self) -> list[dict[str, Any]]:
        """Return and clear pending events for downstream processing."""
        events = self._event_queue.copy()
        self._event_queue.clear()
        return events

    def get_queue_depth(self) -> int:
        """Return number of pending events."""
        return len(self._event_queue)
