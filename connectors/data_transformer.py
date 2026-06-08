"""
Transform ERP extracts to cloud-friendly schemas.

Maps Sage 100 / NetSuite / SAP table structures to canonical entity models
used by downstream analytics and AI pipelines.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd

logger = logging.getLogger(__name__)


# Canonical entity → Sage 100 table mapping (documented in erp-data-model.md)
ENTITY_TABLE_MAP: dict[str, dict[str, Any]] = {
    "inventory_transactions": {
        "source_table": "IM_ItemTransaction",
        "key_columns": ["TransactionKey"],
        "date_column": "DateUpdated",
        "column_map": {
            "TransactionKey": "transaction_id",
            "ItemCode": "item_code",
            "TransactionType": "transaction_type",
            "Quantity": "quantity",
            "WarehouseCode": "warehouse_code",
            "TransactionDate": "transaction_date",
            "DateUpdated": "modified_at",
        },
    },
    "purchase_orders": {
        "source_table": "PO_PurchaseOrderHeader",
        "key_columns": ["PurchaseOrderNo"],
        "date_column": "DateUpdated",
        "column_map": {
            "PurchaseOrderNo": "purchase_order_no",
            "VendorNo": "vendor_no",
            "OrderDate": "order_date",
            "OrderStatus": "order_status",
            "DateUpdated": "modified_at",
        },
    },
    "sales_orders": {
        "source_table": "SO_SalesOrderHeader",
        "key_columns": ["SalesOrderNo"],
        "date_column": "DateUpdated",
        "column_map": {
            "SalesOrderNo": "sales_order_no",
            "CustomerNo": "customer_no",
            "OrderDate": "order_date",
            "OrderStatus": "order_status",
            "DateUpdated": "modified_at",
        },
    },
    "item_master": {
        "source_table": "CI_Item",
        "key_columns": ["ItemCode"],
        "date_column": "DateUpdated",
        "column_map": {
            "ItemCode": "item_code",
            "ItemCodeDesc": "item_description",
            "ProductLine": "product_line",
            "StandardUnitOfMeasure": "uom",
            "DateUpdated": "modified_at",
        },
    },
    "vendor_master": {
        "source_table": "AP_Vendor",
        "key_columns": ["VendorNo"],
        "date_column": "DateUpdated",
        "column_map": {
            "VendorNo": "vendor_no",
            "VendorName": "vendor_name",
            "TermsCode": "payment_terms",
            "DateUpdated": "modified_at",
        },
    },
}


class DataTransformer:
    """
    Transform raw ERP extracts to cloud-friendly canonical schemas.

    Transformations include column renaming, type coercion, null handling,
    and metadata enrichment for lineage tracking.
    """

    def __init__(self, entity_name: str) -> None:
        """
        Initialize transformer for a canonical entity.

        Args:
            entity_name: One of inventory_transactions, purchase_orders,
                sales_orders, item_master, vendor_master.
        """
        if entity_name not in ENTITY_TABLE_MAP:
            raise ValueError(
                f"Unknown entity '{entity_name}'. "
                f"Valid entities: {list(ENTITY_TABLE_MAP.keys())}"
            )
        self.entity_name = entity_name
        self.config = ENTITY_TABLE_MAP[entity_name]

    def transform(
        self,
        df: pd.DataFrame,
        run_id: Optional[str] = None,
    ) -> pd.DataFrame:
        """
        Apply entity-specific transformations to raw ERP extract.

        Args:
            df: Raw DataFrame from ERPExtractor.
            run_id: Pipeline run identifier for lineage.

        Returns:
            Transformed DataFrame with canonical column names and types.
        """
        if df.empty:
            logger.info("Empty extract for %s; returning empty frame", self.entity_name)
            return pd.DataFrame()

        column_map = self.config["column_map"]
        available_map = {k: v for k, v in column_map.items() if k in df.columns}
        missing = set(column_map.keys()) - set(available_map.keys())

        if missing:
            logger.warning(
                "Missing source columns for %s: %s",
                self.entity_name,
                sorted(missing),
            )

        transformed = df[list(available_map.keys())].rename(columns=available_map)
        transformed = self._coerce_types(transformed)
        transformed = self._add_metadata(transformed, run_id)

        logger.info(
            "Transformed %d rows for entity %s",
            len(transformed),
            self.entity_name,
        )
        return transformed

    def _coerce_types(self, df: pd.DataFrame) -> pd.DataFrame:
        """Coerce columns to cloud-friendly types."""
        result = df.copy()

        date_columns = [
            col for col in result.columns
            if col.endswith("_date") or col.endswith("_at")
        ]
        for col in date_columns:
            if col in result.columns:
                result[col] = pd.to_datetime(result[col], errors="coerce", utc=True)

        numeric_candidates = ["quantity"]
        for col in numeric_candidates:
            if col in result.columns:
                result[col] = pd.to_numeric(result[col], errors="coerce")

        string_columns = [
            col for col in result.columns
            if col not in date_columns and col not in numeric_candidates
        ]
        for col in string_columns:
            if col in result.columns:
                result[col] = result[col].astype(str).str.strip()
                result[col] = result[col].replace({"nan": None, "None": None})

        return result

    def _add_metadata(
        self,
        df: pd.DataFrame,
        run_id: Optional[str],
    ) -> pd.DataFrame:
        """Add lineage and processing metadata columns."""
        result = df.copy()
        result["_entity"] = self.entity_name
        result["_source_table"] = self.config["source_table"]
        result["_transformed_at"] = datetime.now(timezone.utc).isoformat()
        if run_id:
            result["_run_id"] = run_id
        return result

    @staticmethod
    def get_entity_config(entity_name: str) -> dict[str, Any]:
        """Return configuration for an entity."""
        return ENTITY_TABLE_MAP[entity_name]
