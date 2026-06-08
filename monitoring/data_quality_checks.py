"""
Data quality validation rules for staging promotion.

Runs after transform and staging load; gates promotion to production zone.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd

from connectors.data_transformer import ENTITY_TABLE_MAP

logger = logging.getLogger(__name__)


class DataQualityChecker:
    """Validate transformed data against entity-specific quality rules."""

    # Entity-specific business rules beyond basic extract validation
    ENTITY_RULES: dict[str, dict[str, Any]] = {
        "inventory_transactions": {
            "required_columns": ["transaction_id", "item_code", "quantity", "transaction_date"],
            "non_null_columns": ["transaction_id", "item_code"],
            "valid_transaction_types": {"1", "2", "3", "4", "5", "Receipt", "Issue", "Adjust"},
        },
        "purchase_orders": {
            "required_columns": ["purchase_order_no", "vendor_no", "order_date"],
            "non_null_columns": ["purchase_order_no", "vendor_no"],
        },
        "sales_orders": {
            "required_columns": ["sales_order_no", "customer_no", "order_date"],
            "non_null_columns": ["sales_order_no", "customer_no"],
        },
        "item_master": {
            "required_columns": ["item_code", "item_description"],
            "non_null_columns": ["item_code"],
        },
        "vendor_master": {
            "required_columns": ["vendor_no", "vendor_name"],
            "non_null_columns": ["vendor_no"],
        },
    }

    def __init__(self, entity_name: str) -> None:
        if entity_name not in ENTITY_TABLE_MAP:
            raise ValueError(f"Unknown entity: {entity_name}")
        self.entity_name = entity_name
        self.rules = self.ENTITY_RULES.get(entity_name, {})

    def validate_staging(self, df: pd.DataFrame) -> dict[str, Any]:
        """
        Run data quality checks on staging data before production promotion.

        Args:
            df: Transformed DataFrame in staging zone.

        Returns:
            Quality report with passed flag and issue details.
        """
        issues: list[dict[str, Any]] = []

        if df.empty:
            return {
                "entity_name": self.entity_name,
                "passed": True,
                "row_count": 0,
                "issues": [],
                "message": "Empty delta — no rows to validate",
                "validated_at": datetime.now(timezone.utc).isoformat(),
            }

        required = self.rules.get("required_columns", [])
        for col in required:
            if col not in df.columns:
                issues.append({
                    "check": "required_column_missing",
                    "column": col,
                    "severity": "error",
                })

        non_null = self.rules.get("non_null_columns", [])
        for col in non_null:
            if col in df.columns and df[col].isna().any():
                issues.append({
                    "check": "null_in_required_field",
                    "column": col,
                    "null_count": int(df[col].isna().sum()),
                    "severity": "error",
                })

        key_columns = [
            ENTITY_TABLE_MAP[self.entity_name]["column_map"][k]
            for k in ENTITY_TABLE_MAP[self.entity_name]["key_columns"]
            if k in ENTITY_TABLE_MAP[self.entity_name]["column_map"]
        ]
        if key_columns and all(c in df.columns for c in key_columns):
            dup_count = int(df.duplicated(subset=key_columns, keep=False).sum())
            if dup_count > 0:
                issues.append({
                    "check": "duplicate_keys_in_staging",
                    "duplicate_count": dup_count,
                    "key_columns": key_columns,
                    "severity": "error",
                })

        valid_types = self.rules.get("valid_transaction_types")
        if valid_types and "transaction_type" in df.columns:
            invalid = df[~df["transaction_type"].astype(str).isin(valid_types)]
            if not invalid.empty:
                issues.append({
                    "check": "invalid_transaction_type",
                    "invalid_count": len(invalid),
                    "severity": "warning",
                })

        errors = [i for i in issues if i["severity"] == "error"]
        passed = len(errors) == 0

        report = {
            "entity_name": self.entity_name,
            "passed": passed,
            "row_count": len(df),
            "issues": issues,
            "validated_at": datetime.now(timezone.utc).isoformat(),
        }

        if passed:
            logger.info("Staging quality check passed for %s", self.entity_name)
        else:
            logger.error(
                "Staging quality check failed for %s: %d error(s)",
                self.entity_name,
                len(errors),
            )

        return report
