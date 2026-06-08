"""
Load transformed ERP data to Azure Blob Storage landing zones.

Supports staging and production zones with Parquet output for downstream
Databricks/Synapse consumption.
"""

from __future__ import annotations

import io
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd

logger = logging.getLogger(__name__)

try:
    from azure.core.exceptions import AzureError
    from azure.storage.blob import BlobServiceClient
except ImportError:
    BlobServiceClient = None  # type: ignore[misc, assignment]
    AzureError = Exception  # type: ignore[misc, assignment]


class CloudLoader:
    """
    Load data to Azure Blob Storage with zone-based path conventions.

    Zones:
    - raw: untouched extracts (written by pipeline before transform)
    - staging: transformed, validated — awaiting promotion
    - processed: production-ready data for downstream consumers
    - errors: failed records for manual review
    """

    def __init__(
        self,
        connection_string: Optional[str] = None,
        container_name: str = "erp-integration",
        local_fallback_path: Optional[str | Path] = None,
    ) -> None:
        """
        Initialize cloud loader.

        Args:
            connection_string: Azure Storage connection string. If None,
                uses local_fallback_path for development.
            container_name: Blob container name.
            local_fallback_path: Local directory for dev/test without Azure.
        """
        self.container_name = container_name
        self.local_fallback_path = Path(local_fallback_path) if local_fallback_path else None
        self._blob_client: Any = None

        if connection_string:
            if BlobServiceClient is None:
                raise ImportError(
                    "azure-storage-blob is required for cloud loading. "
                    "Install with: pip install azure-storage-blob"
                )
            self._blob_client = BlobServiceClient.from_connection_string(connection_string)
            logger.info("CloudLoader initialized with Azure Blob Storage")
        elif self.local_fallback_path:
            self.local_fallback_path.mkdir(parents=True, exist_ok=True)
            logger.info("CloudLoader initialized with local fallback: %s", self.local_fallback_path)
        else:
            raise ValueError("Either connection_string or local_fallback_path must be provided")

    def _build_path(
        self,
        zone: str,
        entity_name: str,
        run_id: str,
        suffix: str = "data.parquet",
    ) -> str:
        """Build zone-based blob path."""
        date_partition = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return f"{zone}/{entity_name}/dt={date_partition}/run_id={run_id}/{suffix}"

    def _write_parquet(self, df: pd.DataFrame) -> bytes:
        """Serialize DataFrame to Parquet bytes."""
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        return buffer.getvalue()

    def _upload_bytes(self, path: str, data: bytes) -> str:
        """Upload bytes to blob or local filesystem."""
        if self._blob_client:
            container = self._blob_client.get_container_client(self.container_name)
            try:
                container.upload_blob(name=path, data=data, overwrite=True)
            except AzureError as exc:
                logger.error("Failed to upload blob %s: %s", path, exc)
                raise
            logger.info("Uploaded %d bytes to blob://%s/%s", len(data), self.container_name, path)
            return f"blob://{self.container_name}/{path}"

        assert self.local_fallback_path is not None
        local_path = self.local_fallback_path / path
        local_path.parent.mkdir(parents=True, exist_ok=True)
        local_path.write_bytes(data)
        logger.info("Wrote %d bytes to local path %s", len(data), local_path)
        return str(local_path)

    def load_to_staging(
        self,
        df: pd.DataFrame,
        entity_name: str,
        run_id: str,
    ) -> dict[str, Any]:
        """
        Load transformed data to staging zone.

        Staging data is validated before promotion to processed zone.

        Args:
            df: Transformed DataFrame.
            entity_name: Canonical entity name.
            run_id: Pipeline run identifier.

        Returns:
            Load result with path, row count, and timestamp.
        """
        if df.empty:
            logger.info("Skipping staging load for empty %s", entity_name)
            return {
                "zone": "staging",
                "entity_name": entity_name,
                "run_id": run_id,
                "row_count": 0,
                "path": None,
                "loaded_at": datetime.now(timezone.utc).isoformat(),
            }

        path = self._build_path("staging", entity_name, run_id)
        data = self._write_parquet(df)
        full_path = self._upload_bytes(path, data)

        result = {
            "zone": "staging",
            "entity_name": entity_name,
            "run_id": run_id,
            "row_count": len(df),
            "path": full_path,
            "loaded_at": datetime.now(timezone.utc).isoformat(),
        }
        logger.info("Staging load complete: %s (%d rows)", full_path, len(df))
        return result

    def promote_to_production(
        self,
        df: pd.DataFrame,
        entity_name: str,
        run_id: str,
    ) -> dict[str, Any]:
        """
        Promote validated staging data to production (processed) zone.

        Args:
            df: Validated DataFrame ready for downstream consumption.
            entity_name: Canonical entity name.
            run_id: Pipeline run identifier.

        Returns:
            Load result with path and metadata.
        """
        path = self._build_path("processed", entity_name, run_id)
        data = self._write_parquet(df)
        full_path = self._upload_bytes(path, data)

        result = {
            "zone": "processed",
            "entity_name": entity_name,
            "run_id": run_id,
            "row_count": len(df),
            "path": full_path,
            "promoted_at": datetime.now(timezone.utc).isoformat(),
        }
        logger.info("Promoted to production: %s (%d rows)", full_path, len(df))
        return result

    def write_errors(
        self,
        df: pd.DataFrame,
        entity_name: str,
        run_id: str,
        error_reason: str,
    ) -> dict[str, Any]:
        """
        Write failed records to error store for manual review.

        Args:
            df: Records that failed validation or processing.
            entity_name: Canonical entity name.
            run_id: Pipeline run identifier.
            error_reason: Human-readable failure description.

        Returns:
            Error store write result.
        """
        if df.empty:
            return {"zone": "errors", "row_count": 0, "path": None}

        error_df = df.copy()
        error_df["_error_reason"] = error_reason
        error_df["_error_at"] = datetime.now(timezone.utc).isoformat()

        path = self._build_path("errors", entity_name, run_id, suffix="errors.parquet")
        data = self._write_parquet(error_df)
        full_path = self._upload_bytes(path, data)

        logger.warning(
            "Wrote %d error records for %s to %s",
            len(df),
            entity_name,
            full_path,
        )
        return {
            "zone": "errors",
            "entity_name": entity_name,
            "run_id": run_id,
            "row_count": len(df),
            "path": full_path,
            "error_reason": error_reason,
            "written_at": datetime.now(timezone.utc).isoformat(),
        }
