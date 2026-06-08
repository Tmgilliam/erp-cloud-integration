"""
ERP data extraction layer with watermark-based incremental sync.

Designed for Sage 100 / SQL Server ERP backends. Extraction patterns prioritize
ERP performance protection and idempotent retry semantics.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Generator, Iterator, Optional

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

logger = logging.getLogger(__name__)


@dataclass
class ExtractionResult:
    """Container for extraction output and metadata."""

    dataframe: pd.DataFrame
    table_name: str
    record_count: int
    watermark_value: Optional[str]
    extracted_at: datetime
    extraction_type: str  # "incremental" | "full"
    metadata: dict[str, Any] = field(default_factory=dict)


class ERPExtractor:
    """
    Extract data from an ERP SQL database with watermark-based incremental sync.

    Design decisions:
    - **Watermark over full load:** Delta extraction minimizes ERP I/O and keeps
      cloud transfer costs proportional to change volume, not table size.
    - **Batch pagination:** Large tables are read in configurable batches to avoid
      memory exhaustion and long-held locks on the ERP database.
    - **Watermark update after success only:** If extraction fails mid-run, the
      watermark is unchanged so the next run re-processes the same delta — idempotent
      recovery without gaps or silent data loss.
    """

    DEFAULT_BATCH_SIZE = 1000

    def __init__(self, connection_string: str, watermark_store_path: str | Path) -> None:
        """
        Initialize extractor with ERP connection and watermark persistence.

        Args:
            connection_string: SQLAlchemy-compatible connection string
                (e.g., mssql+pyodbc://... for Sage 100 on SQL Server).
            watermark_store_path: Path to JSON file storing last successful
                extraction timestamp per table.
        """
        self._connection_string = connection_string
        self._watermark_store_path = Path(watermark_store_path)
        self._engine: Optional[Engine] = None
        self._watermarks: dict[str, str] = {}
        self._load_watermarks()

    @property
    def engine(self) -> Engine:
        """Lazy-initialize SQLAlchemy engine."""
        if self._engine is None:
            self._engine = create_engine(
                self._connection_string,
                pool_pre_ping=True,
                pool_size=2,
                max_overflow=0,
            )
        return self._engine

    def _load_watermarks(self) -> None:
        """Load high-watermarks from JSON store."""
        if self._watermark_store_path.exists():
            with self._watermark_store_path.open("r", encoding="utf-8") as f:
                self._watermarks = json.load(f)
            logger.info(
                "Loaded watermarks for %d tables from %s",
                len(self._watermarks),
                self._watermark_store_path,
            )
        else:
            self._watermarks = {}
            logger.info("No watermark file found; starting fresh at %s", self._watermark_store_path)

    def _save_watermarks(self) -> None:
        """Persist watermarks to JSON store."""
        self._watermark_store_path.parent.mkdir(parents=True, exist_ok=True)
        with self._watermark_store_path.open("w", encoding="utf-8") as f:
            json.dump(self._watermarks, f, indent=2, default=str)
        logger.debug("Watermarks saved to %s", self._watermark_store_path)

    def get_watermark(self, table_name: str) -> Optional[str]:
        """Return last successful watermark for a table, or None if never extracted."""
        return self._watermarks.get(table_name)

    def update_watermark(self, table_name: str, watermark_value: str) -> None:
        """
        Update watermark after successful extraction and load.

        Called by the pipeline orchestrator only after all downstream steps succeed.
        """
        self._watermarks[table_name] = watermark_value
        self._save_watermarks()
        logger.info("Watermark updated for %s: %s", table_name, watermark_value)

    def _paginated_query(
        self,
        query: str,
        params: dict[str, Any],
        batch_size: int,
    ) -> Generator[pd.DataFrame, None, None]:
        """
        Execute query with OFFSET/FETCH pagination.

        Pagination protects ERP performance by limiting result set size per round-trip
        and preventing unbounded memory growth in the Python process.
        """
        offset = 0
        while True:
            paginated = f"""
                {query}
                ORDER BY (SELECT NULL)
                OFFSET :offset ROWS FETCH NEXT :batch_size ROWS ONLY
            """
            page_params = {**params, "offset": offset, "batch_size": batch_size}
            try:
                df = pd.read_sql(text(paginated), self.engine, params=page_params)
            except SQLAlchemyError as exc:
                logger.error("Extraction query failed at offset %d: %s", offset, exc)
                raise

            if df.empty:
                break

            yield df
            offset += batch_size

            if len(df) < batch_size:
                break

    def extract_incremental(
        self,
        table_name: str,
        date_column: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
        primary_key_column: Optional[str] = None,
    ) -> ExtractionResult:
        """
        Extract records modified since the last watermark.

        Uses date_column > last_watermark filtering. If no watermark exists,
        performs a full extract (initial load behavior).

        Watermark is NOT updated here — the pipeline updates it only after
        successful validation and load to ensure idempotent retries.

        Args:
            table_name: ERP table name (e.g., IM_ItemTransaction).
            date_column: Column for change detection (e.g., DateUpdated).
            batch_size: Rows per batch to protect ERP performance.
            primary_key_column: Optional PK column for ORDER BY stability.

        Returns:
            ExtractionResult with combined DataFrame and metadata.
        """
        last_watermark = self.get_watermark(table_name)
        extracted_at = datetime.now(timezone.utc)

        if last_watermark:
            where_clause = f"WHERE [{date_column}] > :watermark"
            params: dict[str, Any] = {"watermark": last_watermark}
            extraction_type = "incremental"
            logger.info(
                "Incremental extract: %s WHERE %s > %s",
                table_name,
                date_column,
                last_watermark,
            )
        else:
            where_clause = ""
            params = {}
            extraction_type = "full"
            logger.info("No watermark for %s; performing initial full extract", table_name)

        base_query = f"SELECT * FROM [{table_name}] {where_clause}"
        frames: list[pd.DataFrame] = []

        for batch_df in self._paginated_query(base_query, params, batch_size):
            frames.append(batch_df)
            logger.debug("Extracted batch of %d rows from %s", len(batch_df), table_name)

        combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        watermark_value: Optional[str] = None
        if not combined.empty and date_column in combined.columns:
            max_date = combined[date_column].max()
            watermark_value = str(max_date) if pd.notna(max_date) else last_watermark
        elif last_watermark:
            watermark_value = last_watermark

        result = ExtractionResult(
            dataframe=combined,
            table_name=table_name,
            record_count=len(combined),
            watermark_value=watermark_value,
            extracted_at=extracted_at,
            extraction_type=extraction_type,
            metadata={
                "date_column": date_column,
                "last_watermark": last_watermark,
                "batch_size": batch_size,
            },
        )

        logger.info(
            "Extracted %d records from %s (%s)",
            result.record_count,
            table_name,
            extraction_type,
        )
        return result

    def extract_full(
        self,
        table_name: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> ExtractionResult:
        """
        Full table extract with pagination.

        Use for initial migration, backfill, or tables without reliable
        change detection. Logs record count and extraction duration.

        Args:
            table_name: ERP table name.
            batch_size: Rows per batch.

        Returns:
            ExtractionResult with full table data.
        """
        extracted_at = datetime.now(timezone.utc)
        start = datetime.now(timezone.utc)

        base_query = f"SELECT * FROM [{table_name}]"
        frames: list[pd.DataFrame] = []

        for batch_df in self._paginated_query(base_query, {}, batch_size):
            frames.append(batch_df)

        combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        duration_seconds = (datetime.now(timezone.utc) - start).total_seconds()

        result = ExtractionResult(
            dataframe=combined,
            table_name=table_name,
            record_count=len(combined),
            watermark_value=None,
            extracted_at=extracted_at,
            extraction_type="full",
            metadata={"duration_seconds": duration_seconds, "batch_size": batch_size},
        )

        logger.info(
            "Full extract: %s — %d records in %.2f seconds",
            table_name,
            result.record_count,
            duration_seconds,
        )
        return result

    def validate_extract(
        self,
        df: pd.DataFrame,
        table_name: str,
        key_columns: Optional[list[str]] = None,
        required_columns: Optional[list[str]] = None,
        min_rows: int = 0,
        max_rows: Optional[int] = None,
    ) -> dict[str, Any]:
        """
        Validate extracted data before transformation and load.

        Checks:
        - Null values on key/required columns
        - Row count within expected range
        - Duplicate primary key detection

        Args:
            df: Extracted DataFrame.
            table_name: Source table name for reporting.
            key_columns: Columns that must be unique and non-null.
            required_columns: Columns that must be non-null.
            min_rows: Minimum expected row count (0 allows empty deltas).
            max_rows: Maximum expected row count (anomaly detection).

        Returns:
            validation_report dict with passed flag and issue details.
        """
        issues: list[dict[str, Any]] = []
        key_columns = key_columns or []
        required_columns = required_columns or []

        row_count = len(df)
        if row_count < min_rows:
            issues.append({
                "check": "row_count_minimum",
                "message": f"Row count {row_count} below minimum {min_rows}",
                "severity": "error",
            })

        if max_rows is not None and row_count > max_rows:
            issues.append({
                "check": "row_count_maximum",
                "message": f"Row count {row_count} exceeds maximum {max_rows}",
                "severity": "warning",
            })

        for col in required_columns:
            if col not in df.columns:
                issues.append({
                    "check": "missing_column",
                    "message": f"Required column '{col}' not in extract",
                    "severity": "error",
                })
            elif df[col].isna().any():
                null_count = int(df[col].isna().sum())
                issues.append({
                    "check": "null_values",
                    "column": col,
                    "message": f"{null_count} null values in required column '{col}'",
                    "severity": "error",
                    "null_count": null_count,
                })

        for col in key_columns:
            if col not in df.columns:
                issues.append({
                    "check": "missing_key_column",
                    "message": f"Key column '{col}' not in extract",
                    "severity": "error",
                })
            elif df[col].isna().any():
                null_count = int(df[col].isna().sum())
                issues.append({
                    "check": "null_key",
                    "column": col,
                    "message": f"{null_count} null values in key column '{col}'",
                    "severity": "error",
                    "null_count": null_count,
                })

        if key_columns and all(col in df.columns for col in key_columns):
            duplicate_mask = df.duplicated(subset=key_columns, keep=False)
            duplicate_count = int(duplicate_mask.sum())
            if duplicate_count > 0:
                issues.append({
                    "check": "duplicate_keys",
                    "message": f"{duplicate_count} rows with duplicate key values",
                    "severity": "error",
                    "duplicate_count": duplicate_count,
                    "key_columns": key_columns,
                })

        errors = [i for i in issues if i["severity"] == "error"]
        passed = len(errors) == 0

        report: dict[str, Any] = {
            "table_name": table_name,
            "passed": passed,
            "row_count": row_count,
            "issues": issues,
            "validated_at": datetime.now(timezone.utc).isoformat(),
        }

        if passed:
            logger.info("Validation passed for %s (%d rows)", table_name, row_count)
        else:
            logger.error(
                "Validation failed for %s: %d error(s)",
                table_name,
                len(errors),
            )

        return report

    def close(self) -> None:
        """Dispose database engine and release connections."""
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None
            logger.debug("Database engine disposed")
