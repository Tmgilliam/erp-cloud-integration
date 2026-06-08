"""
Incremental sync pipeline for ERP-to-cloud integration.

Syncs core ERP entities using watermark-based delta extraction with
full failure handling, retry logic, and staging promotion gates.
"""

from __future__ import annotations

import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from connectors.cloud_loader import CloudLoader
from connectors.data_transformer import DataTransformer, ENTITY_TABLE_MAP
from connectors.erp_extractor import ERPExtractor, ExtractionResult
from monitoring.data_quality_checks import DataQualityChecker
from monitoring.pipeline_monitor import PipelineMonitor, PipelineStatus

logger = logging.getLogger(__name__)


@dataclass
class PipelineConfig:
    """Runtime configuration for incremental sync pipeline."""

    erp_connection_string: str
    watermark_store_path: str = "data/watermarks.json"
    azure_storage_connection_string: Optional[str] = None
    local_fallback_path: str = "data/landing"
    max_retries: int = 3
    retry_base_delay_seconds: float = 2.0
    log_path: str = "logs/pipeline_runs.jsonl"
    entities: list[str] = field(default_factory=lambda: list(ENTITY_TABLE_MAP.keys()))


@dataclass
class EntitySyncResult:
    """Result of syncing a single entity."""

    entity_name: str
    status: str
    record_count: int = 0
    watermark_updated: bool = False
    error_message: Optional[str] = None
    steps: list[dict[str, Any]] = field(default_factory=list)


class IncrementalSyncPipeline:
    """
    Watermark-based incremental sync for ERP entities.

    Entities synced (canonical names; Sage 100 / NetSuite / SAP mapping
    documented in docs/erp-data-model.md):

    - inventory_transactions: on-hand changes, receipts, issues
    - purchase_orders: PO header and lines
    - sales_orders: SO header and lines
    - item_master: SKU definitions and attributes
    - vendor_master: vendor records

    Pipeline steps per entity:
    1. Extract (ERPExtractor.extract_incremental)
    2. Validate (ERPExtractor.validate_extract)
    3. Transform (DataTransformer.transform)
    4. Load to staging (CloudLoader.load_to_staging)
    5. Validate staging (DataQualityChecker.validate_staging)
    6. Promote to production target
    7. Update watermark
    8. Log pipeline run result

    Failure handling:
    - Any step failure: log error, alert, stop entity processing
    - Do NOT update watermark on failure
    - Write failed records to error store for review
    - Retry logic: configurable max retries with exponential backoff
    """

    PIPELINE_NAME = "incremental_sync"

    def __init__(self, config: PipelineConfig) -> None:
        self.config = config
        self.extractor = ERPExtractor(
            connection_string=config.erp_connection_string,
            watermark_store_path=config.watermark_store_path,
        )
        self.loader = CloudLoader(
            connection_string=config.azure_storage_connection_string,
            local_fallback_path=config.local_fallback_path,
        )
        self.monitor = PipelineMonitor(log_path=config.log_path)

    def run(self, run_id: Optional[str] = None) -> dict[str, Any]:
        """
        Execute incremental sync for all configured entities.

        Args:
            run_id: Optional run identifier; generated if not provided.

        Returns:
            Pipeline run summary with per-entity results.
        """
        run_id = run_id or str(uuid.uuid4())
        run_result = self.monitor.log_run_start(run_id, self.PIPELINE_NAME)
        entity_results: list[EntitySyncResult] = []
        pipeline_failed = False
        terminal_error: Optional[str] = None

        logger.info("Starting incremental sync pipeline (run_id=%s)", run_id)

        for entity_name in self.config.entities:
            try:
                entity_result = self._sync_entity_with_retry(entity_name, run_id)
                entity_results.append(entity_result)

                self.monitor.log_entity_result(
                    run_result,
                    entity_name,
                    PipelineStatus.SUCCESS if entity_result.status == "success" else PipelineStatus.FAILED,
                    {
                        "record_count": entity_result.record_count,
                        "watermark_updated": entity_result.watermark_updated,
                        "steps": entity_result.steps,
                        "error_message": entity_result.error_message,
                    },
                )

                if entity_result.status == "failed":
                    pipeline_failed = True
                    terminal_error = entity_result.error_message
                    logger.error(
                        "Entity %s failed; stopping pipeline (watermark not advanced)",
                        entity_name,
                    )
                    break

            except Exception as exc:
                pipeline_failed = True
                terminal_error = str(exc)
                entity_results.append(EntitySyncResult(
                    entity_name=entity_name,
                    status="failed",
                    error_message=terminal_error,
                ))
                self.monitor.log_entity_result(
                    run_result,
                    entity_name,
                    PipelineStatus.FAILED,
                    {"error_message": terminal_error},
                )
                break

        final_status = PipelineStatus.FAILED if pipeline_failed else PipelineStatus.SUCCESS
        self.monitor.log_run_complete(run_result, final_status, terminal_error)
        self.extractor.close()

        summary = {
            "run_id": run_id,
            "pipeline": self.PIPELINE_NAME,
            "status": final_status.value,
            "entity_count": len(entity_results),
            "entities": [
                {
                    "entity_name": r.entity_name,
                    "status": r.status,
                    "record_count": r.record_count,
                    "watermark_updated": r.watermark_updated,
                    "error_message": r.error_message,
                }
                for r in entity_results
            ],
        }

        logger.info("Pipeline complete: %s", summary["status"])
        return summary

    def _sync_entity_with_retry(self, entity_name: str, run_id: str) -> EntitySyncResult:
        """Execute entity sync with exponential backoff retry."""
        last_error: Optional[str] = None

        for attempt in range(1, self.config.max_retries + 1):
            try:
                return self._sync_entity(entity_name, run_id)
            except Exception as exc:
                last_error = str(exc)
                if attempt < self.config.max_retries:
                    delay = self.config.retry_base_delay_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "Entity %s attempt %d failed: %s. Retrying in %.1fs",
                        entity_name,
                        attempt,
                        last_error,
                        delay,
                    )
                    time.sleep(delay)
                else:
                    logger.error(
                        "Entity %s failed after %d attempts: %s",
                        entity_name,
                        self.config.max_retries,
                        last_error,
                    )

        return EntitySyncResult(
            entity_name=entity_name,
            status="failed",
            error_message=last_error,
        )

    def _sync_entity(self, entity_name: str, run_id: str) -> EntitySyncResult:
        """
        Sync a single entity through the full pipeline.

        Watermark is updated only after all steps succeed.
        """
        steps: list[dict[str, Any]] = []
        entity_config = DataTransformer.get_entity_config(entity_name)
        source_table = entity_config["source_table"]
        date_column = entity_config["date_column"]
        key_columns = entity_config["key_columns"]

        # Step 1: Extract
        extraction = self._execute_step(
            steps,
            "extract",
            lambda: self.extractor.extract_incremental(
                table_name=source_table,
                date_column=date_column,
            ),
        )

        # Empty delta is valid — skip remaining steps, no watermark update needed
        if extraction.record_count == 0:
            steps.append({"step": "skip", "reason": "empty_delta"})
            return EntitySyncResult(
                entity_name=entity_name,
                status="success",
                record_count=0,
                watermark_updated=False,
                steps=steps,
            )

        df = extraction.dataframe

        # Step 2: Validate extract
        validation_report = self._execute_step(
            steps,
            "validate_extract",
            lambda: self.extractor.validate_extract(
                df=df,
                table_name=source_table,
                key_columns=key_columns,
                required_columns=key_columns,
            ),
        )

        if not validation_report["passed"]:
            self.loader.write_errors(
                df=df,
                entity_name=entity_name,
                run_id=run_id,
                error_reason=f"Extract validation failed: {validation_report['issues']}",
            )
            return EntitySyncResult(
                entity_name=entity_name,
                status="failed",
                record_count=extraction.record_count,
                watermark_updated=False,
                error_message="Extract validation failed",
                steps=steps,
            )

        # Step 3: Transform
        transformer = DataTransformer(entity_name)
        transformed_df = self._execute_step(
            steps,
            "transform",
            lambda: transformer.transform(df, run_id=run_id),
        )

        # Step 4: Load to staging
        staging_result = self._execute_step(
            steps,
            "load_staging",
            lambda: self.loader.load_to_staging(
                df=transformed_df,
                entity_name=entity_name,
                run_id=run_id,
            ),
        )

        # Step 5: Validate staging
        quality_checker = DataQualityChecker(entity_name)
        quality_report = self._execute_step(
            steps,
            "validate_staging",
            lambda: quality_checker.validate_staging(transformed_df),
        )

        if not quality_report["passed"]:
            self.loader.write_errors(
                df=transformed_df,
                entity_name=entity_name,
                run_id=run_id,
                error_reason=f"Staging quality check failed: {quality_report['issues']}",
            )
            return EntitySyncResult(
                entity_name=entity_name,
                status="failed",
                record_count=extraction.record_count,
                watermark_updated=False,
                error_message="Staging quality check failed",
                steps=steps,
            )

        # Step 6: Promote to production
        production_result = self._execute_step(
            steps,
            "promote_production",
            lambda: self.loader.promote_to_production(
                df=transformed_df,
                entity_name=entity_name,
                run_id=run_id,
            ),
        )

        # Step 7: Update watermark (only after all steps succeed)
        if extraction.watermark_value:
            self.extractor.update_watermark(source_table, extraction.watermark_value)
            steps.append({
                "step": "update_watermark",
                "table": source_table,
                "watermark": extraction.watermark_value,
                "status": "success",
            })

        # Step 8: Log entity result (handled by caller via monitor)
        steps.append({
            "step": "entity_complete",
            "staging_path": staging_result.get("path"),
            "production_path": production_result.get("path"),
            "status": "success",
        })

        return EntitySyncResult(
            entity_name=entity_name,
            status="success",
            record_count=extraction.record_count,
            watermark_updated=bool(extraction.watermark_value),
            steps=steps,
        )

    def _execute_step(
        self,
        steps: list[dict[str, Any]],
        step_name: str,
        func: Callable[[], Any],
    ) -> Any:
        """Execute a pipeline step with logging; raises on failure."""
        logger.info("Executing step: %s", step_name)
        try:
            result = func()
            steps.append({"step": step_name, "status": "success"})
            return result
        except Exception as exc:
            steps.append({"step": step_name, "status": "failed", "error": str(exc)})
            logger.error("Step %s failed: %s", step_name, exc)
            raise


def _build_config_from_env() -> PipelineConfig:
    """Build pipeline config from environment variables."""
    erp_conn = os.environ.get("ERP_CONNECTION_STRING", "")
    if not erp_conn:
        raise ValueError("ERP_CONNECTION_STRING environment variable is required")

    return PipelineConfig(
        erp_connection_string=erp_conn,
        azure_storage_connection_string=os.environ.get("AZURE_STORAGE_CONNECTION_STRING"),
        watermark_store_path=os.environ.get("WATERMARK_STORE_PATH", "data/watermarks.json"),
        local_fallback_path=os.environ.get("LOCAL_FALLBACK_PATH", "data/landing"),
        max_retries=int(os.environ.get("PIPELINE_MAX_RETRIES", "3")),
    )


def main() -> None:
    """CLI entry point for incremental sync pipeline."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    config = _build_config_from_env()
    pipeline = IncrementalSyncPipeline(config)
    result = pipeline.run()
    print(result)


if __name__ == "__main__":
    main()
