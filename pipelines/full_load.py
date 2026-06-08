"""
Full load pipeline for initial migration and historical backfill.

Uses ERPExtractor.extract_full() — no watermark advancement.
Intended for one-time or ad-hoc runs, not ongoing operations.
"""

from __future__ import annotations

import logging
import os
import uuid
from dataclasses import dataclass
from typing import Any, Optional

from connectors.cloud_loader import CloudLoader
from connectors.data_transformer import DataTransformer, ENTITY_TABLE_MAP
from connectors.erp_extractor import ERPExtractor
from monitoring.pipeline_monitor import PipelineMonitor, PipelineStatus

logger = logging.getLogger(__name__)


@dataclass
class FullLoadConfig:
    """Configuration for full load pipeline."""

    erp_connection_string: str
    azure_storage_connection_string: Optional[str] = None
    local_fallback_path: str = "data/landing"
    entities: Optional[list[str]] = None


class FullLoadPipeline:
    """
    Full table extraction for initial migration or backfill.

    Does not update watermarks — run incremental sync after full load
    to establish ongoing delta extraction baseline.
    """

    PIPELINE_NAME = "full_load"

    def __init__(self, config: FullLoadConfig) -> None:
        self.config = config
        self.extractor = ERPExtractor(
            connection_string=config.erp_connection_string,
            watermark_store_path="data/watermarks.json",
        )
        self.loader = CloudLoader(
            connection_string=config.azure_storage_connection_string,
            local_fallback_path=config.local_fallback_path,
        )
        self.monitor = PipelineMonitor()
        self.entities = config.entities or list(ENTITY_TABLE_MAP.keys())

    def run(self, run_id: Optional[str] = None) -> dict[str, Any]:
        """Execute full load for all configured entities."""
        run_id = run_id or str(uuid.uuid4())
        run_result = self.monitor.log_run_start(run_id, self.PIPELINE_NAME)
        results: list[dict[str, Any]] = []
        failed = False

        for entity_name in self.entities:
            entity_config = DataTransformer.get_entity_config(entity_name)
            source_table = entity_config["source_table"]

            try:
                extraction = self.extractor.extract_full(source_table)
                validation = self.extractor.validate_extract(
                    df=extraction.dataframe,
                    table_name=source_table,
                    key_columns=entity_config["key_columns"],
                )

                if not validation["passed"]:
                    self.loader.write_errors(
                        df=extraction.dataframe,
                        entity_name=entity_name,
                        run_id=run_id,
                        error_reason="Full load validation failed",
                    )
                    failed = True
                    results.append({
                        "entity": entity_name,
                        "status": "failed",
                        "reason": "validation_failed",
                    })
                    break

                transformer = DataTransformer(entity_name)
                transformed = transformer.transform(extraction.dataframe, run_id=run_id)
                load_result = self.loader.promote_to_production(
                    df=transformed,
                    entity_name=entity_name,
                    run_id=run_id,
                )

                results.append({
                    "entity": entity_name,
                    "status": "success",
                    "record_count": extraction.record_count,
                    "path": load_result.get("path"),
                })

            except Exception as exc:
                failed = True
                results.append({
                    "entity": entity_name,
                    "status": "failed",
                    "error": str(exc),
                })
                break

        status = PipelineStatus.FAILED if failed else PipelineStatus.SUCCESS
        self.monitor.log_run_complete(run_result, status)
        self.extractor.close()

        return {"run_id": run_id, "pipeline": self.PIPELINE_NAME, "status": status.value, "entities": results}


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    config = FullLoadConfig(
        erp_connection_string=os.environ["ERP_CONNECTION_STRING"],
        azure_storage_connection_string=os.environ.get("AZURE_STORAGE_CONNECTION_STRING"),
    )
    pipeline = FullLoadPipeline(config)
    print(pipeline.run())


if __name__ == "__main__":
    main()
