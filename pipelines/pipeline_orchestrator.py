"""
Pipeline orchestration logic for ERP-to-cloud integration.

Coordinates incremental sync, full load, and scheduling in the
local/portable layer. Azure Data Factory replaces this at enterprise scale.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from pipelines.full_load import FullLoadConfig, FullLoadPipeline
from pipelines.incremental_sync import IncrementalSyncPipeline, PipelineConfig

logger = logging.getLogger(__name__)


class PipelineType(str, Enum):
    """Supported pipeline types."""

    INCREMENTAL = "incremental"
    FULL_LOAD = "full_load"


class PipelineOrchestrator:
    """
    Orchestrate ERP integration pipelines with scheduling hooks.

    In production, Azure Data Factory tumbling window triggers replace
    the schedule_incremental() method. This orchestrator demonstrates
    the coordination logic ADF implements natively.
    """

    def __init__(
        self,
        incremental_config: PipelineConfig,
        full_load_config: Optional[FullLoadConfig] = None,
    ) -> None:
        self.incremental_config = incremental_config
        self.full_load_config = full_load_config or FullLoadConfig(
            erp_connection_string=incremental_config.erp_connection_string,
            azure_storage_connection_string=incremental_config.azure_storage_connection_string,
            local_fallback_path=incremental_config.local_fallback_path,
        )

    def run_pipeline(
        self,
        pipeline_type: PipelineType,
        run_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """
        Execute specified pipeline type.

        Args:
            pipeline_type: incremental or full_load.
            run_id: Optional run identifier.

        Returns:
            Pipeline execution summary.
        """
        started_at = datetime.now(timezone.utc).isoformat()
        logger.info("Orchestrator starting %s pipeline at %s", pipeline_type.value, started_at)

        if pipeline_type == PipelineType.INCREMENTAL:
            pipeline = IncrementalSyncPipeline(self.incremental_config)
            result = pipeline.run(run_id=run_id)
        elif pipeline_type == PipelineType.FULL_LOAD:
            pipeline = FullLoadPipeline(self.full_load_config)
            result = pipeline.run(run_id=run_id)
        else:
            raise ValueError(f"Unknown pipeline type: {pipeline_type}")

        result["orchestrated_at"] = started_at
        return result

    def schedule_incremental(self, interval_hours: int = 4) -> dict[str, Any]:
        """
        Document scheduling contract for incremental sync.

        In production: ADF tumbling window trigger every 4 hours.
        This method runs once and documents the intended schedule.

        Args:
            interval_hours: Hours between incremental runs (default 4).

        Returns:
            Schedule metadata.
        """
        logger.info(
            "Incremental sync scheduled every %d hours (ADF tumbling window in production)",
            interval_hours,
        )
        return {
            "pipeline": PipelineType.INCREMENTAL.value,
            "schedule": f"every_{interval_hours}_hours",
            "trigger_type": "tumbling_window",
            "adf_equivalent": f"TumblingWindowTrigger(interval={interval_hours}, frequency=Hour)",
        }


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    config = PipelineConfig(
        erp_connection_string=os.environ["ERP_CONNECTION_STRING"],
        azure_storage_connection_string=os.environ.get("AZURE_STORAGE_CONNECTION_STRING"),
    )
    orchestrator = PipelineOrchestrator(config)
    result = orchestrator.run_pipeline(PipelineType.INCREMENTAL)
    print(result)


if __name__ == "__main__":
    main()
