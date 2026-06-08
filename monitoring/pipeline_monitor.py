"""
Pipeline health checks and alerting hooks.

Integrates with Azure Monitor / Logic App in production deployments.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)


class PipelineStatus(str, Enum):
    """Pipeline run status values."""

    SUCCESS = "success"
    FAILED = "failed"
    IN_PROGRESS = "in_progress"
    PARTIAL = "partial"


@dataclass
class PipelineRunResult:
    """Structured pipeline run outcome for monitoring and audit."""

    run_id: str
    pipeline_name: str
    status: PipelineStatus
    started_at: str
    completed_at: Optional[str] = None
    entity_results: list[dict[str, Any]] = field(default_factory=list)
    error_message: Optional[str] = None
    alert_sent: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize to dictionary."""
        data = asdict(self)
        data["status"] = self.status.value
        return data


class PipelineMonitor:
    """
    Monitor pipeline health and emit alerts on failure.

    Local development writes run history to JSON log file.
    Production integrates with Azure Monitor via alert payload structure.
    """

    def __init__(self, log_path: Optional[str | Path] = None) -> None:
        self.log_path = Path(log_path) if log_path else Path("logs/pipeline_runs.jsonl")
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

    def log_run_start(self, run_id: str, pipeline_name: str) -> PipelineRunResult:
        """Record pipeline run start."""
        result = PipelineRunResult(
            run_id=run_id,
            pipeline_name=pipeline_name,
            status=PipelineStatus.IN_PROGRESS,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        self._append_log(result)
        logger.info("Pipeline started: %s (run_id=%s)", pipeline_name, run_id)
        return result

    def log_entity_result(
        self,
        run_result: PipelineRunResult,
        entity_name: str,
        status: PipelineStatus,
        details: dict[str, Any],
    ) -> None:
        """Record per-entity pipeline step outcome."""
        run_result.entity_results.append({
            "entity_name": entity_name,
            "status": status.value,
            "details": details,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        })

    def log_run_complete(
        self,
        run_result: PipelineRunResult,
        status: PipelineStatus,
        error_message: Optional[str] = None,
    ) -> PipelineRunResult:
        """Record pipeline run completion and trigger alert if failed."""
        run_result.status = status
        run_result.completed_at = datetime.now(timezone.utc).isoformat()
        run_result.error_message = error_message

        if status == PipelineStatus.FAILED:
            run_result.alert_sent = self._send_alert(run_result)

        self._append_log(run_result)
        logger.info(
            "Pipeline completed: %s — %s (run_id=%s)",
            run_result.pipeline_name,
            status.value,
            run_result.run_id,
        )
        return run_result

    def _append_log(self, result: PipelineRunResult) -> None:
        """Append run result to JSONL log."""
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(result.to_dict(), default=str) + "\n")

    def _send_alert(self, result: PipelineRunResult) -> bool:
        """
        Emit alert payload for Azure Monitor / Logic App integration.

        Returns True if alert payload was generated (production would send via webhook).
        """
        alert_payload = {
            "alert_type": "pipeline_failure",
            "pipeline_name": result.pipeline_name,
            "run_id": result.run_id,
            "error_message": result.error_message,
            "started_at": result.started_at,
            "completed_at": result.completed_at,
            "entity_results": result.entity_results,
            "severity": "critical",
        }
        logger.critical("ALERT: Pipeline failure — %s", json.dumps(alert_payload))
        return True

    def get_recent_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        """Read recent pipeline runs from log file."""
        if not self.log_path.exists():
            return []

        lines = self.log_path.read_text(encoding="utf-8").strip().split("\n")
        runs = [json.loads(line) for line in lines if line]
        return runs[-limit:]

    def health_check(self) -> dict[str, Any]:
        """
        Pipeline health check for monitoring endpoints.

        Returns overall health based on recent run success rate.
        """
        recent = self.get_recent_runs(limit=5)
        if not recent:
            return {
                "healthy": True,
                "message": "No recent runs recorded",
                "checked_at": datetime.now(timezone.utc).isoformat(),
            }

        completed = [r for r in recent if r.get("status") != PipelineStatus.IN_PROGRESS.value]
        failures = [r for r in completed if r.get("status") == PipelineStatus.FAILED.value]

        healthy = len(failures) == 0
        return {
            "healthy": healthy,
            "recent_runs": len(recent),
            "recent_failures": len(failures),
            "last_run_status": recent[-1].get("status"),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }
