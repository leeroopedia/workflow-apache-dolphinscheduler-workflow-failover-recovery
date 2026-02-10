"""
State reconciliation after failover recovery.

Verifies that all affected workflows and tasks have reached consistent states
after failover processing. Generates alerts for unrecoverable workflows and
cleans up stale failover markers.

Mirrors the reconciliation logic in FailoverCoordinator.globalMasterFailover,
cleanHistoryFailoverFinishedMarks, and the alert integration via IAlertOperator.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Callable, Dict, List, Optional

from src.models.task import TaskExecutionStatus, TaskInstance
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance
from src.registry.registry_client import RegistryClient

logger = logging.getLogger(__name__)


class StateReconciler:
    """Reconciles workflow and task states after failover, sends alerts, and cleans markers.

    Args:
        workflow_repository: Maps workflow_id -> WorkflowInstance.
        task_repository: Maps task_id -> TaskInstance.
        registry_client: For reading/cleaning failover markers.
        alert_callback: Optional callback to send alert notifications.
            Signature: (subject: str, content: str) -> None
    """

    def __init__(
        self,
        workflow_repository: Dict[int, WorkflowInstance],
        task_repository: Dict[int, TaskInstance],
        registry_client: RegistryClient,
        alert_callback: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._workflow_repo = workflow_repository
        self._task_repo = task_repository
        self._registry = registry_client
        self._alert_callback = alert_callback

    def reconcile(self) -> Dict[str, int]:
        """Run a full state reconciliation pass.

        Checks all workflows for inconsistent states and generates alerts
        for any that are stuck in FAILOVER status.

        Returns:
            Dict with reconciliation statistics:
              - 'total_checked': number of workflows checked
              - 'recovered': workflows that were successfully recovered
              - 'stuck': workflows still in FAILOVER state
              - 'alerts_sent': number of alerts generated
        """
        stats = {"total_checked": 0, "recovered": 0, "stuck": 0, "alerts_sent": 0}

        for wf in list(self._workflow_repo.values()):
            stats["total_checked"] += 1

            if wf.state == WorkflowExecutionStatus.FAILOVER:
                # Workflow still in FAILOVER state - it wasn't picked up by recovery
                logger.warning(
                    "Workflow [id=%d, name=%s] still in FAILOVER state",
                    wf.id,
                    wf.name,
                )
                stats["stuck"] += 1
                self._send_alert(
                    subject=f"Failover Alert: Workflow {wf.name} (id={wf.id})",
                    content=(
                        f"Workflow '{wf.name}' (instance {wf.id}) is stuck in FAILOVER state "
                        f"after recovery attempt. Manual intervention may be required. "
                        f"Original host: {wf.host}"
                    ),
                )
                stats["alerts_sent"] += 1
            elif wf.state == WorkflowExecutionStatus.RUNNING_EXECUTION:
                # Verify all tasks are in a consistent state
                tasks = [t for t in self._task_repo.values() if t.workflow_instance_id == wf.id]
                inconsistent = self._check_task_consistency(tasks)
                if inconsistent:
                    logger.warning(
                        "Workflow [id=%d] has %d tasks in inconsistent state",
                        wf.id,
                        len(inconsistent),
                    )
                else:
                    stats["recovered"] += 1

        logger.info(
            "Reconciliation complete: checked=%d, recovered=%d, stuck=%d, alerts=%d",
            stats["total_checked"],
            stats["recovered"],
            stats["stuck"],
            stats["alerts_sent"],
        )
        return stats

    def clean_failover_markers(self, max_age_days: int = 7) -> int:
        """Remove failover markers older than the specified age.

        Args:
            max_age_days: Maximum age in days before a marker is removed.

        Returns:
            Number of markers cleaned.
        """
        from src.failover.failover_coordinator import FAILOVER_FINISH_NODES_PREFIX

        suffixes = self._registry.get_children_keys(FAILOVER_FINISH_NODES_PREFIX)
        if not suffixes:
            return 0

        import time

        now_ms = int(time.time() * 1000)
        max_age_ms = max_age_days * 24 * 60 * 60 * 1000
        cleaned = 0

        for suffix in suffixes:
            full_path = f"{FAILOVER_FINISH_NODES_PREFIX}/{suffix}"
            try:
                value = self._registry.get(full_path)
                if value and now_ms - int(value) > max_age_ms:
                    self._registry.remove(full_path)
                    logger.info("Cleaned failover marker: %s", full_path)
                    cleaned += 1
            except Exception:
                logger.exception("Failed to clean failover marker: %s", full_path)

        return cleaned

    def _check_task_consistency(self, tasks: List[TaskInstance]) -> List[TaskInstance]:
        """Check if any tasks are in an inconsistent state.

        Returns tasks that are in NEED_FAULT_TOLERANCE state, which indicates
        they were not properly recovered.
        """
        return [t for t in tasks if t.state == TaskExecutionStatus.NEED_FAULT_TOLERANCE]

    def _send_alert(self, subject: str, content: str) -> None:
        """Send an alert notification about a failover event."""
        if self._alert_callback:
            try:
                self._alert_callback(subject, content)
                logger.info("Alert sent: %s", subject)
            except Exception:
                logger.exception("Failed to send alert: %s", subject)
        else:
            logger.info("Alert (no callback configured): %s - %s", subject, content)
