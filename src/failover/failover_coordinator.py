"""
Central failover coordinator that orchestrates master and worker failover.

Mirrors the Java class FailoverCoordinator which:
  - Handles global master failover on startup
  - Handles individual master/worker failover events
  - Uses distributed locks to prevent concurrent failover
  - Manages failover markers in the registry

This is the core orchestration component that ties together failure detection,
workflow failover, task failover, and state reconciliation.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Callable, Dict, List, Optional

from src.cluster.cluster_manager import ClusterManager
from src.failover.workflow_failover import WorkflowFailoverHandler
from src.models.command import Command
from src.models.events import (
    GlobalMasterFailoverEvent,
    MasterFailoverEvent,
    WorkerFailoverEvent,
)
from src.models.server_metadata import MasterServerMetadata
from src.models.task import TaskExecutionStatus, TaskInstance
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance
from src.registry.registry_client import RegistryClient

logger = logging.getLogger(__name__)

FAILOVER_LOCK_PATH = "/dolphinscheduler/lock/failover"
FAILOVER_FINISH_NODES_PREFIX = "/dolphinscheduler/failover/finish"
SEVEN_DAYS_MS = 7 * 24 * 60 * 60 * 1000


class FailoverCoordinator:
    """Coordinates the end-to-end failover process for both master and worker failures.

    Responsibilities:
      1. Global failover on startup: scans for orphaned workflows and recovers them.
      2. Master failover: identifies workflows on the crashed master and creates recovery commands.
      3. Worker failover: identifies tasks on the crashed worker and re-dispatches them.
      4. Cleanup: removes stale failover markers from the registry.

    Args:
        registry_client: For distributed locking and failover marker storage.
        cluster_manager: For querying the current cluster topology.
        workflow_failover: Handler for individual workflow failover operations.
        workflow_repository: Dict mapping workflow_id -> WorkflowInstance (simulating DB).
        task_repository: Dict mapping task_id -> TaskInstance (simulating DB).
        command_sink: Callable to queue recovery commands.
        task_failover_callback: Callable invoked for each task that needs re-dispatch.
    """

    def __init__(
        self,
        registry_client: RegistryClient,
        cluster_manager: ClusterManager,
        workflow_failover: WorkflowFailoverHandler,
        workflow_repository: Dict[int, WorkflowInstance],
        task_repository: Dict[int, TaskInstance],
        command_sink: Callable[[Command], None],
        task_failover_callback: Optional[Callable[[TaskInstance], None]] = None,
    ) -> None:
        self._registry = registry_client
        self._cluster_manager = cluster_manager
        self._workflow_failover = workflow_failover
        self._workflow_repo = workflow_repository
        self._task_repo = task_repository
        self._command_sink = command_sink
        self._task_failover_callback = task_failover_callback

    def global_master_failover(self, event: GlobalMasterFailoverEvent) -> None:
        """Perform a global scan for workflows that need failover recovery.

        Called once on master startup. Scans all unfinished workflow instances
        and checks whether their assigned master is still alive. If not,
        triggers failover for each orphaned workflow.

        Args:
            event: The global failover event with the scan timestamp.
        """
        start_time = time.time()
        logger.info("Global master failover starting")

        # Find all master addresses that have unfinished workflows
        masters_with_workflows: Dict[str, List[WorkflowInstance]] = {}
        for wf in self._workflow_repo.values():
            if not wf.state.is_finished() and wf.host:
                masters_with_workflows.setdefault(wf.host, []).append(wf)

        for master_address, workflows in masters_with_workflows.items():
            alive_master = self._cluster_manager.master_clusters.get_server(master_address)
            if alive_master:
                # Master is alive; use its startup time as the failover deadline
                deadline = alive_master.server_startup_time
                logger.info("Master %s is alive, using startup time %d as deadline", master_address, deadline)
            else:
                # Master is not alive; use the event time as deadline
                deadline = int(event.event_time.timestamp() * 1000)
                logger.info("Master %s is not alive, using event time as deadline", master_address)

            failover_node = f"{FAILOVER_FINISH_NODES_PREFIX}/global/{master_address}"
            self._do_master_failover(master_address, deadline, failover_node)

        elapsed = (time.time() - start_time) * 1000
        logger.info("Global master failover finished, cost: %.0fms", elapsed)

    def failover_master(self, event: MasterFailoverEvent) -> None:
        """Handle a single master node failure.

        Checks if the master is still alive (possible reconnection), and if not,
        triggers failover for all workflows on that master.

        Args:
            event: The master failover event with server metadata and detection time.
        """
        metadata = event.master_server_metadata
        logger.info("Master [%s] failover starting", metadata.address)

        # Check if the master reconnected with the same startup time
        alive_master = self._cluster_manager.master_clusters.get_server(metadata.address)
        if alive_master and alive_master.server_startup_time == metadata.server_startup_time:
            logger.info(
                "Master %s reconnected to registry with same startup time, skipping failover",
                metadata.address,
            )
            return

        failover_node = (
            f"{FAILOVER_FINISH_NODES_PREFIX}/{metadata.address}"
            f"/{metadata.server_startup_time}/{metadata.process_id}"
        )
        self._do_master_failover(
            metadata.address,
            int(event.event_time.timestamp() * 1000),
            failover_node,
        )

    def failover_worker(self, event: WorkerFailoverEvent) -> None:
        """Handle a single worker node failure.

        Identifies all tasks running on the failed worker and triggers
        task-level failover (re-dispatch to a healthy worker).

        Args:
            event: The worker failover event with server metadata.
        """
        metadata = event.worker_server_metadata
        logger.info("Worker [%s] failover starting", metadata.address)

        # Check if the worker reconnected
        alive_worker = self._cluster_manager.worker_clusters.get_server(metadata.address)
        if alive_worker and alive_worker.server_startup_time == metadata.server_startup_time:
            logger.info(
                "Worker %s reconnected with same startup time, skipping failover",
                metadata.address,
            )
            return

        start_time = time.time()
        deadline = datetime.now()

        # Find tasks assigned to the failed worker
        tasks_to_failover = self._get_failover_tasks_for_worker(metadata.address, deadline)

        for task in tasks_to_failover:
            if self._task_failover_callback:
                self._task_failover_callback(task)
            else:
                logger.info(
                    "Task [id=%d, name=%s] on worker %s needs re-dispatch",
                    task.id,
                    task.name,
                    metadata.address,
                )

        # Record failover marker
        failover_node = (
            f"{FAILOVER_FINISH_NODES_PREFIX}/{metadata.address}"
            f"/{metadata.server_startup_time}/{metadata.process_id}"
        )
        self._registry.persist(failover_node, str(int(time.time() * 1000)))

        elapsed = (time.time() - start_time) * 1000
        logger.info(
            "Worker [%s] failover %d tasks finished, cost: %.0fms",
            metadata.address,
            len(tasks_to_failover),
            elapsed,
        )

    def clean_history_failover_marks(self) -> None:
        """Remove failover markers older than 7 days from the registry.

        This prevents the registry from accumulating stale failover records
        indefinitely.
        """
        suffixes = self._registry.get_children_keys(FAILOVER_FINISH_NODES_PREFIX)
        if not suffixes:
            return

        now_ms = int(time.time() * 1000)
        for suffix in suffixes:
            full_path = f"{FAILOVER_FINISH_NODES_PREFIX}/{suffix}"
            try:
                value = self._registry.get(full_path)
                if value and now_ms - int(value) > SEVEN_DAYS_MS:
                    self._registry.remove(full_path)
                    logger.info("Cleaned stale failover marker: %s", full_path)
            except Exception:
                logger.exception("Failed to clean failover marker: %s", full_path)

    def _do_master_failover(
        self,
        master_address: str,
        workflow_failover_deadline_ms: int,
        failover_node_path: str,
    ) -> None:
        """Execute master failover with distributed lock protection.

        Steps:
          1. Acquire a distributed lock to prevent concurrent failover.
          2. Check if this failover has already been processed (idempotency).
          3. Find workflows that need failover.
          4. Execute failover for each workflow.
          5. Record the failover marker in the registry.

        Args:
            master_address: Address of the failed master.
            workflow_failover_deadline_ms: Epoch millis deadline for filtering workflows.
            failover_node_path: Registry path for the failover completion marker.
        """
        start_time = time.time()
        lock_path = f"{FAILOVER_LOCK_PATH}/{master_address}"
        self._registry.get_lock(lock_path)
        try:
            # Idempotency check
            if self._registry.exists(failover_node_path):
                existing_value = self._registry.get(failover_node_path)
                if existing_value == str(workflow_failover_deadline_ms):
                    logger.info(
                        "Master %s already failovered at %s, skipping",
                        master_address,
                        failover_node_path,
                    )
                    return

            # Find affected workflows
            workflows = self._get_failover_workflows_for_master(
                master_address,
                datetime.fromtimestamp(workflow_failover_deadline_ms / 1000),
            )

            # Execute failover for each
            for wf in workflows:
                self._workflow_failover.failover_workflow(wf)

            # Record completion
            self._registry.persist(failover_node_path, str(workflow_failover_deadline_ms))

            elapsed = (time.time() - start_time) * 1000
            logger.info(
                "Master [%s] failover %d workflows finished, cost: %.0fms",
                master_address,
                len(workflows),
                elapsed,
            )
        finally:
            self._registry.release_lock(lock_path)

    def _get_failover_workflows_for_master(
        self, master_address: str, deadline: datetime
    ) -> List[WorkflowInstance]:
        """Find workflows that were running on the failed master and need recovery.

        Filters by:
          - Workflow host matches the failed master address.
          - Workflow state is not finished.
          - Workflow start/restart time is before the failover deadline.

        Args:
            master_address: Address of the failed master.
            deadline: Only workflows started before this time are eligible.

        Returns:
            List of workflow instances needing failover.
        """
        result = []
        for wf in self._workflow_repo.values():
            if wf.host != master_address:
                continue
            if wf.state.is_finished():
                continue

            # Use restart_time if available, otherwise start_time
            check_time = wf.restart_time or wf.start_time
            if check_time and check_time < deadline:
                result.append(wf)

        return result

    def _get_failover_tasks_for_worker(
        self, worker_address: str, deadline: datetime
    ) -> List[TaskInstance]:
        """Find tasks that were running on the failed worker and need re-dispatch.

        Filters by:
          - Task host matches the failed worker address.
          - Task state is DISPATCH or RUNNING_EXECUTION.
          - Task submit time is before the deadline.

        Args:
            worker_address: Address of the failed worker.
            deadline: Only tasks submitted before this time are eligible.

        Returns:
            List of task instances needing re-dispatch.
        """
        eligible_states = {TaskExecutionStatus.DISPATCH, TaskExecutionStatus.RUNNING_EXECUTION}
        result = []
        for task in self._task_repo.values():
            if task.host != worker_address:
                continue
            if task.state not in eligible_states:
                continue
            if task.submit_time and task.submit_time < deadline:
                result.append(task)
        return result
