"""
Task dispatcher for assigning recovered tasks to healthy workers.

Mirrors the WorkerGroupDispatcherCoordinator and TaskDispatchableEventBus
pattern from the Java implementation. Uses round-robin load balancing
across healthy workers in the target worker group.
"""

from __future__ import annotations

import logging
from typing import Dict, List, Optional

from src.cluster.worker_clusters import WorkerClusters
from src.models.task import TaskExecutionStatus, TaskInstance

logger = logging.getLogger(__name__)


class TaskDispatcher:
    """Dispatches tasks to available workers using round-robin load balancing.

    When a task needs to be (re-)dispatched after failover, the dispatcher:
      1. Resolves the target worker group from the task.
      2. Finds healthy workers in that group.
      3. Selects a worker using round-robin.
      4. Updates the task's host and state to reflect the dispatch.

    Args:
        worker_clusters: The WorkerClusters instance for resolving available workers.
    """

    def __init__(self, worker_clusters: WorkerClusters) -> None:
        self._worker_clusters = worker_clusters
        # Round-robin index per worker group
        self._rr_index: Dict[str, int] = {}

    def dispatch_task(self, task: TaskInstance) -> bool:
        """Dispatch a task to an available worker in its target group.

        Args:
            task: The task instance to dispatch.

        Returns:
            True if the task was successfully assigned to a worker.
        """
        worker_group = task.worker_group

        # Verify the worker group exists
        if not self._worker_clusters.contains_worker_group(worker_group):
            logger.error(
                "Worker group '%s' not available for task [id=%d, name=%s]",
                worker_group,
                task.id,
                task.name,
            )
            return False

        # Get healthy workers in the group
        addresses = self._worker_clusters.get_normal_worker_addresses_by_group(worker_group)
        if not addresses:
            logger.error(
                "No healthy workers in group '%s' for task [id=%d, name=%s]",
                worker_group,
                task.id,
                task.name,
            )
            return False

        # Round-robin selection
        idx = self._rr_index.get(worker_group, 0)
        selected = addresses[idx % len(addresses)]
        self._rr_index[worker_group] = idx + 1

        # Update task assignment
        task.host = selected
        task.state = TaskExecutionStatus.DISPATCH
        logger.info(
            "Task [id=%d, name=%s] dispatched to worker %s (group=%s)",
            task.id,
            task.name,
            selected,
            worker_group,
        )
        return True

    def dispatch_all_pending(self, tasks: List[TaskInstance]) -> int:
        """Dispatch all tasks in SUBMITTED_SUCCESS state.

        Args:
            tasks: List of task instances to check and dispatch.

        Returns:
            Number of tasks successfully dispatched.
        """
        count = 0
        for task in tasks:
            if task.state == TaskExecutionStatus.SUBMITTED_SUCCESS:
                if self.dispatch_task(task):
                    count += 1
        return count
