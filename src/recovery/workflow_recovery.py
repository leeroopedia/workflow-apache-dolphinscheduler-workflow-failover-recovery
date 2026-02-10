"""
Workflow recovery service that processes failover commands.

Mirrors the IWorkflowControlClient.triggerFromFailureTasks and triggerFromSuspendTasks
methods, which restart a workflow instance from its failure/suspend point.

The recovery process:
  1. Reads the failover command from the command queue.
  2. Restores the workflow instance state from the command parameters.
  3. Identifies completed vs. pending tasks.
  4. Re-queues only the pending tasks for dispatch.
"""

from __future__ import annotations

import logging
from typing import Dict, List, Optional

from src.models.command import Command, CommandType, WorkflowFailoverCommandParam
from src.models.task import TaskExecutionStatus, TaskInstance
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance

logger = logging.getLogger(__name__)


class WorkflowRecoveryService:
    """Processes failover recovery commands to resume workflow execution.

    Acts as the implementation behind IWorkflowControlClient's recovery methods.

    Args:
        workflow_repository: Maps workflow_id -> WorkflowInstance.
        task_repository: Maps task_id -> TaskInstance.
        new_master_address: The address of the master that will take over recovered workflows.
    """

    def __init__(
        self,
        workflow_repository: Dict[int, WorkflowInstance],
        task_repository: Dict[int, TaskInstance],
        new_master_address: str,
    ) -> None:
        self._workflow_repo = workflow_repository
        self._task_repo = task_repository
        self._new_master_address = new_master_address

    def process_recovery_command(self, command: Command) -> bool:
        """Process a recovery command and resume the workflow.

        Args:
            command: The failover recovery command.

        Returns:
            True if recovery was successful, False otherwise.
        """
        if command.command_type != CommandType.RECOVER_TOLERANCE_FAULT_PROCESS:
            logger.warning("Unexpected command type: %s", command.command_type)
            return False

        workflow_id = command.workflow_instance_id
        if workflow_id is None or workflow_id not in self._workflow_repo:
            logger.error("Workflow instance %s not found for recovery", workflow_id)
            return False

        workflow = self._workflow_repo[workflow_id]

        # Parse the failover parameters to get the original state
        param = WorkflowFailoverCommandParam.from_json(command.command_param)
        original_state = param.workflow_execution_status

        logger.info(
            "Recovering workflow [id=%d, name=%s] from state %s",
            workflow.id,
            workflow.name,
            original_state.value,
        )

        # Reassign to this master
        workflow.host = self._new_master_address

        # Determine recovery strategy based on original state
        if original_state == WorkflowExecutionStatus.RUNNING_EXECUTION:
            return self._recover_from_failure_tasks(workflow)
        elif original_state in (
            WorkflowExecutionStatus.READY_PAUSE,
            WorkflowExecutionStatus.PAUSE,
        ):
            return self._recover_from_suspend_tasks(workflow)
        elif original_state in (
            WorkflowExecutionStatus.READY_STOP,
            WorkflowExecutionStatus.STOP,
        ):
            return self._recover_from_suspend_tasks(workflow)
        else:
            return self._recover_from_failure_tasks(workflow)

    def _recover_from_failure_tasks(self, workflow: WorkflowInstance) -> bool:
        """Resume a workflow by re-running only its failed/pending tasks.

        Completed tasks are preserved. Tasks in DISPATCH, RUNNING_EXECUTION,
        FAILURE, or NEED_FAULT_TOLERANCE states are reset to SUBMITTED_SUCCESS
        for re-dispatch.

        Args:
            workflow: The workflow instance to recover.

        Returns:
            True if any tasks were recovered.
        """
        tasks = self._get_workflow_tasks(workflow.id)
        recovered_count = 0

        for task in tasks:
            if task.state == TaskExecutionStatus.SUCCESS:
                logger.debug("Task [id=%d, name=%s] already completed, skipping", task.id, task.name)
                continue

            if task.state in (
                TaskExecutionStatus.DISPATCH,
                TaskExecutionStatus.RUNNING_EXECUTION,
                TaskExecutionStatus.FAILURE,
                TaskExecutionStatus.NEED_FAULT_TOLERANCE,
            ):
                task.state = TaskExecutionStatus.SUBMITTED_SUCCESS
                task.host = ""  # Clear host for re-dispatch
                recovered_count += 1
                logger.info(
                    "Task [id=%d, name=%s] reset for re-dispatch",
                    task.id,
                    task.name,
                )

        # Restore workflow to running state
        workflow.state = WorkflowExecutionStatus.RUNNING_EXECUTION
        logger.info(
            "Workflow [id=%d] recovered: %d tasks reset for re-dispatch",
            workflow.id,
            recovered_count,
        )
        return recovered_count > 0

    def _recover_from_suspend_tasks(self, workflow: WorkflowInstance) -> bool:
        """Resume a paused/stopped workflow by re-running suspended tasks.

        Args:
            workflow: The workflow instance to recover.

        Returns:
            True if any tasks were recovered.
        """
        tasks = self._get_workflow_tasks(workflow.id)
        recovered_count = 0

        for task in tasks:
            if task.state in (TaskExecutionStatus.PAUSE, TaskExecutionStatus.KILL):
                task.state = TaskExecutionStatus.SUBMITTED_SUCCESS
                task.host = ""
                recovered_count += 1
                logger.info(
                    "Suspended task [id=%d, name=%s] reset for re-dispatch",
                    task.id,
                    task.name,
                )

        workflow.state = WorkflowExecutionStatus.RUNNING_EXECUTION
        logger.info(
            "Workflow [id=%d] recovered from suspend: %d tasks reset",
            workflow.id,
            recovered_count,
        )
        return recovered_count > 0

    def _get_workflow_tasks(self, workflow_id: int) -> List[TaskInstance]:
        """Get all tasks belonging to a workflow instance."""
        return [t for t in self._task_repo.values() if t.workflow_instance_id == workflow_id]
