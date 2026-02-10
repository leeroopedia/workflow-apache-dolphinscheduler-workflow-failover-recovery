"""
Workflow-level failover: transitions a workflow to FAILOVER state and queues a recovery command.

Mirrors the Java class WorkflowFailover which:
  1. Updates the workflow instance state to FAILOVER
  2. Creates a Command with WorkflowFailoverCommandParam
  3. Inserts the command into the command table for the command engine to pick up

In this Python implementation, the 'command table' is an in-memory list
managed by the WorkflowRepository.
"""

from __future__ import annotations

import logging
from typing import Callable, List

from src.models.command import Command, CommandType, WorkflowFailoverCommandParam
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance

logger = logging.getLogger(__name__)


class WorkflowFailoverHandler:
    """Handles failover for a single workflow instance.

    Transitions the workflow to FAILOVER status and creates a recovery command
    that the command engine will later process to restart the workflow from
    its failure point.

    Args:
        command_sink: Callable that accepts a Command and persists it
            (e.g. appending to a command queue or writing to a database).
    """

    def __init__(self, command_sink: Callable[[Command], None]) -> None:
        self._command_sink = command_sink

    def failover_workflow(self, workflow: WorkflowInstance) -> None:
        """Execute failover for a single workflow instance.

        Steps:
          1. Record the current state.
          2. Transition the workflow to FAILOVER status.
          3. Create a recovery command with the original state preserved.
          4. Queue the command for the command engine.

        Args:
            workflow: The workflow instance to fail over.
        """
        original_state = workflow.state

        # Step 1: Update workflow state to FAILOVER
        workflow.state = WorkflowExecutionStatus.FAILOVER
        logger.info(
            "Workflow [id=%d, name=%s] state changed: %s -> FAILOVER",
            workflow.id,
            workflow.name,
            original_state.value,
        )

        # Step 2: Create the failover command with preserved state
        failover_param = WorkflowFailoverCommandParam(
            workflow_execution_status=original_state,
        )
        command = Command(
            command_type=CommandType.RECOVER_TOLERANCE_FAULT_PROCESS,
            command_param=failover_param.to_json(),
            workflow_definition_code=workflow.workflow_definition_code,
            workflow_definition_version=workflow.workflow_definition_version,
            workflow_instance_id=workflow.id,
        )

        # Step 3: Queue the command
        self._command_sink(command)
        logger.info(
            "Failover command queued for workflow [id=%d, name=%s, original_state=%s]",
            workflow.id,
            workflow.name,
            original_state.value,
        )
