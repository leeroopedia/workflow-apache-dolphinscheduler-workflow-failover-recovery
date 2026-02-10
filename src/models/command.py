"""
Command models used to queue failover recovery operations.

Mirrors the Java classes Command, CommandType, and WorkflowFailoverCommandParam.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from src.models.workflow import WorkflowExecutionStatus


class CommandType(Enum):
    """Types of commands processed by the Master's command engine."""

    START_PROCESS = "START_PROCESS"
    RECOVER_TOLERANCE_FAULT_PROCESS = "RECOVER_TOLERANCE_FAULT_PROCESS"
    RECOVER_SUSPENDED_PROCESS = "RECOVER_SUSPENDED_PROCESS"
    REPEAT_RUNNING = "REPEAT_RUNNING"
    SCHEDULER = "SCHEDULER"


@dataclass
class WorkflowFailoverCommandParam:
    """Parameters carried by a failover recovery command.

    Preserves the workflow's execution status before failover so that
    the recovered instance can be restored to its pre-failure state.

    Attributes:
        workflow_execution_status: The workflow state before the failover occurred.
    """

    workflow_execution_status: WorkflowExecutionStatus = WorkflowExecutionStatus.RUNNING_EXECUTION

    def to_json(self) -> str:
        return json.dumps({"workflowExecutionStatus": self.workflow_execution_status.value})

    @classmethod
    def from_json(cls, json_str: str) -> WorkflowFailoverCommandParam:
        data = json.loads(json_str)
        return cls(
            workflow_execution_status=WorkflowExecutionStatus(data["workflowExecutionStatus"])
        )


@dataclass
class Command:
    """A queued command for the Master's command engine to process.

    Attributes:
        id: Auto-generated command identifier.
        command_type: The type of operation to perform.
        command_param: Serialized JSON parameters for the command.
        workflow_definition_code: Code of the target workflow definition.
        workflow_definition_version: Version of the target workflow definition.
        workflow_instance_id: ID of the workflow instance (for recovery commands).
    """

    command_type: CommandType
    command_param: str = ""
    workflow_definition_code: int = 0
    workflow_definition_version: int = 1
    workflow_instance_id: Optional[int] = None
    id: Optional[int] = field(default=None)
