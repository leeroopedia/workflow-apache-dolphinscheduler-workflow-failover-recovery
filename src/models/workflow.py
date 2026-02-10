"""
Workflow instance model representing a running or completed workflow execution.

Mirrors the Java entity WorkflowInstance and enum WorkflowExecutionStatus.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional


class WorkflowExecutionStatus(Enum):
    """Execution status of a workflow instance."""

    SUBMITTED_SUCCESS = "SUBMITTED_SUCCESS"
    RUNNING_EXECUTION = "RUNNING_EXECUTION"
    READY_PAUSE = "READY_PAUSE"
    PAUSE = "PAUSE"
    READY_STOP = "READY_STOP"
    STOP = "STOP"
    FAILURE = "FAILURE"
    SUCCESS = "SUCCESS"
    FAILOVER = "FAILOVER"
    SERIAL_WAIT = "SERIAL_WAIT"

    def is_finished(self) -> bool:
        return self in (
            WorkflowExecutionStatus.SUCCESS,
            WorkflowExecutionStatus.FAILURE,
            WorkflowExecutionStatus.STOP,
            WorkflowExecutionStatus.PAUSE,
        )


@dataclass
class WorkflowInstance:
    """Represents a single execution of a workflow definition.

    Attributes:
        id: Unique instance identifier.
        name: Human-readable workflow name.
        workflow_definition_code: Code of the workflow definition.
        workflow_definition_version: Version of the workflow definition.
        state: Current execution status.
        host: Address of the Master managing this instance.
        start_time: When execution started.
        restart_time: When execution was restarted (after failover).
    """

    id: int
    name: str
    workflow_definition_code: int
    workflow_definition_version: int = 1
    state: WorkflowExecutionStatus = WorkflowExecutionStatus.RUNNING_EXECUTION
    host: str = ""
    start_time: Optional[datetime] = field(default_factory=datetime.now)
    restart_time: Optional[datetime] = None
