"""
Task instance model representing a single task execution within a workflow.

Mirrors the Java entity TaskInstance and enum TaskExecutionStatus.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional


class TaskExecutionStatus(Enum):
    """Execution status of a task instance."""

    SUBMITTED_SUCCESS = "SUBMITTED_SUCCESS"
    DISPATCH = "DISPATCH"
    RUNNING_EXECUTION = "RUNNING_EXECUTION"
    SUCCESS = "SUCCESS"
    FAILURE = "FAILURE"
    KILL = "KILL"
    PAUSE = "PAUSE"
    NEED_FAULT_TOLERANCE = "NEED_FAULT_TOLERANCE"


@dataclass
class TaskInstance:
    """Represents a single execution of a task within a workflow instance.

    Attributes:
        id: Unique task instance identifier.
        name: Human-readable task name.
        workflow_instance_id: ID of the parent workflow instance.
        state: Current execution status.
        host: Address of the Worker executing this task.
        submit_time: When the task was submitted for execution.
        worker_group: Target worker group for dispatch.
    """

    id: int
    name: str
    workflow_instance_id: int
    state: TaskExecutionStatus = TaskExecutionStatus.SUBMITTED_SUCCESS
    host: str = ""
    submit_time: Optional[datetime] = field(default_factory=datetime.now)
    worker_group: str = "default"
