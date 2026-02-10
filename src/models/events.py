"""
Event models for cluster changes and failover triggers.

Mirrors the Java classes MasterFailoverEvent, WorkerFailoverEvent,
GlobalMasterFailoverEvent, and registry Event.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional

from src.models.server_metadata import MasterServerMetadata, WorkerServerMetadata


class ClusterEventType(Enum):
    """Type of cluster topology change detected by the registry."""

    ADD = "ADD"
    REMOVE = "REMOVE"
    UPDATE = "UPDATE"


@dataclass
class ClusterEvent:
    """A raw event from the registry indicating a cluster topology change.

    Attributes:
        event_type: Whether a node was added, removed, or updated.
        key: Registry path of the affected node.
        data: Serialized heartbeat data of the node.
    """

    event_type: ClusterEventType
    key: str
    data: str = ""


@dataclass
class MasterFailoverEvent:
    """Event raised when a Master node is detected as failed.

    Attributes:
        master_server_metadata: Metadata of the failed master.
        event_time: When the failure was detected.
    """

    master_server_metadata: MasterServerMetadata
    event_time: datetime = field(default_factory=datetime.now)


@dataclass
class WorkerFailoverEvent:
    """Event raised when a Worker node is detected as failed.

    Attributes:
        worker_server_metadata: Metadata of the failed worker.
        event_time: When the failure was detected.
    """

    worker_server_metadata: WorkerServerMetadata
    event_time: datetime = field(default_factory=datetime.now)


@dataclass
class GlobalMasterFailoverEvent:
    """Event raised on master startup to recover orphaned workflows.

    Attributes:
        event_time: When the global failover scan was initiated.
    """

    event_time: datetime = field(default_factory=datetime.now)
