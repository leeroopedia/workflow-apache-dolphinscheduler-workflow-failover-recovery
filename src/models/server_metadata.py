"""
Server metadata models for Master and Worker nodes in the DolphinScheduler cluster.

Mirrors the Java classes:
  - MasterServerMetadata
  - WorkerServerMetadata
  - ServerStatus
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional


class ServerStatus(Enum):
    """Health status of a cluster node."""

    NORMAL = "NORMAL"
    BUSY = "BUSY"
    ABNORMAL = "ABNORMAL"


@dataclass
class MasterServerMetadata:
    """Metadata for a Master node in the cluster.

    Attributes:
        address: The host:port identifier of this master.
        server_startup_time: Epoch millis when this master started.
        server_status: Current health status.
        process_id: OS process ID of the master JVM.
    """

    address: str
    server_startup_time: int = field(default_factory=lambda: int(time.time() * 1000))
    server_status: ServerStatus = ServerStatus.NORMAL
    process_id: int = 0

    def is_normal(self) -> bool:
        return self.server_status == ServerStatus.NORMAL

    def __lt__(self, other: MasterServerMetadata) -> bool:
        """Sort masters by address for deterministic slot assignment."""
        return self.address < other.address


@dataclass
class WorkerServerMetadata:
    """Metadata for a Worker node in the cluster.

    Attributes:
        address: The host:port identifier of this worker.
        server_startup_time: Epoch millis when this worker started.
        server_status: Current health status.
        process_id: OS process ID of the worker JVM.
        worker_groups: Groups this worker belongs to (e.g. 'default', 'gpu').
    """

    address: str
    server_startup_time: int = field(default_factory=lambda: int(time.time() * 1000))
    server_status: ServerStatus = ServerStatus.NORMAL
    process_id: int = 0
    worker_groups: List[str] = field(default_factory=lambda: ["default"])

    def is_normal(self) -> bool:
        return self.server_status == ServerStatus.NORMAL
