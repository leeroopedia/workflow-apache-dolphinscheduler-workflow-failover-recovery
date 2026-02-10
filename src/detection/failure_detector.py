"""
Failure detector that listens for node removal events and raises failover events.

When the registry detects a heartbeat expiration, it fires a REMOVE event.
The FailureDetector translates these low-level events into typed failover events
(MasterFailoverEvent or WorkerFailoverEvent) and invokes registered handlers.

Mirrors the pattern in AbstractClusterSubscribeListener.onServerRemove() which
triggers the FailoverCoordinator in the Java implementation.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Callable, List, Optional

from src.models.events import (
    ClusterEvent,
    ClusterEventType,
    MasterFailoverEvent,
    WorkerFailoverEvent,
)
from src.models.server_metadata import MasterServerMetadata, WorkerServerMetadata
from src.cluster.master_clusters import MasterClusters
from src.cluster.worker_clusters import WorkerClusters

logger = logging.getLogger(__name__)

MasterFailoverHandler = Callable[[MasterFailoverEvent], None]
WorkerFailoverHandler = Callable[[WorkerFailoverEvent], None]


class FailureDetector:
    """Detects node failures by observing cluster remove events and dispatching failover events.

    Registers as a listener on both MasterClusters and WorkerClusters.
    When a node is removed, it creates the corresponding failover event
    and invokes all registered handlers.

    Args:
        master_clusters: The MasterClusters instance to observe.
        worker_clusters: The WorkerClusters instance to observe.
    """

    def __init__(
        self,
        master_clusters: MasterClusters,
        worker_clusters: WorkerClusters,
    ) -> None:
        self._master_clusters = master_clusters
        self._worker_clusters = worker_clusters
        self._master_failover_handlers: List[MasterFailoverHandler] = []
        self._worker_failover_handlers: List[WorkerFailoverHandler] = []

        # Wire up cluster listeners
        self._master_clusters.register_listener(self._on_master_event)
        self._worker_clusters.register_listener(self._on_worker_event)

    def register_master_failover_handler(self, handler: MasterFailoverHandler) -> None:
        """Register a handler to be called when a master failure is detected."""
        self._master_failover_handlers.append(handler)

    def register_worker_failover_handler(self, handler: WorkerFailoverHandler) -> None:
        """Register a handler to be called when a worker failure is detected."""
        self._worker_failover_handlers.append(handler)

    def _on_master_event(self, event_type: str, server: MasterServerMetadata) -> None:
        """Handle a master cluster change event.

        Only 'removed' events trigger failover. 'added' and 'updated' are ignored.
        """
        if event_type != "removed":
            return

        event = MasterFailoverEvent(
            master_server_metadata=server,
            event_time=datetime.now(),
        )
        logger.warning(
            "Master failure detected: %s (startup_time=%d, pid=%d)",
            server.address,
            server.server_startup_time,
            server.process_id,
        )
        for handler in self._master_failover_handlers:
            try:
                handler(event)
            except Exception:
                logger.exception("Error in master failover handler")

    def _on_worker_event(self, event_type: str, server: WorkerServerMetadata) -> None:
        """Handle a worker cluster change event."""
        if event_type != "removed":
            return

        event = WorkerFailoverEvent(
            worker_server_metadata=server,
            event_time=datetime.now(),
        )
        logger.warning(
            "Worker failure detected: %s (startup_time=%d, pid=%d)",
            server.address,
            server.server_startup_time,
            server.process_id,
        )
        for handler in self._worker_failover_handlers:
            try:
                handler(event)
            except Exception:
                logger.exception("Error in worker failover handler")
