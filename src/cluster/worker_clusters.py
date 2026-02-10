"""
Worker cluster management: tracks Worker nodes and their worker-group memberships.

Mirrors the Java class WorkerClusters which extends AbstractClusterSubscribeListener
and implements IClusters<WorkerServerMetadata>.
"""

from __future__ import annotations

import json
import logging
from typing import Callable, Dict, List, Optional, Set

from src.models.events import ClusterEvent, ClusterEventType
from src.models.server_metadata import ServerStatus, WorkerServerMetadata

logger = logging.getLogger(__name__)

WorkerChangeListener = Callable[[str, WorkerServerMetadata], None]


class WorkerClusters:
    """Tracks Worker nodes and resolves worker-group membership.

    Workers register with one or more worker groups. When tasks are dispatched,
    the dispatcher queries this class to find available workers in the target group.
    """

    def __init__(self) -> None:
        self._servers: Dict[str, WorkerServerMetadata] = {}
        self._listeners: List[WorkerChangeListener] = []

    def get_servers(self) -> List[WorkerServerMetadata]:
        """Return all known worker servers."""
        return list(self._servers.values())

    def get_server(self, address: str) -> Optional[WorkerServerMetadata]:
        """Look up a worker by address."""
        return self._servers.get(address)

    def get_normal_servers(self) -> List[WorkerServerMetadata]:
        """Return only workers with NORMAL status."""
        return [s for s in self._servers.values() if s.is_normal()]

    def get_normal_worker_addresses_by_group(self, worker_group: str) -> List[str]:
        """Return addresses of normal workers that belong to the given group.

        Args:
            worker_group: The target worker group name (e.g. 'default', 'gpu').

        Returns:
            List of worker addresses in the group.
        """
        return [
            s.address
            for s in self._servers.values()
            if s.is_normal() and worker_group in s.worker_groups
        ]

    def contains_worker_group(self, worker_group: str) -> bool:
        """Check if any active worker belongs to the specified group."""
        return any(
            worker_group in s.worker_groups
            for s in self._servers.values()
            if s.is_normal()
        )

    def register_listener(self, listener: WorkerChangeListener) -> None:
        self._listeners.append(listener)

    def on_server_added(self, server: WorkerServerMetadata) -> None:
        self._servers[server.address] = server
        logger.info("Worker added: %s (groups=%s)", server.address, server.worker_groups)
        for listener in self._listeners:
            listener("added", server)

    def on_server_remove(self, server: WorkerServerMetadata) -> None:
        self._servers.pop(server.address, None)
        logger.warning("Worker removed: %s", server.address)
        for listener in self._listeners:
            listener("removed", server)

    def on_server_update(self, server: WorkerServerMetadata) -> None:
        self._servers[server.address] = server
        for listener in self._listeners:
            listener("updated", server)

    def handle_event(self, event: ClusterEvent) -> None:
        """Process a raw ClusterEvent from the registry."""
        server = self._parse_heartbeat(event.data)
        if server is None:
            logger.error("Failed to parse worker heartbeat: %s", event.data)
            return

        if event.event_type == ClusterEventType.ADD:
            self.on_server_added(server)
        elif event.event_type == ClusterEventType.REMOVE:
            self.on_server_remove(server)
        elif event.event_type == ClusterEventType.UPDATE:
            self.on_server_update(server)

    @staticmethod
    def _parse_heartbeat(data: str) -> Optional[WorkerServerMetadata]:
        try:
            obj = json.loads(data)
            return WorkerServerMetadata(
                address=obj["address"],
                server_startup_time=obj.get("serverStartupTime", 0),
                server_status=ServerStatus(obj.get("serverStatus", "NORMAL")),
                process_id=obj.get("processId", 0),
                worker_groups=obj.get("workerGroups", ["default"]),
            )
        except (json.JSONDecodeError, KeyError, ValueError):
            return None
