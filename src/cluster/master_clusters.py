"""
Master cluster management: tracks all Master nodes and their health status.

Mirrors the Java class MasterClusters which extends AbstractClusterSubscribeListener
and implements IClusters<MasterServerMetadata>.
"""

from __future__ import annotations

import json
import logging
from typing import Callable, Dict, List, Optional

from src.models.events import ClusterEvent, ClusterEventType
from src.models.server_metadata import MasterServerMetadata, ServerStatus

logger = logging.getLogger(__name__)

# Type alias for cluster change listener callbacks
MasterChangeListener = Callable[[str, MasterServerMetadata], None]


class MasterClusters:
    """Tracks the set of active Master nodes and notifies listeners of changes.

    This class maintains an in-memory map of master address -> MasterServerMetadata
    and dispatches add/remove/update events to registered listeners.

    The listener callback signature is: (event_type: str, server: MasterServerMetadata)
    where event_type is one of 'added', 'removed', 'updated'.
    """

    def __init__(self) -> None:
        self._servers: Dict[str, MasterServerMetadata] = {}
        self._listeners: List[MasterChangeListener] = []

    def get_servers(self) -> List[MasterServerMetadata]:
        """Return all known master servers (any status)."""
        return list(self._servers.values())

    def get_server(self, address: str) -> Optional[MasterServerMetadata]:
        """Look up a master by address, or None if not found."""
        return self._servers.get(address)

    def get_normal_servers(self) -> List[MasterServerMetadata]:
        """Return only masters with NORMAL status."""
        return [s for s in self._servers.values() if s.is_normal()]

    def register_listener(self, listener: MasterChangeListener) -> None:
        """Register a callback to be notified of cluster topology changes."""
        self._listeners.append(listener)

    def on_server_added(self, server: MasterServerMetadata) -> None:
        """Handle a new master joining the cluster."""
        self._servers[server.address] = server
        logger.info("Master added: %s", server.address)
        for listener in self._listeners:
            listener("added", server)

    def on_server_remove(self, server: MasterServerMetadata) -> None:
        """Handle a master leaving the cluster (failure or graceful shutdown)."""
        self._servers.pop(server.address, None)
        logger.warning("Master removed: %s", server.address)
        for listener in self._listeners:
            listener("removed", server)

    def on_server_update(self, server: MasterServerMetadata) -> None:
        """Handle a heartbeat update from an existing master."""
        self._servers[server.address] = server
        logger.debug("Master updated: %s", server.address)
        for listener in self._listeners:
            listener("updated", server)

    def handle_event(self, event: ClusterEvent) -> None:
        """Process a raw ClusterEvent from the registry.

        Parses the heartbeat JSON and dispatches to the appropriate handler.

        Args:
            event: A ClusterEvent with serialized master heartbeat data.
        """
        server = self._parse_heartbeat(event.data)
        if server is None:
            logger.error("Failed to parse master heartbeat: %s", event.data)
            return

        if event.event_type == ClusterEventType.ADD:
            self.on_server_added(server)
        elif event.event_type == ClusterEventType.REMOVE:
            self.on_server_remove(server)
        elif event.event_type == ClusterEventType.UPDATE:
            self.on_server_update(server)

    @staticmethod
    def _parse_heartbeat(data: str) -> Optional[MasterServerMetadata]:
        """Parse a JSON heartbeat string into MasterServerMetadata."""
        try:
            obj = json.loads(data)
            return MasterServerMetadata(
                address=obj["address"],
                server_startup_time=obj.get("serverStartupTime", 0),
                server_status=ServerStatus(obj.get("serverStatus", "NORMAL")),
                process_id=obj.get("processId", 0),
            )
        except (json.JSONDecodeError, KeyError, ValueError):
            return None
