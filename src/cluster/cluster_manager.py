"""
Central cluster manager that initializes and wires master/worker tracking.

Mirrors the Java class ClusterManager which coordinates MasterClusters,
WorkerClusters, MasterSlotManager, and RegistryClient subscriptions.
"""

from __future__ import annotations

import logging
from typing import Optional

from src.cluster.master_clusters import MasterClusters
from src.cluster.slot_manager import MasterSlotManager
from src.cluster.worker_clusters import WorkerClusters
from src.models.server_metadata import MasterServerMetadata
from src.registry.registry_client import RegistryClient

logger = logging.getLogger(__name__)

MASTER_REGISTRY_PREFIX = "/dolphinscheduler/masters"
WORKER_REGISTRY_PREFIX = "/dolphinscheduler/workers"


class ClusterManager:
    """Initializes and manages the cluster topology view.

    Subscribes to the registry for master and worker change events,
    keeps MasterClusters and WorkerClusters in sync, and triggers
    slot rebalancing whenever the master set changes.

    Args:
        registry_client: The registry client for node discovery and subscription.
        local_master_address: Address of the local Master node.
    """

    def __init__(
        self,
        registry_client: RegistryClient,
        local_master_address: str,
    ) -> None:
        self._registry = registry_client
        self._master_clusters = MasterClusters()
        self._worker_clusters = WorkerClusters()
        self._slot_manager = MasterSlotManager(local_master_address)

    @property
    def master_clusters(self) -> MasterClusters:
        return self._master_clusters

    @property
    def worker_clusters(self) -> WorkerClusters:
        return self._worker_clusters

    @property
    def slot_manager(self) -> MasterSlotManager:
        return self._slot_manager

    def start(self) -> None:
        """Initialize clusters by fetching current state and subscribing to changes.

        1. Register the slot rebalance listener on master changes.
        2. Fetch existing master nodes from the registry and populate MasterClusters.
        3. Subscribe to master registry path for live updates.
        4. Fetch existing worker nodes and populate WorkerClusters.
        5. Subscribe to worker registry path for live updates.
        """
        self._master_clusters.register_listener(self._on_master_change)
        self._initialize_master_clusters()
        self._initialize_worker_clusters()
        logger.info("ClusterManager started")

    def _initialize_master_clusters(self) -> None:
        """Load initial master topology from the registry."""
        for server_info in self._registry.get_server_list(MASTER_REGISTRY_PREFIX):
            self._master_clusters.handle_event(
                __import__("src.models.events", fromlist=["ClusterEvent"]).ClusterEvent(
                    event_type=__import__("src.models.events", fromlist=["ClusterEventType"]).ClusterEventType.ADD,
                    key=server_info["path"],
                    data=server_info["heartbeat_info"],
                )
            )
        logger.info(
            "Initialized MasterClusters with %d servers", len(self._master_clusters.get_servers())
        )
        self._registry.subscribe(MASTER_REGISTRY_PREFIX, self._master_clusters.handle_event)

    def _initialize_worker_clusters(self) -> None:
        """Load initial worker topology from the registry."""
        for server_info in self._registry.get_server_list(WORKER_REGISTRY_PREFIX):
            self._worker_clusters.handle_event(
                __import__("src.models.events", fromlist=["ClusterEvent"]).ClusterEvent(
                    event_type=__import__("src.models.events", fromlist=["ClusterEventType"]).ClusterEventType.ADD,
                    key=server_info["path"],
                    data=server_info["heartbeat_info"],
                )
            )
        logger.info(
            "Initialized WorkerClusters with %d servers", len(self._worker_clusters.get_servers())
        )
        self._registry.subscribe(WORKER_REGISTRY_PREFIX, self._worker_clusters.handle_event)

    def _on_master_change(self, event_type: str, server: MasterServerMetadata) -> None:
        """Rebalance slots whenever the master topology changes."""
        normal_masters = self._master_clusters.get_normal_servers()
        self._slot_manager.do_rebalance(normal_masters)
