"""
Master slot manager for fair work distribution across Master nodes.

Each Master is assigned a deterministic slot index based on its sorted position
in the active master list. This enables the command engine to partition work
(e.g. only process commands where workflow_id % total_slots == current_slot).

Mirrors the Java class MasterSlotManager which implements IMasterSlotReBalancer.
"""

from __future__ import annotations

import logging
from typing import List

from src.models.server_metadata import MasterServerMetadata

logger = logging.getLogger(__name__)


class MasterSlotManager:
    """Assigns and rebalances execution slots across active Master nodes.

    Slot assignment is deterministic: masters are sorted by address and
    each master's slot is its index in the sorted list.

    Args:
        local_master_address: The address of the local Master node.
    """

    def __init__(self, local_master_address: str) -> None:
        self._local_address = local_master_address
        self._current_slot: int = -1
        self._total_slots: int = 0

    @property
    def current_slot(self) -> int:
        """The slot index assigned to this Master (-1 if not yet assigned)."""
        return self._current_slot

    @property
    def total_slots(self) -> int:
        """Total number of active master slots."""
        return self._total_slots

    def check_slot_valid(self) -> bool:
        """Return True if this master has a valid slot assignment."""
        return self._total_slots > 0 and self._current_slot >= 0

    def do_rebalance(self, normal_masters: List[MasterServerMetadata]) -> None:
        """Recompute slot assignments based on the current set of normal masters.

        Called whenever the master cluster topology changes (node added or removed).

        Args:
            normal_masters: List of currently healthy master nodes.
        """
        sorted_masters = sorted(normal_masters)

        new_slot = -1
        for i, master in enumerate(sorted_masters):
            if master.address == self._local_address:
                new_slot = i
                break

        if new_slot == -1:
            logger.warning(
                "Rebalance failed: local master %s not found in normal masters %s",
                self._local_address,
                [m.address for m in sorted_masters],
            )
            self._current_slot = -1
            return

        new_total = len(sorted_masters)
        if self._total_slots == new_total and self._current_slot == new_slot:
            logger.debug("No slot change needed (slot=%d, total=%d)", self._current_slot, self._total_slots)
            return

        self._total_slots = new_total
        self._current_slot = new_slot
        logger.info("Rebalanced: slot=%d, total_slots=%d", self._current_slot, self._total_slots)

    def on_master_change(self, event_type: str, server: MasterServerMetadata) -> None:
        """Listener callback suitable for MasterClusters.register_listener().

        Triggers rebalance when masters are added or removed.
        """
        # This will be wired via ClusterManager; the actual rebalance call
        # needs the full list of normal masters which ClusterManager provides.
        pass
