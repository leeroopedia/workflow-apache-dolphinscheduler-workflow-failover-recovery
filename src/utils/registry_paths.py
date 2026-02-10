"""
Registry path construction utilities.

Mirrors the Java class RegistryUtils which builds registry paths
for failover nodes, lock nodes, and server registrations.
"""

from __future__ import annotations

MASTER_REGISTRY_PATH = "/dolphinscheduler/masters"
WORKER_REGISTRY_PATH = "/dolphinscheduler/workers"
FAILOVER_LOCK_PREFIX = "/dolphinscheduler/lock/failover"
FAILOVER_FINISH_PREFIX = "/dolphinscheduler/failover/finish"


def get_master_registry_path(address: str) -> str:
    """Build the registry path for a master node."""
    return f"{MASTER_REGISTRY_PATH}/{address}"


def get_worker_registry_path(address: str) -> str:
    """Build the registry path for a worker node."""
    return f"{WORKER_REGISTRY_PATH}/{address}"


def get_failover_lock_path(master_address: str) -> str:
    """Build the lock path for a master failover operation."""
    return f"{FAILOVER_LOCK_PREFIX}/{master_address}"


def get_failover_node_path(
    address: str, startup_time: int, process_id: int
) -> str:
    """Build the failover completion marker path for a specific node failure."""
    return f"{FAILOVER_FINISH_PREFIX}/{address}/{startup_time}/{process_id}"


def get_global_failover_node_path(master_address: str) -> str:
    """Build the failover marker path for a global failover scan."""
    return f"{FAILOVER_FINISH_PREFIX}/global/{master_address}"
