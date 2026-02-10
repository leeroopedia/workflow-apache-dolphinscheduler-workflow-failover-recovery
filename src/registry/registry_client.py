"""
In-memory registry client simulating ZooKeeper/etcd for service discovery.

In production DolphinScheduler, this is backed by ZooKeeper or etcd.
This implementation provides the same API surface using in-memory dictionaries
and threading for heartbeat simulation.

Mirrors the Java class RegistryClient from dolphinscheduler-registry-api.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Callable, Dict, List, Optional, Set

from src.models.events import ClusterEvent, ClusterEventType

logger = logging.getLogger(__name__)


class RegistryClient:
    """Simulates a distributed registry (ZooKeeper/etcd) for node registration and coordination.

    Provides:
      - Node registration and heartbeat tracking
      - Subscription to topology changes (add/remove/update)
      - Distributed locking (in-memory simulation)
      - Persistent key-value storage for failover markers

    Args:
        heartbeat_interval_sec: Seconds between heartbeat checks.
        heartbeat_timeout_sec: Seconds after which a missing heartbeat
            triggers a REMOVE event.
    """

    def __init__(
        self,
        heartbeat_interval_sec: float = 5.0,
        heartbeat_timeout_sec: float = 15.0,
    ) -> None:
        self._heartbeat_interval = heartbeat_interval_sec
        self._heartbeat_timeout = heartbeat_timeout_sec

        # path -> serialized heartbeat data
        self._nodes: Dict[str, str] = {}
        # path -> last heartbeat epoch seconds
        self._heartbeat_times: Dict[str, float] = {}
        # path -> persistent value (for failover markers, locks, etc.)
        self._persistent_store: Dict[str, str] = {}
        # path_prefix -> list of subscriber callbacks
        self._subscribers: Dict[str, List[Callable[[ClusterEvent], None]]] = {}
        # Currently held lock paths
        self._locks: Set[str] = set()

        self._lock = threading.Lock()
        self._monitor_thread: Optional[threading.Thread] = None
        self._running = False

    def start(self) -> None:
        """Start the heartbeat monitor background thread."""
        self._running = True
        self._monitor_thread = threading.Thread(
            target=self._heartbeat_monitor, daemon=True, name="registry-monitor"
        )
        self._monitor_thread.start()
        logger.info("RegistryClient started (heartbeat_interval=%.1fs, timeout=%.1fs)",
                     self._heartbeat_interval, self._heartbeat_timeout)

    def stop(self) -> None:
        """Stop the heartbeat monitor."""
        self._running = False
        if self._monitor_thread:
            self._monitor_thread.join(timeout=self._heartbeat_timeout + 1)
        logger.info("RegistryClient stopped")

    def register(self, path: str, data: str) -> None:
        """Register a node at the given path with heartbeat data.

        Args:
            path: Registry path (e.g. '/dolphinscheduler/masters/192.168.1.1:5678').
            data: Serialized heartbeat JSON.
        """
        with self._lock:
            is_new = path not in self._nodes
            self._nodes[path] = data
            self._heartbeat_times[path] = time.time()

        if is_new:
            logger.info("Node registered: %s", path)
            self._notify(path, data, ClusterEventType.ADD)
        else:
            self._notify(path, data, ClusterEventType.UPDATE)

    def heartbeat(self, path: str, data: str) -> None:
        """Update the heartbeat for an already-registered node.

        Args:
            path: Registry path of the node.
            data: Updated heartbeat JSON data.
        """
        with self._lock:
            if path not in self._nodes:
                logger.warning("Heartbeat for unregistered node: %s", path)
                return
            self._nodes[path] = data
            self._heartbeat_times[path] = time.time()
        self._notify(path, data, ClusterEventType.UPDATE)

    def unregister(self, path: str) -> None:
        """Explicitly unregister a node (graceful shutdown)."""
        with self._lock:
            data = self._nodes.pop(path, "")
            self._heartbeat_times.pop(path, None)
        if data:
            logger.info("Node unregistered: %s", path)
            self._notify(path, data, ClusterEventType.REMOVE)

    def subscribe(self, path_prefix: str, callback: Callable[[ClusterEvent], None]) -> None:
        """Subscribe to topology change events under a path prefix.

        Args:
            path_prefix: Registry path prefix to watch (e.g. '/dolphinscheduler/masters').
            callback: Function called with ClusterEvent on each change.
        """
        with self._lock:
            self._subscribers.setdefault(path_prefix, []).append(callback)
        logger.debug("Subscribed to %s", path_prefix)

    def get_server_list(self, path_prefix: str) -> List[Dict[str, str]]:
        """Get all registered nodes under a path prefix.

        Returns:
            List of dicts with 'path' and 'heartbeat_info' keys.
        """
        with self._lock:
            return [
                {"path": path, "heartbeat_info": data}
                for path, data in self._nodes.items()
                if path.startswith(path_prefix)
            ]

    def get_children_keys(self, path_prefix: str) -> List[str]:
        """Get child keys (suffixes) under a path prefix."""
        with self._lock:
            prefix = path_prefix.rstrip("/") + "/"
            return [
                key[len(prefix):]
                for key in self._persistent_store
                if key.startswith(prefix)
            ]

    def persist(self, path: str, value: str) -> None:
        """Write a persistent key-value pair (e.g. failover marker)."""
        with self._lock:
            self._persistent_store[path] = value

    def get(self, path: str) -> Optional[str]:
        """Read a persistent value."""
        with self._lock:
            return self._persistent_store.get(path)

    def exists(self, path: str) -> bool:
        """Check if a persistent key exists."""
        with self._lock:
            return path in self._persistent_store

    def remove(self, path: str) -> None:
        """Remove a persistent key."""
        with self._lock:
            self._persistent_store.pop(path, None)

    def get_lock(self, lock_path: str) -> None:
        """Acquire a distributed lock (blocking, in-memory simulation)."""
        while True:
            with self._lock:
                if lock_path not in self._locks:
                    self._locks.add(lock_path)
                    logger.debug("Lock acquired: %s", lock_path)
                    return
            time.sleep(0.05)

    def release_lock(self, lock_path: str) -> None:
        """Release a distributed lock."""
        with self._lock:
            self._locks.discard(lock_path)
            logger.debug("Lock released: %s", lock_path)

    def _notify(self, path: str, data: str, event_type: ClusterEventType) -> None:
        """Dispatch a cluster event to matching subscribers."""
        event = ClusterEvent(event_type=event_type, key=path, data=data)
        with self._lock:
            subscribers = []
            for prefix, callbacks in self._subscribers.items():
                if path.startswith(prefix):
                    subscribers.extend(callbacks)
        for callback in subscribers:
            try:
                callback(event)
            except Exception:
                logger.exception("Error in subscriber callback for %s", path)

    def _heartbeat_monitor(self) -> None:
        """Background thread that detects expired heartbeats and fires REMOVE events."""
        while self._running:
            time.sleep(self._heartbeat_interval)
            expired: List[tuple] = []
            now = time.time()
            with self._lock:
                for path, last_hb in list(self._heartbeat_times.items()):
                    if now - last_hb > self._heartbeat_timeout:
                        data = self._nodes.pop(path, "")
                        self._heartbeat_times.pop(path, None)
                        expired.append((path, data))

            for path, data in expired:
                logger.warning("Heartbeat expired for node: %s", path)
                self._notify(path, data, ClusterEventType.REMOVE)
