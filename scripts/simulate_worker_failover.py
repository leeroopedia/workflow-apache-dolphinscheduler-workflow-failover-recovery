#!/usr/bin/env python3
"""
Simulate a Worker node failure and demonstrate task-level failover.

Unlike master failover (which recovers entire workflows), worker failover
only re-dispatches the individual tasks that were running on the crashed worker.

Usage:
    python scripts/simulate_worker_failover.py
    python scripts/simulate_worker_failover.py --help
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.cluster.cluster_manager import ClusterManager
from src.detection.failure_detector import FailureDetector
from src.dispatch.task_dispatcher import TaskDispatcher
from src.failover.failover_coordinator import FailoverCoordinator
from src.failover.workflow_failover import WorkflowFailoverHandler
from src.models.command import Command
from src.models.server_metadata import MasterServerMetadata, ServerStatus, WorkerServerMetadata
from src.models.task import TaskExecutionStatus, TaskInstance
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance
from src.registry.registry_client import RegistryClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def make_heartbeat(server) -> str:
    if isinstance(server, MasterServerMetadata):
        return json.dumps({
            "address": server.address,
            "serverStartupTime": server.server_startup_time,
            "serverStatus": server.server_status.value,
            "processId": server.process_id,
        })
    elif isinstance(server, WorkerServerMetadata):
        return json.dumps({
            "address": server.address,
            "serverStartupTime": server.server_startup_time,
            "serverStatus": server.server_status.value,
            "processId": server.process_id,
            "workerGroups": server.worker_groups,
        })
    return "{}"


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.parse_args()

    registry = RegistryClient(heartbeat_interval_sec=2.0, heartbeat_timeout_sec=6.0)
    registry.start()

    local_master = "192.168.1.1:5678"
    cluster_mgr = ClusterManager(registry, local_master)

    masters = [
        MasterServerMetadata("192.168.1.1:5678", int(time.time() * 1000), ServerStatus.NORMAL, 1001),
    ]
    workers = [
        WorkerServerMetadata("192.168.2.1:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2001, ["default"]),
        WorkerServerMetadata("192.168.2.2:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2002, ["default"]),
        WorkerServerMetadata("192.168.2.3:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2003, ["default"]),
    ]

    for m in masters:
        registry.register(f"/dolphinscheduler/masters/{m.address}", make_heartbeat(m))
    for w in workers:
        registry.register(f"/dolphinscheduler/workers/{w.address}", make_heartbeat(w))

    cluster_mgr.start()

    # Simulate workflows and tasks
    workflow_repo = {
        1: WorkflowInstance(
            id=1, name="etl_pipeline", workflow_definition_code=100,
            state=WorkflowExecutionStatus.RUNNING_EXECUTION,
            host=local_master, start_time=datetime.now() - timedelta(hours=1),
        ),
    }

    crashed_worker = workers[0]
    task_repo = {
        10: TaskInstance(
            id=10, name="extract", workflow_instance_id=1,
            state=TaskExecutionStatus.RUNNING_EXECUTION, host=crashed_worker.address,
            submit_time=datetime.now() - timedelta(minutes=20),
        ),
        11: TaskInstance(
            id=11, name="transform", workflow_instance_id=1,
            state=TaskExecutionStatus.DISPATCH, host=crashed_worker.address,
            submit_time=datetime.now() - timedelta(minutes=10),
        ),
        12: TaskInstance(
            id=12, name="load", workflow_instance_id=1,
            state=TaskExecutionStatus.SUCCESS, host="192.168.2.2:1234",
            submit_time=datetime.now() - timedelta(minutes=30),
        ),
    }

    command_queue: list[Command] = []
    wf_failover = WorkflowFailoverHandler(command_sink=command_queue.append)

    re_dispatched_tasks: list[TaskInstance] = []

    def on_task_failover(task: TaskInstance) -> None:
        task.state = TaskExecutionStatus.SUBMITTED_SUCCESS
        task.host = ""
        re_dispatched_tasks.append(task)
        logger.info("Task [id=%d, name=%s] marked for re-dispatch", task.id, task.name)

    coordinator = FailoverCoordinator(
        registry_client=registry,
        cluster_manager=cluster_mgr,
        workflow_failover=wf_failover,
        workflow_repository=workflow_repo,
        task_repository=task_repo,
        command_sink=command_queue.append,
        task_failover_callback=on_task_failover,
    )

    detector = FailureDetector(
        master_clusters=cluster_mgr.master_clusters,
        worker_clusters=cluster_mgr.worker_clusters,
    )
    detector.register_worker_failover_handler(coordinator.failover_worker)

    logger.info("Simulating crash of Worker %s ...", crashed_worker.address)
    registry.unregister(f"/dolphinscheduler/workers/{crashed_worker.address}")
    time.sleep(0.5)

    # Re-dispatch tasks
    dispatcher = TaskDispatcher(cluster_mgr.worker_clusters)
    dispatched = dispatcher.dispatch_all_pending(re_dispatched_tasks)
    logger.info("Re-dispatched %d tasks to healthy workers", dispatched)

    # Show final state
    logger.info("")
    logger.info("Final task states:")
    for tid, task in sorted(task_repo.items()):
        logger.info("  Task [id=%d, name=%s]: state=%s, host=%s", task.id, task.name, task.state.value, task.host)

    registry.stop()
    logger.info("Worker failover demo complete.")


if __name__ == "__main__":
    main()
