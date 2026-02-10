#!/usr/bin/env python3
"""
Run the complete DolphinScheduler Workflow Failover Recovery demo.

Simulates a 3-Master, 4-Worker cluster where one Master crashes, triggering
the full failover recovery pipeline:

  1. Cluster registration and health monitoring
  2. Failure detection (heartbeat expiry)
  3. Failover initiation (distributed lock + command creation)
  4. Workflow instance recovery (from failure tasks)
  5. Task reassignment to healthy workers
  6. State reconciliation and alert generation

Usage:
    python scripts/run_failover_demo.py
    python scripts/run_failover_demo.py --config config/failover_config.yaml
    python scripts/run_failover_demo.py --help
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

# Ensure project root is on sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.cluster.cluster_manager import ClusterManager
from src.detection.failure_detector import FailureDetector
from src.dispatch.task_dispatcher import TaskDispatcher
from src.failover.failover_coordinator import FailoverCoordinator
from src.failover.workflow_failover import WorkflowFailoverHandler
from src.models.command import Command
from src.models.events import GlobalMasterFailoverEvent
from src.models.server_metadata import MasterServerMetadata, ServerStatus, WorkerServerMetadata
from src.models.task import TaskExecutionStatus, TaskInstance
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance
from src.reconciliation.state_reconciler import StateReconciler
from src.recovery.workflow_recovery import WorkflowRecoveryService
from src.registry.registry_client import RegistryClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: str) -> dict:
    """Load YAML configuration if available, otherwise use defaults."""
    try:
        import yaml

        with open(config_path) as f:
            return yaml.safe_load(f)
    except (ImportError, FileNotFoundError):
        return {
            "cluster": {
                "local_master_address": "192.168.1.1:5678",
                "registry": {"heartbeat_interval": 2.0, "heartbeat_timeout": 6.0},
            },
            "failover": {"marker_retention_days": 7, "global_failover_on_startup": True},
        }


def make_heartbeat(server) -> str:
    """Serialize server metadata as a JSON heartbeat string."""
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
    parser.add_argument(
        "--config",
        default="config/failover_config.yaml",
        help="Path to YAML configuration file (default: config/failover_config.yaml)",
    )
    args = parser.parse_args()
    config = load_config(args.config)

    registry_cfg = config.get("cluster", {}).get("registry", {})

    # ── Step 1: Cluster Registration and Health Monitoring ──────────────
    logger.info("=" * 70)
    logger.info("STEP 1: Cluster Registration and Health Monitoring")
    logger.info("=" * 70)

    registry = RegistryClient(
        heartbeat_interval_sec=registry_cfg.get("heartbeat_interval", 2.0),
        heartbeat_timeout_sec=registry_cfg.get("heartbeat_timeout", 6.0),
    )
    registry.start()

    local_master_addr = config.get("cluster", {}).get("local_master_address", "192.168.1.1:5678")
    cluster_mgr = ClusterManager(registry, local_master_addr)

    # Define cluster nodes
    masters = [
        MasterServerMetadata("192.168.1.1:5678", int(time.time() * 1000), ServerStatus.NORMAL, 1001),
        MasterServerMetadata("192.168.1.2:5678", int(time.time() * 1000), ServerStatus.NORMAL, 1002),
        MasterServerMetadata("192.168.1.3:5678", int(time.time() * 1000), ServerStatus.NORMAL, 1003),
    ]
    workers = [
        WorkerServerMetadata("192.168.2.1:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2001, ["default"]),
        WorkerServerMetadata("192.168.2.2:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2002, ["default"]),
        WorkerServerMetadata("192.168.2.3:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2003, ["default", "gpu"]),
        WorkerServerMetadata("192.168.2.4:1234", int(time.time() * 1000), ServerStatus.NORMAL, 2004, ["gpu"]),
    ]

    # Register all nodes
    for m in masters:
        registry.register(f"/dolphinscheduler/masters/{m.address}", make_heartbeat(m))
    for w in workers:
        registry.register(f"/dolphinscheduler/workers/{w.address}", make_heartbeat(w))

    cluster_mgr.start()

    logger.info(
        "Cluster initialized: %d masters, %d workers",
        len(cluster_mgr.master_clusters.get_servers()),
        len(cluster_mgr.worker_clusters.get_servers()),
    )
    logger.info(
        "Slot assignment: current=%d, total=%d",
        cluster_mgr.slot_manager.current_slot,
        cluster_mgr.slot_manager.total_slots,
    )

    # ── Simulate running workflows and tasks ────────────────────────────
    workflow_repo: dict[int, WorkflowInstance] = {}
    task_repo: dict[int, TaskInstance] = {}
    command_queue: list[Command] = []

    crashed_master = masters[1]  # 192.168.1.2:5678 will crash

    # Workflow 1: running on the master that will crash
    wf1 = WorkflowInstance(
        id=101, name="daily_etl_pipeline", workflow_definition_code=5001,
        state=WorkflowExecutionStatus.RUNNING_EXECUTION,
        host=crashed_master.address,
        start_time=datetime.now() - timedelta(hours=1),
    )
    # Workflow 2: also on crashed master
    wf2 = WorkflowInstance(
        id=102, name="data_quality_check", workflow_definition_code=5002,
        state=WorkflowExecutionStatus.RUNNING_EXECUTION,
        host=crashed_master.address,
        start_time=datetime.now() - timedelta(minutes=30),
    )
    # Workflow 3: on a healthy master (should NOT be failovered)
    wf3 = WorkflowInstance(
        id=103, name="model_training", workflow_definition_code=5003,
        state=WorkflowExecutionStatus.RUNNING_EXECUTION,
        host=masters[0].address,
        start_time=datetime.now() - timedelta(minutes=15),
    )
    workflow_repo = {wf.id: wf for wf in [wf1, wf2, wf3]}

    # Tasks for workflow 1
    t1 = TaskInstance(id=201, name="extract_data", workflow_instance_id=101,
                      state=TaskExecutionStatus.SUCCESS, host="192.168.2.1:1234",
                      submit_time=datetime.now() - timedelta(hours=1))
    t2 = TaskInstance(id=202, name="transform_data", workflow_instance_id=101,
                      state=TaskExecutionStatus.RUNNING_EXECUTION, host="192.168.2.2:1234",
                      submit_time=datetime.now() - timedelta(minutes=30))
    t3 = TaskInstance(id=203, name="load_data", workflow_instance_id=101,
                      state=TaskExecutionStatus.SUBMITTED_SUCCESS, host="",
                      submit_time=datetime.now() - timedelta(minutes=5))

    # Tasks for workflow 2
    t4 = TaskInstance(id=204, name="check_schema", workflow_instance_id=102,
                      state=TaskExecutionStatus.SUCCESS, host="192.168.2.3:1234",
                      submit_time=datetime.now() - timedelta(minutes=30))
    t5 = TaskInstance(id=205, name="validate_records", workflow_instance_id=102,
                      state=TaskExecutionStatus.DISPATCH, host="192.168.2.1:1234",
                      submit_time=datetime.now() - timedelta(minutes=10))

    task_repo = {t.id: t for t in [t1, t2, t3, t4, t5]}

    logger.info("Simulated state: %d workflows, %d tasks", len(workflow_repo), len(task_repo))

    # ── Step 2: Detect Node Failure ─────────────────────────────────────
    logger.info("")
    logger.info("=" * 70)
    logger.info("STEP 2: Detect Node Failure")
    logger.info("=" * 70)

    wf_failover_handler = WorkflowFailoverHandler(command_sink=command_queue.append)
    failover_coordinator = FailoverCoordinator(
        registry_client=registry,
        cluster_manager=cluster_mgr,
        workflow_failover=wf_failover_handler,
        workflow_repository=workflow_repo,
        task_repository=task_repo,
        command_sink=command_queue.append,
    )

    failure_detector = FailureDetector(
        master_clusters=cluster_mgr.master_clusters,
        worker_clusters=cluster_mgr.worker_clusters,
    )
    failure_detector.register_master_failover_handler(failover_coordinator.failover_master)
    failure_detector.register_worker_failover_handler(failover_coordinator.failover_worker)

    # Simulate master crash by unregistering from the registry
    logger.info("Simulating crash of Master %s ...", crashed_master.address)
    registry.unregister(f"/dolphinscheduler/masters/{crashed_master.address}")
    time.sleep(0.5)

    # ── Step 3: Initiate Failover Process ───────────────────────────────
    logger.info("")
    logger.info("=" * 70)
    logger.info("STEP 3: Initiate Failover Process")
    logger.info("=" * 70)

    logger.info("Commands queued: %d", len(command_queue))
    for cmd in command_queue:
        logger.info(
            "  Command: type=%s, workflow_instance_id=%s, params=%s",
            cmd.command_type.value,
            cmd.workflow_instance_id,
            cmd.command_param,
        )

    # ── Step 4: Recover Workflow Instances ──────────────────────────────
    logger.info("")
    logger.info("=" * 70)
    logger.info("STEP 4: Recover Workflow Instances")
    logger.info("=" * 70)

    recovery_service = WorkflowRecoveryService(
        workflow_repository=workflow_repo,
        task_repository=task_repo,
        new_master_address=local_master_addr,
    )

    for cmd in command_queue:
        success = recovery_service.process_recovery_command(cmd)
        logger.info(
            "Recovery command for workflow %s: %s",
            cmd.workflow_instance_id,
            "SUCCESS" if success else "FAILED",
        )

    # ── Step 5: Reassign Tasks and Resume Execution ─────────────────────
    logger.info("")
    logger.info("=" * 70)
    logger.info("STEP 5: Reassign Tasks and Resume Execution")
    logger.info("=" * 70)

    dispatcher = TaskDispatcher(cluster_mgr.worker_clusters)
    pending_tasks = [t for t in task_repo.values() if t.state == TaskExecutionStatus.SUBMITTED_SUCCESS]
    dispatched = dispatcher.dispatch_all_pending(pending_tasks)
    logger.info("Dispatched %d tasks to healthy workers", dispatched)

    # ── Step 6: Reconcile State and Verify Completion ───────────────────
    logger.info("")
    logger.info("=" * 70)
    logger.info("STEP 6: Reconcile State and Verify Completion")
    logger.info("=" * 70)

    alerts_log: list[str] = []

    def alert_callback(subject: str, content: str) -> None:
        alerts_log.append(f"{subject}: {content}")
        logger.info("ALERT: %s", subject)

    reconciler = StateReconciler(
        workflow_repository=workflow_repo,
        task_repository=task_repo,
        registry_client=registry,
        alert_callback=alert_callback,
    )
    stats = reconciler.reconcile()
    logger.info("Reconciliation stats: %s", stats)

    # ── Summary ─────────────────────────────────────────────────────────
    logger.info("")
    logger.info("=" * 70)
    logger.info("FAILOVER RECOVERY COMPLETE")
    logger.info("=" * 70)
    logger.info("")

    for wf_id, wf in workflow_repo.items():
        tasks = [t for t in task_repo.values() if t.workflow_instance_id == wf_id]
        logger.info(
            "Workflow [id=%d, name=%s]: state=%s, host=%s",
            wf.id, wf.name, wf.state.value, wf.host,
        )
        for t in tasks:
            logger.info(
                "  Task [id=%d, name=%s]: state=%s, host=%s",
                t.id, t.name, t.state.value, t.host,
            )

    # Cleanup
    registry.stop()
    logger.info("Demo finished successfully.")


if __name__ == "__main__":
    main()
