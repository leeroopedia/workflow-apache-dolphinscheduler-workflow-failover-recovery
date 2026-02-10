# DolphinScheduler Workflow Failover Recovery

> Detect node failures and automatically recover workflow execution in Apache DolphinScheduler's distributed Master-Worker architecture.

## Overview

### What is this?

This project is a Python reference implementation of the failover recovery system used in [Apache DolphinScheduler](https://github.com/apache/dolphinscheduler). It demonstrates how a distributed workflow scheduler detects crashed nodes (Masters and Workers), recovers in-flight workflow instances, and re-dispatches tasks to healthy nodes — all without losing progress on already-completed work.

### Why use this?

In a distributed workflow scheduler, Master and Worker nodes can crash at any time due to hardware failures, OOM kills, network partitions, or rolling upgrades. Without automated failover:

- Running workflows would be permanently stuck in an incomplete state.
- Tasks that were mid-execution would need manual identification and restart.
- Completed task outputs could be lost or re-executed unnecessarily.
- Operators would need to monitor every node and manually intervene on failures.

This workflow automates the entire recovery process, from failure detection through task reassignment, in a way that is idempotent, lock-protected, and safe against concurrent failover attempts.

### When to use this?

Use this workflow when you need to:

- Understand how DolphinScheduler handles high-availability and fault tolerance
- Design deployment architectures that maximize uptime for data pipelines
- Troubleshoot failover scenarios in a DolphinScheduler cluster
- Implement similar failover patterns in your own distributed systems

**Example use cases:**

- A Master node crashes during a large ETL pipeline — the failover system recovers all affected workflows from their current task positions on a surviving Master.
- A Worker node runs out of memory — only the tasks on that Worker are re-dispatched to healthy Workers; the rest of the workflow continues unaffected.
- A cluster is restarted — global failover on startup scans for any orphaned workflows and recovers them automatically.

---

## Quick Start

### Prerequisites

- Python 3.10+
- No external services required (registry is simulated in-memory)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-dolphinscheduler-workflow-failover-recovery.git
cd workflow-apache-dolphinscheduler-workflow-failover-recovery
pip install -r requirements.txt
```

### Basic Usage

Run the full 6-step failover demo (simulates a 3-Master, 4-Worker cluster with a Master crash):

```bash
python scripts/run_failover_demo.py
```

Run the worker failover demo (simulates a single Worker crash with task re-dispatch):

```bash
python scripts/simulate_worker_failover.py
```

---

## Project Structure

```
workflow-apache-dolphinscheduler-workflow-failover-recovery/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── failover_config.yaml          # Heartbeat, failover, and alert settings
├── src/
│   ├── __init__.py
│   ├── models/                        # Domain models (nodes, workflows, tasks, events)
│   │   ├── server_metadata.py         # MasterServerMetadata, WorkerServerMetadata
│   │   ├── workflow.py                # WorkflowInstance, WorkflowExecutionStatus
│   │   ├── task.py                    # TaskInstance, TaskExecutionStatus
│   │   ├── command.py                 # Command, WorkflowFailoverCommandParam
│   │   └── events.py                  # Failover and cluster change events
│   ├── registry/                      # Service discovery and coordination
│   │   └── registry_client.py         # In-memory ZooKeeper/etcd simulation
│   ├── cluster/                       # Cluster topology management
│   │   ├── master_clusters.py         # Master node tracking and listeners
│   │   ├── worker_clusters.py         # Worker node and group tracking
│   │   ├── slot_manager.py            # Master slot assignment and rebalancing
│   │   └── cluster_manager.py         # Central cluster initialization
│   ├── detection/                     # Failure detection
│   │   └── failure_detector.py        # Translates REMOVE events to failover events
│   ├── failover/                      # Failover orchestration
│   │   ├── failover_coordinator.py    # Central coordinator with lock protection
│   │   └── workflow_failover.py       # Single-workflow failover handler
│   ├── recovery/                      # Workflow instance recovery
│   │   └── workflow_recovery.py       # Processes recovery commands
│   ├── dispatch/                      # Task reassignment
│   │   └── task_dispatcher.py         # Round-robin dispatch to healthy workers
│   ├── reconciliation/                # Post-recovery verification
│   │   └── state_reconciler.py        # State checks, alerts, marker cleanup
│   └── utils/
│       └── registry_paths.py          # Registry path construction helpers
├── scripts/
│   ├── run_failover_demo.py           # Full 6-step master failover demo
│   └── simulate_worker_failover.py    # Worker-specific failover demo
└── tests/
    └── test_failover.py               # Unit tests (16 tests)
```

**Why this structure?**

The repository is organized by **responsibility within the failover pipeline**, matching the six steps of the workflow. Each directory corresponds to a distinct phase: cluster management, failure detection, failover initiation, recovery, task dispatch, and reconciliation. This mirrors the separation of concerns in the actual DolphinScheduler codebase (e.g., `cluster/`, `failover/`, `engine/`, `rpc/` packages) and makes it straightforward to trace each step from the workflow documentation to its implementation.

---

## Configuration

Settings are defined in `config/failover_config.yaml`.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `cluster.local_master_address` | Address of the local Master node | `192.168.1.1:5678` |
| `cluster.registry.heartbeat_interval` | Seconds between heartbeat checks | `5.0` |
| `cluster.registry.heartbeat_timeout` | Seconds before a missing heartbeat triggers failure | `15.0` |
| `failover.marker_retention_days` | Days to keep failover markers before cleanup | `7` |
| `failover.global_failover_on_startup` | Run global failover scan on master startup | `true` |
| `alerts.enabled` | Enable failover alert notifications | `true` |

---

## Detailed Usage

### Step-by-Step Walkthrough

The failover recovery workflow executes in six phases:

**Step 1: Cluster Registration and Health Monitoring**
All Master and Worker nodes register with a shared registry (ZooKeeper/etcd in production, in-memory here). Each node sends periodic heartbeats. The `SlotManager` assigns execution slots to Masters for fair work partitioning.

**Step 2: Detect Node Failure**
When a node's heartbeat expires, the registry fires a REMOVE event. The `FailureDetector` listens for these events and creates typed `MasterFailoverEvent` or `WorkerFailoverEvent` objects.

**Step 3: Initiate Failover Process**
The `FailoverCoordinator` acquires a distributed lock and identifies all workflows running on the crashed Master. Each workflow is transitioned to FAILOVER state and a recovery command is queued. Idempotency checks prevent duplicate failover processing.

**Step 4: Recover Workflow Instances**
The `WorkflowRecoveryService` processes each recovery command. It reads the preserved pre-failure state, identifies completed tasks (which are skipped), and resets pending/running tasks to SUBMITTED_SUCCESS for re-dispatch.

**Step 5: Reassign Tasks and Resume Execution**
The `TaskDispatcher` selects healthy workers from the appropriate worker group using round-robin load balancing and assigns recovered tasks.

**Step 6: Reconcile State and Verify Completion**
The `StateReconciler` verifies that all affected workflows and tasks have reached consistent states. Workflows still stuck in FAILOVER state generate alert notifications. Stale failover markers older than 7 days are cleaned from the registry.

### Key Differences: Master vs. Worker Failover

| Aspect | Master Failover | Worker Failover |
|--------|----------------|-----------------|
| Scope | Entire workflows | Individual tasks |
| Detection | Master heartbeat loss | Worker heartbeat loss |
| Recovery | New Master takes over workflow management | Tasks re-dispatched to healthy Workers |
| Lock | Distributed lock per failed Master | No lock needed |
| Command | Creates RECOVER_TOLERANCE_FAULT_PROCESS | Direct task re-dispatch |

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

The project uses standard Python conventions:
- Type hints on all function signatures
- Docstrings on all public classes and methods
- Logging at INFO level for progress, WARNING for failures, DEBUG for details

---

## References

- [Apache DolphinScheduler Repository](https://github.com/apache/dolphinscheduler)
- [DolphinScheduler Documentation](https://dolphinscheduler.apache.org/en-us/docs)
- Key source files in DolphinScheduler:
  - `FailoverCoordinator.java` — Central failover orchestration
  - `WorkflowFailover.java` — Workflow-level failover logic
  - `MasterClusters.java` / `WorkerClusters.java` — Cluster topology tracking
  - `MasterSlotManager.java` — Fair work distribution via slots
  - `IWorkflowControlClient.java` — RPC interface for recovery triggers
  - `AbstractClusterSubscribeListener.java` — Registry event processing

---

## License

Apache License 2.0 — see the [Apache DolphinScheduler license](https://github.com/apache/dolphinscheduler/blob/dev/LICENSE) for details.
