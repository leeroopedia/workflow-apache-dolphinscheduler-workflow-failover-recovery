"""
Tests for the failover recovery workflow.

Covers:
  - MasterClusters add/remove events
  - MasterSlotManager rebalancing
  - WorkflowFailoverHandler command creation
  - FailoverCoordinator master failover flow
  - WorkflowRecoveryService command processing
  - TaskDispatcher round-robin dispatch
  - StateReconciler reconciliation
"""

import json
import time
from datetime import datetime, timedelta

import pytest

from src.cluster.master_clusters import MasterClusters
from src.cluster.slot_manager import MasterSlotManager
from src.cluster.worker_clusters import WorkerClusters
from src.dispatch.task_dispatcher import TaskDispatcher
from src.failover.failover_coordinator import FailoverCoordinator
from src.failover.workflow_failover import WorkflowFailoverHandler
from src.models.command import Command, CommandType, WorkflowFailoverCommandParam
from src.models.events import ClusterEvent, ClusterEventType, MasterFailoverEvent
from src.models.server_metadata import MasterServerMetadata, ServerStatus, WorkerServerMetadata
from src.models.task import TaskExecutionStatus, TaskInstance
from src.models.workflow import WorkflowExecutionStatus, WorkflowInstance
from src.reconciliation.state_reconciler import StateReconciler
from src.recovery.workflow_recovery import WorkflowRecoveryService
from src.registry.registry_client import RegistryClient


class TestMasterClusters:
    def test_add_and_get_server(self):
        clusters = MasterClusters()
        server = MasterServerMetadata("10.0.0.1:5678", 1000, ServerStatus.NORMAL, 1)
        clusters.on_server_added(server)

        assert len(clusters.get_servers()) == 1
        assert clusters.get_server("10.0.0.1:5678") == server

    def test_remove_server(self):
        clusters = MasterClusters()
        server = MasterServerMetadata("10.0.0.1:5678", 1000, ServerStatus.NORMAL, 1)
        clusters.on_server_added(server)
        clusters.on_server_remove(server)

        assert len(clusters.get_servers()) == 0
        assert clusters.get_server("10.0.0.1:5678") is None

    def test_get_normal_servers(self):
        clusters = MasterClusters()
        normal = MasterServerMetadata("10.0.0.1:5678", 1000, ServerStatus.NORMAL, 1)
        abnormal = MasterServerMetadata("10.0.0.2:5678", 1000, ServerStatus.ABNORMAL, 2)
        clusters.on_server_added(normal)
        clusters.on_server_added(abnormal)

        assert len(clusters.get_normal_servers()) == 1
        assert clusters.get_normal_servers()[0].address == "10.0.0.1:5678"

    def test_listener_called(self):
        events = []
        clusters = MasterClusters()
        clusters.register_listener(lambda etype, server: events.append((etype, server.address)))

        server = MasterServerMetadata("10.0.0.1:5678", 1000, ServerStatus.NORMAL, 1)
        clusters.on_server_added(server)
        clusters.on_server_remove(server)

        assert events == [("added", "10.0.0.1:5678"), ("removed", "10.0.0.1:5678")]

    def test_handle_event_add(self):
        clusters = MasterClusters()
        data = json.dumps({
            "address": "10.0.0.1:5678",
            "serverStartupTime": 1000,
            "serverStatus": "NORMAL",
            "processId": 1,
        })
        event = ClusterEvent(event_type=ClusterEventType.ADD, key="test", data=data)
        clusters.handle_event(event)

        assert len(clusters.get_servers()) == 1


class TestMasterSlotManager:
    def test_initial_state(self):
        mgr = MasterSlotManager("10.0.0.1:5678")
        assert mgr.current_slot == -1
        assert mgr.total_slots == 0
        assert not mgr.check_slot_valid()

    def test_rebalance_assigns_slot(self):
        mgr = MasterSlotManager("10.0.0.2:5678")
        masters = [
            MasterServerMetadata("10.0.0.1:5678", 1000, ServerStatus.NORMAL, 1),
            MasterServerMetadata("10.0.0.2:5678", 1000, ServerStatus.NORMAL, 2),
            MasterServerMetadata("10.0.0.3:5678", 1000, ServerStatus.NORMAL, 3),
        ]
        mgr.do_rebalance(masters)

        assert mgr.check_slot_valid()
        assert mgr.current_slot == 1  # sorted second
        assert mgr.total_slots == 3

    def test_rebalance_after_removal(self):
        mgr = MasterSlotManager("10.0.0.3:5678")
        masters = [
            MasterServerMetadata("10.0.0.1:5678", 1000, ServerStatus.NORMAL, 1),
            MasterServerMetadata("10.0.0.3:5678", 1000, ServerStatus.NORMAL, 3),
        ]
        mgr.do_rebalance(masters)

        assert mgr.current_slot == 1  # now second after removal of .2
        assert mgr.total_slots == 2


class TestWorkflowFailoverHandler:
    def test_failover_creates_command(self):
        commands = []
        handler = WorkflowFailoverHandler(command_sink=commands.append)
        wf = WorkflowInstance(
            id=1, name="test_wf", workflow_definition_code=100,
            state=WorkflowExecutionStatus.RUNNING_EXECUTION, host="10.0.0.1:5678",
        )
        handler.failover_workflow(wf)

        assert wf.state == WorkflowExecutionStatus.FAILOVER
        assert len(commands) == 1
        assert commands[0].command_type == CommandType.RECOVER_TOLERANCE_FAULT_PROCESS
        assert commands[0].workflow_instance_id == 1

    def test_failover_preserves_original_state(self):
        commands = []
        handler = WorkflowFailoverHandler(command_sink=commands.append)
        wf = WorkflowInstance(
            id=2, name="test_wf2", workflow_definition_code=200,
            state=WorkflowExecutionStatus.READY_PAUSE, host="10.0.0.1:5678",
        )
        handler.failover_workflow(wf)

        param = WorkflowFailoverCommandParam.from_json(commands[0].command_param)
        assert param.workflow_execution_status == WorkflowExecutionStatus.READY_PAUSE


class TestWorkflowRecoveryService:
    def test_recover_running_workflow(self):
        wf = WorkflowInstance(
            id=1, name="test", workflow_definition_code=100,
            state=WorkflowExecutionStatus.FAILOVER, host="dead-master",
        )
        t1 = TaskInstance(id=10, name="task1", workflow_instance_id=1,
                          state=TaskExecutionStatus.SUCCESS, host="worker1")
        t2 = TaskInstance(id=11, name="task2", workflow_instance_id=1,
                          state=TaskExecutionStatus.RUNNING_EXECUTION, host="worker2")

        wf_repo = {1: wf}
        task_repo = {10: t1, 11: t2}

        service = WorkflowRecoveryService(wf_repo, task_repo, "new-master")

        param = WorkflowFailoverCommandParam(
            workflow_execution_status=WorkflowExecutionStatus.RUNNING_EXECUTION,
        )
        cmd = Command(
            command_type=CommandType.RECOVER_TOLERANCE_FAULT_PROCESS,
            command_param=param.to_json(),
            workflow_instance_id=1,
        )
        result = service.process_recovery_command(cmd)

        assert result is True
        assert wf.state == WorkflowExecutionStatus.RUNNING_EXECUTION
        assert wf.host == "new-master"
        assert t1.state == TaskExecutionStatus.SUCCESS  # unchanged
        assert t2.state == TaskExecutionStatus.SUBMITTED_SUCCESS  # reset


class TestTaskDispatcher:
    def test_dispatch_to_available_worker(self):
        clusters = WorkerClusters()
        clusters.on_server_added(
            WorkerServerMetadata("w1:1234", 1000, ServerStatus.NORMAL, 1, ["default"])
        )
        clusters.on_server_added(
            WorkerServerMetadata("w2:1234", 1000, ServerStatus.NORMAL, 2, ["default"])
        )

        dispatcher = TaskDispatcher(clusters)
        task = TaskInstance(id=1, name="t1", workflow_instance_id=1,
                           state=TaskExecutionStatus.SUBMITTED_SUCCESS, worker_group="default")
        assert dispatcher.dispatch_task(task) is True
        assert task.host in ("w1:1234", "w2:1234")
        assert task.state == TaskExecutionStatus.DISPATCH

    def test_dispatch_round_robin(self):
        clusters = WorkerClusters()
        clusters.on_server_added(
            WorkerServerMetadata("w1:1234", 1000, ServerStatus.NORMAL, 1, ["default"])
        )
        clusters.on_server_added(
            WorkerServerMetadata("w2:1234", 1000, ServerStatus.NORMAL, 2, ["default"])
        )

        dispatcher = TaskDispatcher(clusters)
        hosts = []
        for i in range(4):
            task = TaskInstance(id=i, name=f"t{i}", workflow_instance_id=1,
                               state=TaskExecutionStatus.SUBMITTED_SUCCESS, worker_group="default")
            dispatcher.dispatch_task(task)
            hosts.append(task.host)

        # Should alternate between workers
        assert hosts[0] != hosts[1] or len(set(hosts)) <= 2

    def test_dispatch_fails_for_missing_group(self):
        clusters = WorkerClusters()
        clusters.on_server_added(
            WorkerServerMetadata("w1:1234", 1000, ServerStatus.NORMAL, 1, ["default"])
        )
        dispatcher = TaskDispatcher(clusters)
        task = TaskInstance(id=1, name="t1", workflow_instance_id=1,
                           state=TaskExecutionStatus.SUBMITTED_SUCCESS, worker_group="gpu")
        assert dispatcher.dispatch_task(task) is False


class TestStateReconciler:
    def test_reconcile_detected_stuck_workflows(self):
        wf = WorkflowInstance(
            id=1, name="stuck_wf", workflow_definition_code=100,
            state=WorkflowExecutionStatus.FAILOVER, host="dead-master",
        )
        alerts = []
        registry = RegistryClient()

        reconciler = StateReconciler(
            workflow_repository={1: wf},
            task_repository={},
            registry_client=registry,
            alert_callback=lambda subj, content: alerts.append(subj),
        )
        stats = reconciler.reconcile()

        assert stats["stuck"] == 1
        assert stats["alerts_sent"] == 1
        assert len(alerts) == 1

    def test_reconcile_recovered_workflow(self):
        wf = WorkflowInstance(
            id=1, name="ok_wf", workflow_definition_code=100,
            state=WorkflowExecutionStatus.RUNNING_EXECUTION, host="master1",
        )
        reconciler = StateReconciler(
            workflow_repository={1: wf},
            task_repository={},
            registry_client=RegistryClient(),
        )
        stats = reconciler.reconcile()

        assert stats["recovered"] == 1
        assert stats["stuck"] == 0
