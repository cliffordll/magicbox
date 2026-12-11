import asyncio
import json
import shlex
from datetime import datetime, timezone

from mboxmonitor.config import Settings
from mboxmonitor.models import ClusterSnapshot, ComponentView
from mboxmonitor.monitor import KubernetesMonitor, _build_snapshot


async def test_snapshot_reuses_cache_and_falls_back_to_stale_data() -> None:
    monitor = KubernetesMonitor(Settings(snapshot_cache_seconds=0))
    calls = 0

    async def collect(namespace: str) -> ClusterSnapshot:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise TimeoutError("temporary ssh failure")
        return ClusterSnapshot(
            collected_at=datetime.now(timezone.utc),
            context="kind-mbox",
            namespace=namespace,
            components=[
                ComponentView(
                    name="mboxgw",
                    role="Gateway",
                    namespace="mboxgateway-system",
                    desired_replicas=1,
                    ready_replicas=1,
                )
            ],
        )

    monitor._collect_snapshot = collect
    fresh = await monitor.snapshot()
    stale = await monitor.snapshot()

    assert fresh.stale is False
    assert stale.stale is True
    assert stale.error is None
    assert stale.warning == "TimeoutError: temporary ssh failure"
    assert stale.components[0].ready_replicas == 1


async def test_concurrent_snapshots_share_one_collection() -> None:
    monitor = KubernetesMonitor(Settings(snapshot_cache_seconds=30))
    calls = 0

    async def collect(namespace: str) -> ClusterSnapshot:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        return ClusterSnapshot(
            collected_at=datetime.now(timezone.utc),
            context="kind-mbox",
            namespace=namespace,
        )

    monitor._collect_snapshot = collect
    await asyncio.gather(monitor.snapshot(), monitor.snapshot(), monitor.snapshot())

    assert calls == 1


async def test_update_worker_pool_uses_merge_patch_and_invalidates_cache() -> None:
    monitor = KubernetesMonitor(Settings())
    commands: list[tuple[str, ...]] = []
    monitor._cache["mbox-acceptance"] = (
        1,
        ClusterSnapshot(
            collected_at=datetime.now(timezone.utc),
            namespace="mbox-acceptance",
        ),
    )

    async def run(*arguments: str) -> str:
        commands.append(arguments)
        if arguments[:3] == ("get", "workerpool", "wp-test"):
            return """{
                "metadata":{"resourceVersion":"123"},
                "spec":{"podTemplate":{"spec":{"containers":[
                    {"name":"manager","image":"manager:test","resources":{"limits":{"memory":"1Gi"}}},
                    {"name":"nginx","image":"nginx:test"}
                ]}}}
            }"""
        return "workerpool.platform.mbox.local/wp-test patched"

    monitor._run = run
    await monitor.update_worker_pool(
        "wp-test", 2, 4, 5, 30, 1, 250, 1000, 2048, 8192, 25, 100, 32, 128
    )

    assert commands[1][:5] == ("patch", "workerpool", "wp-test", "--type=merge", "-p")
    patch = json.loads(commands[1][5])
    assert patch["metadata"]["resourceVersion"] == "123"
    assert patch["spec"]["minReplicas"] == 2
    assert patch["spec"]["maxReplicas"] == 4
    manager = patch["spec"]["podTemplate"]["spec"]["containers"][0]
    assert manager["image"] == "manager:test"
    assert manager["resources"] == {
        "limits": {"memory": "8192Mi", "cpu": "1000m"},
        "requests": {"cpu": "250m", "memory": "2048Mi"},
    }
    assert manager["env"] == [
        {"name": "MBOX_MANAGER_MAX_CONCURRENT_STARTS", "value": "1"}
    ]
    nginx = patch["spec"]["podTemplate"]["spec"]["containers"][1]
    assert nginx["image"] == "nginx:test"
    assert nginx["resources"] == {
        "limits": {"cpu": "100m", "memory": "128Mi"},
        "requests": {"cpu": "25m", "memory": "32Mi"},
    }
    assert monitor._cache == {}


async def test_remote_run_shell_quotes_json_patch() -> None:
    monitor = KubernetesMonitor(
        Settings(kubernetes_ssh_host="mbox-remote", kubernetes_context="kind-mbox")
    )
    commands: list[tuple[list[str], str]] = []

    async def execute(
        command: list[str], description: str, input_text: str | None = None
    ) -> str:
        assert input_text is None
        commands.append((command, description))
        return "patched"

    monitor._execute = execute
    payload = '{"spec":{"maxReplicas":4}}'
    await monitor._run(
        "patch",
        "workerpool",
        "wp-test",
        "--type=merge",
        "-p",
        payload,
    )

    command, description = commands[0]
    assert command[:2] == ["ssh", "mbox-remote"]
    assert len(command) == 3
    assert "--context kind-mbox" in command[2]
    assert shlex.quote(payload) in command[2]
    assert description == "kubectl"


async def test_collect_worker_capacities_ignores_unavailable_manager() -> None:
    monitor = KubernetesMonitor(Settings())
    commands: list[tuple[str, ...]] = []

    async def run(*arguments: str) -> str:
        commands.append(arguments)
        if "worker-a:8080" in arguments[-1]:
            return json.dumps({"active_runtimes": 2, "active_runtime_limit": 5})
        raise ValueError("Manager unavailable")

    monitor._run = run
    capacities = await monitor._collect_worker_capacities(
        "mbox-acceptance",
        {
            "items": [
                {"metadata": {"name": "worker-a"}},
                {"metadata": {"name": "worker-b"}},
            ]
        },
    )

    assert capacities == {"worker-a": {"active_runtimes": 2, "active_runtime_limit": 5}}
    assert len(commands) == 2


async def test_collect_worker_runtime_statuses_keeps_latest_manager_times() -> None:
    monitor = KubernetesMonitor(Settings())

    async def run(*arguments: str) -> str:
        assert arguments[:2] == ("get", "--raw")
        return json.dumps(
            {
                "items": [
                    {
                        "runtime_id": "rt-1",
                        "state": "running",
                        "running_at": "2026-07-18T01:02:03Z",
                        "restart_duration_ms": 1250.5,
                        "restart_count": 1,
                    }
                ]
            }
        )

    monitor._run = run
    statuses = await monitor._collect_worker_runtime_statuses(
        "mbox-acceptance", {"items": [{"metadata": {"name": "worker-a"}}]}
    )

    assert statuses["worker-a"]["rt-1"]["running_at"] == "2026-07-18T01:02:03Z"
    assert statuses["worker-a"]["rt-1"]["restart_duration_ms"] == 1250.5
    assert statuses["worker-a"]["rt-1"]["restart_count"] == 1


async def test_recreate_worker_pod_rejects_bound_runtimes() -> None:
    monitor = KubernetesMonitor(Settings())
    commands: list[tuple[str, ...]] = []

    async def run(*arguments: str) -> str:
        commands.append(arguments)
        if arguments[:2] == ("get", "pod"):
            return '{"metadata":{"labels":{"platform.mbox.local/worker-pool":"wp-test"}}}'
        if arguments[:2] == ("get", "agentruntime"):
            return (
                '{"items":[{"metadata":{"name":"rt-1"},'
                '"spec":{"desiredState":"Running"},'
                '"status":{"workerPodName":"worker-a"}}]}'
            )
        raise AssertionError(f"unexpected command: {arguments}")

    monitor._run = run
    try:
        await monitor.recreate_worker_pod("mbox-acceptance", "worker-a", "wp-test")
    except ValueError as exc:
        assert "still has 1 Runtime" in str(exc)
    else:
        raise AssertionError("expected recreation to be rejected")

    assert not any(arguments[:2] == ("delete", "pod") for arguments in commands)


async def test_manage_agent_runtime_patches_state_without_auto_restore_warning() -> None:
    monitor = KubernetesMonitor(Settings())
    commands: list[tuple[str, ...]] = []

    async def run(*arguments: str) -> str:
        commands.append(arguments)
        if arguments[:2] == ("get", "agentruntime"):
            return '{"metadata":{"name":"rt-1"},"spec":{"allocationMode":"Pool"}}'
        if arguments[:2] == ("patch", "agentruntime"):
            return "patched"
        raise AssertionError(f"unexpected command: {arguments}")

    monitor._run = run
    message = await monitor.manage_agent_runtime("rt-1", "stop")

    patch_command = next(
        command for command in commands if command[:2] == ("patch", "agentruntime")
    )
    assert patch_command[:5] == (
        "patch",
        "agentruntime",
        "rt-1",
        "--type=merge",
        "-p",
    )
    assert '"desiredState":"Stopped"' in patch_command[5]
    assert "may be restored" not in message


async def test_inject_runtime_process_crash_uses_assigned_manager_proxy() -> None:
    monitor = KubernetesMonitor(Settings())
    commands: list[tuple[tuple[str, ...], str | None]] = []

    async def run(*arguments: str, input_text: str | None = None) -> str:
        commands.append((arguments, input_text))
        if arguments[:2] == ("get", "agentruntime"):
            return json.dumps(
                {
                    "spec": {"agentRef": "ag-test", "desiredState": "Running"},
                    "status": {"phase": "Running", "workerPodName": "worker-a"},
                }
            )
        if arguments[:2] == ("create", "--raw"):
            return json.dumps({"pid": 1234})
        raise AssertionError(f"unexpected command: {arguments}")

    monitor._run = run
    message = await monitor.inject_runtime_process_crash("mbox-acceptance", "rt-test")

    command, input_text = commands[1]
    assert command == (
        "create",
        "--raw",
        "/api/v1/namespaces/mbox-acceptance/pods/worker-a:8080/proxy"
        "/internal/agents/ag-test/runtimes/rt-test/faults/process/crash",
        "-f",
        "-",
    )
    assert input_text == "{}"
    assert "1234" in message


async def test_manage_agent_runtime_uses_normal_delete() -> None:
    monitor = KubernetesMonitor(Settings())
    commands: list[tuple[str, ...]] = []

    async def run(*arguments: str) -> str:
        commands.append(arguments)
        if arguments[:2] == ("get", "agentruntime"):
            return '{"metadata":{"name":"rt-route"},"spec":{"allocationMode":"Route"}}'
        if arguments[:2] == ("delete", "agentruntime"):
            return "deleted"
        raise AssertionError(f"unexpected command: {arguments}")

    monitor._run = run
    message = await monitor.manage_agent_runtime("rt-route", "delete")

    assert ("delete", "agentruntime", "rt-route", "--wait=false") in commands
    assert "will not be recreated" in message


def test_build_snapshot_counts_runtimes_per_worker() -> None:
    snapshot = _build_snapshot(
        datetime.now(timezone.utc),
        "kind-mbox",
        "mbox-acceptance",
        {
            "items": [
                {
                    "metadata": {
                        "name": "rt-1",
                        "creationTimestamp": "2026-07-16T10:00:00Z",
                    },
                    "spec": {
                        "agentRef": "ag-test",
                        "allocationMode": "Route",
                        "workerPoolRef": "wp-test",
                    },
                    "status": {
                        "phase": "Running",
                        "workerPodName": "worker-a",
                        "conditions": [
                            {
                                "type": "Ready",
                                "status": "True",
                                "lastTransitionTime": "2026-07-16T10:00:08Z",
                            }
                        ],
                    },
                },
                {
                    "metadata": {"name": "rt-2"},
                    "spec": {
                        "agentRef": "ag-test",
                        "allocationMode": "Route",
                        "workerPoolRef": "wp-test",
                    },
                    "status": {
                        "phase": "Pending",
                        "workerPodName": "worker-a",
                        "conditions": [
                            {
                                "type": "Ready",
                                "reason": "NoSchedulableWorker",
                                "message": "No capacity",
                            }
                        ],
                    },
                },
            ]
        },
        {
            "items": [
                {
                    "metadata": {
                        "name": "worker-a",
                        "creationTimestamp": "2026-07-16T09:59:57.500Z",
                        "labels": {"platform.mbox.local/worker-pool": "wp-test"},
                        "annotations": {"platform.mbox.local/worker-state": "Active"},
                    },
                    "status": {
                        "phase": "Running",
                        "startTime": "2026-07-16T09:59:58Z",
                        "hostIP": "192.0.2.10",
                        "podIP": "10.0.0.2",
                        "containerStatuses": [
                            {
                                "name": "manager",
                                "ready": True,
                                "restartCount": 1,
                                "state": {"running": {}},
                            },
                            {"name": "nginx", "ready": True, "restartCount": 0},
                        ],
                    },
                    "spec": {
                        "nodeName": "node-a",
                        "containers": [
                            {
                                "name": "manager",
                                "image": "mboxmgr:test",
                                "resources": {
                                    "requests": {"cpu": "100m"},
                                    "limits": {"cpu": "1", "memory": "256Mi"},
                                },
                            },
                            {"name": "nginx", "image": "nginx:test"},
                        ],
                    },
                }
            ]
        },
        {
            "items": [
                {
                    "metadata": {"name": "wp-test"},
                    "spec": {
                        "minReplicas": 1,
                        "maxReplicas": 3,
                        "capacity": {"maxRuntimesPerPod": 5, "maxStreamsPerPod": 20},
                        "podTemplate": {
                            "spec": {
                                "containers": [
                                    {
                                        "name": "manager",
                                        "env": [
                                            {
                                                "name": "MBOX_MANAGER_MAX_CONCURRENT_STARTS",
                                                "value": "2",
                                            }
                                        ],
                                        "resources": {
                                            "requests": {"cpu": "250m", "memory": "2Gi"},
                                            "limits": {"cpu": "1", "memory": "8Gi"},
                                        },
                                    },
                                    {
                                        "name": "nginx",
                                        "resources": {
                                            "requests": {"cpu": "25m", "memory": "32Mi"},
                                            "limits": {"cpu": "100m", "memory": "128Mi"},
                                        },
                                    },
                                ]
                            }
                        },
                    },
                    "status": {
                        "readyPods": 2,
                        "activePods": 1,
                        "idlePods": 1,
                        "configuredRuntimeLimit": 10,
                        "measuredStableRuntimeLimit": 4,
                        "activeRuntimes": 2,
                        "availableRuntimeSlots": 8,
                        "cpuLimitMilli": 2000,
                        "memoryLimitBytes": 536870912,
                        "managerOverheadBytes": 67108864,
                        "agentProcessCPUP95Milli": 100,
                        "agentProcessMemoryP95Bytes": 67108864,
                        "agentStartupP95MS": 250,
                    },
                }
            ]
        },
        {
            "items": [
                {
                    "metadata": {
                        "name": "mboxplatform-dispatcher",
                        "namespace": "mboxplatform-system",
                    },
                    "spec": {"replicas": 2},
                    "status": {"readyReplicas": 2, "availableReplicas": 2, "updatedReplicas": 2},
                },
                {
                    "metadata": {
                        "name": "mboxplatform-controller-manager",
                        "namespace": "mboxplatform-system",
                    },
                    "spec": {"replicas": 1},
                    "status": {"readyReplicas": 1, "availableReplicas": 1, "updatedReplicas": 1},
                },
            ]
        },
        {
            "items": [
                {
                    "metadata": {"name": "mboxgw", "namespace": "mboxgateway-system"},
                    "spec": {"replicas": 1},
                    "status": {"readyReplicas": 1, "availableReplicas": 1, "updatedReplicas": 1},
                }
            ]
        },
        worker_capacities={
            "worker-a": {
                "active_processes": 1,
                "active_runtimes": 1,
                "active_runtime_limit": 5,
                "available_runtime_slots": 4,
                "starts_in_progress": 1,
                "starts_pending": 2,
                "cpu_usage_millicores": 125.5,
                "memory_usage_bytes": 134217728,
                "memory_limit_bytes": None,
                "fault_injection_enabled": True,
                "agent_process_restarts": 3,
            }
        },
        worker_runtime_statuses={
            "worker-a": {
                "rt-1": {
                    "runtime_id": "rt-1",
                    "state": "running",
                    "running_at": "2026-07-16T10:05:11Z",
                    "restart_duration_ms": 1000.5,
                    "process_started_at": "2026-07-16T10:05:01Z",
                    "queue_duration_ms": 125.5,
                    "dispatch_duration_ms": 250.25,
                    "agent_startup_duration_ms": 750.25,
                    "components": {"agent": {"restart_count": 2}},
                }
            }
        },
    )

    assert len(snapshot.runtimes) == 2
    assert snapshot.workers[0].runtime_count == 2
    assert snapshot.workers[0].ready == "2/2"
    assert snapshot.workers[0].worker_pool == "wp-test"
    assert snapshot.workers[0].worker_state == "Active"
    assert snapshot.workers[0].node == "node-a"
    assert snapshot.workers[0].node_ip == "192.0.2.10"
    assert snapshot.workers[0].runtime_ids == ["rt-1", "rt-2"]
    assert snapshot.workers[0].containers[0].image == "mboxmgr:test"
    assert snapshot.workers[0].containers[0].state == "running"
    assert snapshot.workers[0].containers[0].requests == {"cpu": "100m"}
    assert snapshot.workers[0].active_processes == 1
    assert snapshot.workers[0].active_runtimes == 1
    assert snapshot.workers[0].active_runtime_limit == 5
    assert snapshot.workers[0].available_runtime_slots == 4
    assert snapshot.workers[0].starts_in_progress == 1
    assert snapshot.workers[0].starts_pending == 2
    assert snapshot.workers[0].cpu_usage_millicores == 125.5
    assert snapshot.workers[0].memory_usage_bytes == 134217728
    assert snapshot.workers[0].cpu_limit_millicores == 1000
    assert snapshot.workers[0].memory_limit_bytes == 256 * 1024**2
    assert snapshot.workers[0].manager_memory_limit_bytes == 256 * 1024**2
    assert snapshot.workers[0].fault_injection_enabled is True
    assert snapshot.workers[0].agent_process_restarts == 3
    assert snapshot.workers[0].started_at == "2026-07-16T09:59:58Z"
    assert snapshot.workers[0].startup_duration_ms == 500
    assert snapshot.runtime_states == {"Pending": 1, "Running": 1}
    assert snapshot.runtimes[0].started_at == "2026-07-16T10:05:11Z"
    assert snapshot.runtimes[0].startup_duration_ms == 1000.5
    assert snapshot.runtimes[0].process_started_at == "2026-07-16T10:05:01Z"
    assert snapshot.runtimes[0].queue_duration_ms == 125.5
    assert snapshot.runtimes[0].dispatch_duration_ms == 250.25
    assert snapshot.runtimes[0].agent_startup_duration_ms == 750.25
    assert snapshot.runtimes[0].restart_count == 2
    assert snapshot.runtimes[0].node_name == "node-a"
    assert snapshot.runtimes[0].node_ip == "192.0.2.10"
    assert snapshot.runtimes[0].pod_ip == "10.0.0.2"
    assert snapshot.runtimes[1].reason == "NoSchedulableWorker"
    assert snapshot.worker_pools[0].runtime_count == 2
    assert snapshot.worker_pools[0].pending_runtimes == 1
    assert snapshot.worker_pools[0].configured_runtime_limit == 10
    assert snapshot.worker_pools[0].measured_stable_runtime_limit == 4
    assert snapshot.worker_pools[0].available_runtime_slots == 8
    assert snapshot.worker_pools[0].max_concurrent_starts == 2
    assert snapshot.worker_pools[0].manager_cpu_request_millicores == 250
    assert snapshot.worker_pools[0].manager_cpu_limit_millicores == 1000
    assert snapshot.worker_pools[0].manager_memory_request_mebibytes == 2048
    assert snapshot.worker_pools[0].manager_memory_limit_mebibytes == 8192
    assert snapshot.worker_pools[0].nginx_cpu_request_millicores == 25
    assert snapshot.worker_pools[0].nginx_cpu_limit_millicores == 100
    assert snapshot.worker_pools[0].nginx_memory_request_mebibytes == 32
    assert snapshot.worker_pools[0].nginx_memory_limit_mebibytes == 128
    assert snapshot.worker_pools[0].capacity_matrix == {
        "512Mi": 4,
        "1Gi": 4,
        "2Gi": 4,
        "4Gi": 4,
    }
    assert snapshot.worker_pools[0].recommended_max_runtimes_per_pod == 3
    assert [component.role for component in snapshot.components] == [
        "Gateway",
        "Dispatcher",
        "Controller Manager",
    ]


def test_build_snapshot_exposes_route_recovery_metadata() -> None:
    snapshot = _build_snapshot(
        datetime.now(timezone.utc),
        "kind-mbox",
        "mbox-acceptance",
        {
            "items": [
                {
                    "metadata": {
                        "name": "rt-new",
                        "annotations": {
                            "platform.mbox.local/route-id": "route-1",
                            "platform.mbox.local/binding-epoch": "3",
                            "platform.mbox.local/previous-runtime-id": "rt-old",
                        },
                    },
                    "spec": {"allocationMode": "Route"},
                    "status": {
                        "phase": "Pending",
                        "conditions": [{"type": "RecoveryReady", "status": "False"}],
                    },
                }
            ]
        },
        {"items": []},
    )

    runtime = snapshot.runtimes[0]
    assert runtime.recovery_route_id == "route-1"
    assert runtime.recovery_binding_epoch == 3
    assert runtime.recovery_previous_runtime_id == "rt-old"
    assert runtime.recovery_ready is False


def test_build_snapshot_exposes_agent_startup_chain_without_spec_secrets() -> None:
    snapshot = _build_snapshot(
        datetime.now(timezone.utc),
        "kind-mbox",
        "mbox-acceptance",
        {"items": []},
        {
            "items": [
                {
                    "metadata": {
                        "name": "worker-agent-demo",
                        "labels": {"platform.mbox.local/worker-pool": "wp-agent-runtime"},
                    },
                    "spec": {
                        "containers": [{"name": "manager", "env": []}],
                        "volumes": [
                            {
                                "name": "runtime-specs",
                                "configMap": {"name": "mboxmgr-runtime-specs"},
                            }
                        ],
                    },
                    "status": {"containerStatuses": []},
                },
                {
                    "metadata": {
                        "name": "worker-mock",
                        "labels": {"platform.mbox.local/worker-pool": "wp-mock"},
                    },
                    "spec": {
                        "containers": [
                            {
                                "name": "manager",
                                "env": [
                                    {
                                        "name": "MBOX_MANAGER_RUNTIME_SPECS",
                                        "value": "/app/mock/runtime-specs.json",
                                    }
                                ],
                            }
                        ]
                    },
                    "status": {"containerStatuses": []},
                },
            ]
        },
        agent_payload={
            "items": [
                {
                    "metadata": {"name": "ag-agent-demo-existing"},
                    "spec": {
                        "displayName": "客服智能体",
                        "servingState": "Online",
                        "runtimeState": "Running",
                        "workerPoolRef": "wp-agent-runtime",
                        "revisions": [
                            {
                                "revisionRef": "rev-agent-demo-existing-v1",
                                "trafficWeight": 100,
                                "replicas": 1,
                            }
                        ],
                    },
                },
                {
                    "metadata": {"name": "ag-mock"},
                    "spec": {
                        "workerPoolRef": "wp-mock",
                        "revisions": [
                            {
                                "revisionRef": "rev-mock-v1",
                                "trafficWeight": 100,
                                "replicas": 0,
                            }
                        ],
                    },
                },
            ]
        },
        revision_payload={
            "items": [
                {
                    "metadata": {"name": "rev-agent-demo-existing-v1"},
                    "spec": {
                        "agentRef": "ag-agent-demo-existing",
                        "runtimeSpecRef": "agent-runtime-v1",
                        "lifecycleState": "Published",
                        "businessEndpoints": [
                            {
                                "name": "chat-messages",
                                "platformPath": (
                                    "/agents/ag-agent-demo-existing/api/apps/chat-messages"
                                ),
                                "runtimePath": "/api/apps/chat-messages",
                                "methods": ["POST"],
                            }
                        ],
                    },
                },
                {
                    "metadata": {"name": "rev-mock-v1"},
                    "spec": {
                        "agentRef": "ag-mock",
                        "runtimeSpecRef": "agent-mock-v1",
                        "lifecycleState": "Published",
                    },
                },
            ]
        },
        runtime_specs_payload={
            "metadata": {"name": "mboxmgr-runtime-specs"},
            "data": {
                "runtime-specs.json": json.dumps(
                    {
                        "specs": {
                            "agent-runtime-v1": {
                                "command": ["/bin/bash"],
                                "arguments": ["/agent-demo/agent_start.sh"],
                                "environment": {"SECRET_VALUE": "must-not-leak"},
                            }
                        }
                    }
                )
            },
        },
    )

    agents = {agent.agent_id: agent for agent in snapshot.agents}
    revisions = {revision.revision_id: revision for revision in snapshot.agent_revisions}
    specs = {runtime_spec.name: runtime_spec for runtime_spec in snapshot.runtime_specs}
    assert agents["ag-agent-demo-existing"].worker_pool == "wp-agent-runtime"
    assert agents["ag-agent-demo-existing"].agent_name == "客服智能体"
    assert agents["ag-agent-demo-existing"].revisions[0].traffic_weight == 100
    assert revisions["rev-agent-demo-existing-v1"].runtime_spec_ref == "agent-runtime-v1"
    assert revisions["rev-agent-demo-existing-v1"].business_endpoints[0].runtime_path == (
        "/api/apps/chat-messages"
    )
    assert specs["agent-runtime-v1"].command_summary == (
        "/bin/bash /agent-demo/agent_start.sh"
    )
    assert specs["agent-runtime-v1"].worker_pools == ["wp-agent-runtime"]
    assert specs["agent-mock-v1"].worker_pools == ["wp-mock"]
    assert "must-not-leak" not in snapshot.model_dump_json()


async def test_manage_agent_runtime_rejects_stop_during_route_recovery() -> None:
    monitor = KubernetesMonitor(Settings())

    async def run(*arguments: str) -> str:
        if arguments == ("get", "agentruntime", "rt-old", "-o", "json"):
            return '{"metadata":{"name":"rt-old"},"spec":{"allocationMode":"Route"}}'
        if arguments == ("get", "agentruntime", "-o", "json"):
            return (
                '{"items":[{"metadata":{"name":"rt-new","annotations":{'
                '"platform.mbox.local/route-id":"route-1",'
                '"platform.mbox.local/previous-runtime-id":"rt-old"}},'
                '"status":{"conditions":[{"type":"RecoveryReady","status":"False"}]}}]}'
            )
        raise AssertionError(f"unexpected command: {arguments}")

    monitor._run = run
    try:
        await monitor.manage_agent_runtime("rt-old", "stop")
    except ValueError as exc:
        assert "protected by active Route recovery rt-new" in str(exc)
    else:
        raise AssertionError("expected active recovery protection")
