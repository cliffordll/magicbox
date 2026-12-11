import re
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from mboxmonitor.app import create_app
from mboxmonitor.config import Settings
from mboxmonitor.models import (
    AgentRevisionTargetView,
    AgentRevisionView,
    AgentView,
    ClusterSnapshot,
    LoadTestRequest,
    LoadTestSnapshot,
    ManagerRuntimeSpecView,
    RunState,
    RuntimeView,
    WorkerView,
)
from mboxmonitor.storage import SQLiteStore


@pytest.fixture(autouse=True)
def configure_operator(monkeypatch):
    monkeypatch.setenv("MBOX_MONITOR_OPERATOR_PASSWORD", "test-operator")


def operator_client(transport: httpx.ASGITransport) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=transport, base_url="http://mboxmonitor.test",
        auth=("operator", "test-operator"),
    )


async def test_health_and_ui_are_served() -> None:
    transport = httpx.ASGITransport(app=create_app())
    async with operator_client(transport) as client:
        health = await client.get("/api/healthz")
        summaries = await client.get("/api/load/tests/summaries")
        index = await client.get("/")
        script = await client.get("/assets/app.js")
        styles = await client.get("/assets/styles.css")

    assert health.json() == {"status": "ok"}
    assert summaries.json() == []
    assert index.status_code == 200
    assert index.headers["cache-control"] == "no-store"
    assert 'data-page-target="tasks"' in index.text
    assert 'data-page-target="detail"' in index.text
    assert 'data-page-target="platform"' in index.text
    assert 'data-page-target="workerpools"' in index.text
    assert 'data-page-target="agents"' in index.text
    assert 'data-page-target="resources"' in index.text
    assert 'data-page-target="versions"' in index.text
    assert 'data-page-target="traffic"' not in index.text
    assert "MagicBox 综合管理台" in index.text
    assert index.text.index('data-page-target="detail"') < index.text.index('id="healthText"')
    assert "confirmationInput" not in script.text
    assert "输入 ${resourceName} 确认" not in script.text
    assert "/serving/actions" in script.text
    assert 'id="publishAgentForm"' in index.text
    assert "/publish" in script.text
    assert "集中查看全部智能体" in index.text
    assert "Revision ID" in index.text
    assert 'id="publishRevisionId" placeholder="发布后自动生成" readonly' in index.text
    assert "displayVersion(revision.version)" in script.text
    assert "shortId(revision.revision_id)" in script.text
    assert "正在登记新版本，不会自动切换流量" in script.text
    assert "/revisions/traffic" in script.text
    assert "请选择下架方式" in script.text
    assert "请选择 Runtime 处理" in script.text
    assert "请选择下架后处理" in script.text
    assert "停止处理（入口保持关闭）" in script.text
    assert "排空超时后入口保持关闭，不执行 Runtime 停止或删除" in script.text
    assert "强制继续下架" in script.text
    assert "显式恢复" in script.text
    assert "preview.worker_pool_id" in script.text
    assert "preview.runtime_allocation_mode" in script.text
    assert "preview.runtimes" in script.text
    assert 'previewPanel.className = "offline-preview-panel"' in script.text
    assert ".offline-preview-panel { height: 240px; overflow-y: auto;" in styles.text
    assert "/api/cluster/summary" in script.text
    assert "/api/agents?" in script.text
    assert "/api/workers/pods?" in script.text
    assert "loadAgentTopologyDetails" in script.text
    assert "loadWorkerTopologyRuntimes" in script.text
    assert 'id="agentSearch"' in index.text
    assert 'id="workerSearch"' in index.text
    assert "平台监控仅显示资源汇总" in script.text
    assert 'activePage === "workerpools"' in script.text
    assert 'activePage === "agents"' in script.text
    assert "保留智能体（可恢复）" in script.text
    assert "永久删除智能体（不可恢复）" in script.text
    assert "必须选择下架方式、下架后处理" in script.text
    assert "deleteAgentAfterOffline" in script.text
    assert "/offline/preview" in script.text
    assert "/restore" in script.text
    assert "永久删除智能体" in script.text
    assert "删除全部 Runtime" in script.text
    assert "if (!serviceOperationsAllowed) {" in script.text
    assert "if (trafficButton) menuItems.push(trafficButton);" in script.text
    assert '<option value="Inactive">Inactive</option>' in index.text
    assert "if (!runtimeAgentAllowsManualActions(runtime)) return actions;" in script.text
    assert "runtimeDeleteButton.disabled || runtimes.length === 0" in script.text
    assert "立即永久删除" in script.text
    assert "输入 Agent ID" not in script.text
    assert 'confirmation.placeholder = agent.agent_id' not in script.text
    assert "/faults/process/crash" in script.text
    assert "模拟崩溃" in script.text
    assert '["Pod 配置", fields.slice(0, 4)]' in script.text
    assert '["Manager 配置", fields.slice(4, 9)]' in script.text
    assert '["Nginx 配置", fields.slice(9, 13)]' in script.text
    assert 'numberField("Runtime 启动并发数"' in script.text


async def test_ui_config_uses_environment_specific_defaults() -> None:
    app = create_app(
        settings=Settings(
            default_gateway_url="http://127.0.0.1:9080",
            default_agent_id="ag-mock",
            worker_namespace="mbox-acceptance",
        )
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.get("/api/config")

    assert response.json() == {
        "gateway_url": "http://127.0.0.1:9080/",
        "runtime_ui_base_url": "http://127.0.0.1:9080/",
        "agent_id": "ag-mock",
        "business_path": "/api/stream",
        "worker_namespace": "mbox-acceptance",
        "cluster_write_enabled": False,
        "lifecycle_controls_available": False,
    }


async def test_gateway_lifecycle_url_does_not_enable_controls() -> None:
    app = create_app(
        settings=Settings(
            cluster_write_enabled=True,
            gateway_lifecycle_url="http://gateway.test",
        )
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.get("/api/config")

    assert response.status_code == 200
    assert response.json()["lifecycle_controls_available"] is False

class FakeMonitor:
    def __init__(self) -> None:
        self.pool_updates: list[tuple[object, ...]] = []
        self.pod_recreates: list[tuple[str, str, str]] = []
        self.runtime_faults: list[tuple[str, str]] = []

    async def inject_runtime_process_crash(self, namespace: str, name: str) -> str:
        self.runtime_faults.append((namespace, name))
        return f"Runtime {name} crash submitted"

    async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
        return ClusterSnapshot(
            collected_at="2026-07-15T00:00:00Z",
            namespace=namespace or "mbox-acceptance",
            agents=[
                AgentView(
                    agent_id="ag-test",
                    serving_state="Online",
                    runtime_state="Running",
                    worker_pool="wp-test",
                    revisions=[
                        AgentRevisionTargetView(
                            revision_ref="rev-test-v1",
                            traffic_weight=100,
                            replicas=1,
                        )
                    ],
                )
            ],
            agent_revisions=[
                AgentRevisionView(
                    revision_id="rev-test-v1",
                    agent_id="ag-test",
                    runtime_spec_ref="agent-test-v1",
                    lifecycle_state="Published",
                )
            ],
            runtime_specs=[
                ManagerRuntimeSpecView(
                    name="agent-test-v1",
                    command_summary="/opt/agent",
                    source="test",
                    worker_pools=["wp-test"],
                )
            ],
        )

    async def update_worker_pool(self, *arguments: object) -> None:
        self.pool_updates.append(arguments)

    async def recreate_worker_pod(self, namespace: str, name: str, worker_pool: str) -> None:
        self.pod_recreates.append((namespace, name, worker_pool))


async def test_cluster_pagination_summary_and_lazy_details() -> None:
    class PagedMonitor(FakeMonitor):
        async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
            return ClusterSnapshot(
                collected_at="2026-07-23T00:00:00Z",
                namespace=namespace or "mbox-acceptance",
                agents=[
                    AgentView(
                        agent_id="ag-alpha",
                        agent_name="Alpha",
                        lifecycle_status="Online",
                        serving_state="Online",
                        worker_pool="wp-a",
                    ),
                    AgentView(
                        agent_id="ag-beta",
                        agent_name="Beta",
                        agent_slug="beta-agent",
                        lifecycle_status="Offline",
                        serving_state="Offline",
                        worker_pool="wp-b",
                    ),
                    AgentView(
                        agent_id="ag-gamma",
                        agent_name="Gamma",
                        lifecycle_status="Online",
                        serving_state="Online",
                        worker_pool="wp-a",
                    ),
                ],
                agent_revisions=[
                    AgentRevisionView(revision_id="rev-alpha", agent_id="ag-alpha"),
                    AgentRevisionView(revision_id="rev-beta", agent_id="ag-beta"),
                ],
                runtimes=[
                    RuntimeView(
                        runtime_id="rt-alpha",
                        agent_id="ag-alpha",
                        worker_pod="worker-a",
                        phase="Running",
                    ),
                    RuntimeView(
                        runtime_id="rt-beta",
                        agent_id="ag-beta",
                        worker_pod="worker-b",
                        phase="Stopped",
                    ),
                ],
                workers=[
                    WorkerView(name="worker-a", worker_pool="wp-a", ready="1/1"),
                    WorkerView(name="worker-b", worker_pool="wp-b", ready="0/1"),
                ],
                runtime_states={"Running": 1, "Stopped": 1},
            )

    app = create_app(settings=Settings(), monitor=PagedMonitor())
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        summary = await client.get("/api/cluster/summary")
        agents = await client.get("/api/agents?page=1&page_size=1&status=Online")
        agent_detail = await client.get("/api/agents/ag-alpha/details")
        workers = await client.get("/api/workers/pods?page=1&page_size=1&keyword=worker-b")
        worker_runtimes = await client.get("/api/workers/pods/worker-b/runtimes")

    assert summary.status_code == 200
    assert summary.json()["agent_count"] == 3
    assert summary.json()["worker_pod_count"] == 2
    assert summary.json()["runtime_count"] == 2
    assert summary.json()["ready_runtime_count"] == 1
    assert agents.json()["total"] == 2
    assert agents.json()["total_pages"] == 2
    assert agents.json()["items"][0]["agent_id"] == "ag-alpha"
    assert agents.json()["items"][0]["runtime_count"] == 1
    assert [item["revision_id"] for item in agents.json()["revisions"]] == ["rev-alpha"]
    assert agent_detail.json()["runtimes"][0]["runtime_id"] == "rt-alpha"
    assert workers.json()["total"] == 1
    assert workers.json()["items"][0]["name"] == "worker-b"
    assert worker_runtimes.json()["items"][0]["runtime_id"] == "rt-beta"
    assert worker_runtimes.json()["items"][0]["agent_name"] == "Beta"
    assert worker_runtimes.json()["items"][0]["agent_slug"] == "beta-agent"



class FakePlatform:
    def __init__(self) -> None:
        self.runtime_actions: list[tuple[str, str]] = []
        self.route_actions: list[tuple[str, str]] = []
        self.agent_actions: list[tuple[str, str]] = []
        self.published_agents: list[tuple[str, str, str]] = []
        self.slug_queries: list[str] = []
        self.revision_traffic: list[tuple[str, list[dict[str, object]]]] = []
        self.agent_deletion_calls: list[tuple[str, dict[str, object], str]] = []
        self.agent_offline_calls: list[tuple[str, dict[str, object], str]] = []
        self.agent_restore_calls: list[tuple[str, dict[str, object], str]] = []

    async def publish_agent(
        self, agent_id: str, worker_pool_id: str, **options: str
    ) -> dict[str, str]:
        agent_name = options.get("agent_name", agent_id)
        self.published_agents.append((agent_id, agent_name, worker_pool_id))
        return {
            "agent_id": agent_id,
            "agent_name": agent_name,
            "worker_pool_id": worker_pool_id,
            "serving_state": "Inactive",
            "runtime_state": "Running",
        }

    async def agent_serving_action(self, agent_id: str, action: str) -> dict[str, str]:
        self.agent_actions.append((agent_id, action))
        return {
            "operation_id": "op-agent",
            "target_id": agent_id,
            "target_state": "Online" if action == "online" else "Offline",
            "phase": "Accepted",
        }

    async def agent_by_slug(self, agent_slug: str) -> dict[str, str]:
        self.slug_queries.append(agent_slug)
        return {"agent_id": "a" * 32, "agent_slug": agent_slug, "agent_name": "客服智能体"}

    async def update_revision_traffic(
        self, agent_id: str, revisions: list[dict[str, object]]
    ) -> dict[str, object]:
        self.revision_traffic.append((agent_id, revisions))
        return {"agent_id": agent_id, "revisions": revisions, "updated": True}

    async def runtime_action(self, name: str, action: str) -> dict[str, str]:
        self.runtime_actions.append((name, action))
        return {
            "operation_id": "op-runtime",
            "target_id": name,
            "target_state": "Stopped",
            "phase": "Accepted",
        }

    async def route_action(self, route_id: str, action: str) -> dict[str, str]:
        self.route_actions.append((route_id, action))
        return {
            "operation_id": "op-route",
            "target_id": route_id,
            "target_state": "Dormant",
            "phase": "Accepted",
        }

    async def statistics(self, **targets: str) -> dict[str, object]:
        if 'runtime_id' in targets:
            return {
                'record': {
                    'runtime_id': targets['runtime_id'],
                    'desired_state': 'Running',
                    'phase': 'Running',
                }
            }
        route_id = targets["route_id"]
        return {
            "schema_version": "v1",
            "record": {
                "route_id": route_id,
                "runtime_id": "rt-test",
                "agent_id": "ag-test",
                "state": "Active",
                "binding_epoch": 2,
            },
        }

    async def preview_runtime_deletion(self, agent_id: str) -> dict[str, object]:
        return {
            "agent_id": agent_id,
            "runtime_count": 2,
            "pool_runtime_count": 1,
            "route_runtime_count": 1,
            "phase_counts": {"Running": 2},
            "worker_counts": {"worker-a": 2},
            "active_routes": [{"route_id": "route-1"}],
        }

    async def agent_status(self, agent_id: str) -> dict[str, object]:
        return {
            "agent_id": agent_id, "lifecycle_status": "Offline",
            "runtime_count": 0, "ready_runtime_count": 0,
            "active_request_count": None,
        }

    async def preview_agent_offline(self, agent_id: str) -> dict[str, object]:
        return {
            "agent_id": agent_id, "lifecycle_status": "Online",
            "runtime_count": 2, "ready_runtime_count": 2,
            "active_request_count": None, "recent_request_count": None,
            "revisions": [{"version": "V2", "traffic_weight": 100}],
            "inventory_fingerprint": "inventory-one",
        }

    async def create_agent_offline(
        self, agent_id: str, payload: dict[str, object]
    ) -> dict[str, object]:
        self.agent_offline_calls.append((agent_id, payload))
        return {"operation_id": "op-offline", "phase": "Pending"}

    async def create_agent_restore(
        self, agent_id: str, payload: dict[str, object]
    ) -> dict[str, object]:
        self.agent_restore_calls.append((agent_id, payload))
        return {"operation_id": "op-restore", "phase": "Pending"}

    async def agent_operation(
        self, agent_id: str
    ) -> dict[str, object]:
        return {
            "operation_id": "op-offline", "agent_id": agent_id,
            "operation_type": "Offline", "phase": "Complete",
        }

    async def create_runtime_deletion(
        self, agent_id: str, payload: dict[str, object], idempotency_key: str
    ) -> dict[str, object]:
        return {
            "operation_id": "op-delete",
            "agent_id": agent_id,
            "mode": payload["mode"],
            "phase": "Pending",
            "targets": ["rt-1", "rt-2"],
            "failed_targets": {},
            "total": 2,
            "pending": 2,
            "deleting": 0,
            "succeeded": 0,
            "failed": 0,
            "started_at": "2026-07-15T00:00:00Z",
        }

    async def runtime_deletion(self, agent_id: str) -> dict[str, object]:
        result = await self.create_runtime_deletion(agent_id, {"mode": "permanent"}, "idem-123456")
        result["operation_id"] = "op-delete"
        return result

    async def retry_runtime_deletion(
        self, agent_id: str
    ) -> dict[str, object]:
        return await self.runtime_deletion(agent_id)

    async def create_agent_deletion(
        self, agent_id: str, payload: dict[str, object]
    ) -> dict[str, object]:
        self.agent_deletion_calls.append((agent_id, payload))
        return {
            "operation_id": "op-agent-delete",
            "agent_id": agent_id,
            "phase": "Pending",
            "runtime_count": 2,
            "revision_count": 1,
        }

    async def agent_deletion(
        self, agent_id: str
    ) -> dict[str, object]:
        return {
            "operation_id": "op-agent-delete",
            "agent_id": agent_id,
            "phase": "Complete",
            "runtime_count": 0,
            "revision_count": 0,
        }

    async def retry_agent_deletion(
        self, agent_id: str
    ) -> dict[str, object]:
        return {
            "operation_id": "op-agent-delete",
            "agent_id": agent_id,
            "phase": "Pending",
            "runtime_count": 1,
            "revision_count": 1,
        }


class FakeLoadTests:
    def __init__(self) -> None:
        self.deleted_runs: list[str] = []
        self.delete_finished_calls = 0

    def known_route_ids(self) -> list[str]:
        return ["route-test"]

    async def delete(self, run_id: str) -> bool:
        self.deleted_runs.append(run_id)
        return True

    async def delete_finished(self) -> tuple[int, int]:
        self.delete_finished_calls += 1
        return 3, 1

    async def shutdown(self) -> None:
        return None


async def test_delete_finished_load_test() -> None:
    load_tests = FakeLoadTests()
    app = create_app(monitor=FakeMonitor(), load_tests=load_tests)
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.delete("/api/load/tests/run-finished")

    assert response.status_code == 200
    assert load_tests.deleted_runs == ["run-finished"]


async def test_delete_all_finished_load_tests() -> None:
    load_tests = FakeLoadTests()
    app = create_app(monitor=FakeMonitor(), load_tests=load_tests)
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.delete("/api/load/tests")

    assert response.status_code == 200
    assert response.json()["message"] == "已删除 3 个已结束任务；保留 1 个执行中任务"
    assert load_tests.delete_finished_calls == 1


async def test_cluster_writes_are_disabled_by_default() -> None:
    transport = httpx.ASGITransport(app=create_app(monitor=FakeMonitor()))
    async with operator_client(transport) as client:
        response = await client.patch(
            "/api/workers/pools/wp-test",
            json={
                "name": "wp-test",
                "min_replicas": 1,
                "max_replicas": 3,
                "max_runtimes_per_pod": 5,
                "max_streams_per_pod": 20,
                "manager_cpu_request_millicores": 0,
                "manager_cpu_limit_millicores": 0,
                "manager_memory_request_mebibytes": 0,
                "manager_memory_limit_mebibytes": 0,
                "nginx_cpu_request_millicores": 0,
                "nginx_cpu_limit_millicores": 0,
                "nginx_memory_request_mebibytes": 0,
                "nginx_memory_limit_mebibytes": 0,
                "confirm_name": "wp-test",
            },
        )

    assert response.status_code == 403


async def test_worker_pool_update_and_worker_pod_recreate() -> None:
    monitor = FakeMonitor()
    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        monitor=monitor,
        platform_client=platform,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        pool_response = await client.patch(
            "/api/workers/pools/wp-test",
            json={
                "name": "wp-test",
                "min_replicas": 2,
                "max_replicas": 4,
                "max_runtimes_per_pod": 5,
                "max_streams_per_pod": 30,
                "max_concurrent_starts": 2,
                "manager_cpu_request_millicores": 250,
                "manager_cpu_limit_millicores": 1000,
                "manager_memory_request_mebibytes": 2048,
                "manager_memory_limit_mebibytes": 8192,
                "nginx_cpu_request_millicores": 25,
                "nginx_cpu_limit_millicores": 100,
                "nginx_memory_request_mebibytes": 32,
                "nginx_memory_limit_mebibytes": 128,
                "confirm_name": "wp-test",
            },
        )
        pod_response = await client.post(
            "/api/workers/pods/worker-a/recreate",
            json={
                "name": "worker-a",
                "namespace": "mbox-acceptance",
                "worker_pool": "wp-test",
                "confirm_name": "worker-a",
            },
        )
        runtime_response = await client.post(
            "/api/runtimes/rt-test/actions",
            json={"name": "rt-test", "action": "stop", "confirm_name": "rt-test"},
        )
        fault_response = await client.post(
            "/api/runtimes/rt-test/faults/process/crash",
            json={"name": "rt-test", "confirm_name": "rt-test"},
        )
        serving_response = await client.post(
            "/api/agents/ag-test/serving/actions",
            json={
                "agent_id": "ag-test",
                "action": "offline",
                "confirm_agent_id": "ag-test",
            },
        )
        published_agent_id = "a" * 32
        publish_response = await client.post(
            f"/api/agents/{published_agent_id}/publish",
            json={
                "agent_id": published_agent_id,
                "agent_slug": "customer-service",
                "agent_name": "客服智能体",
                "worker_pool_id": "wp-agent-runtime",
            },
        )
        slug_response = await client.get("/api/agents/slugs/customer-service")

    assert pool_response.status_code == 200
    assert monitor.pool_updates == [
        ("wp-test", 2, 4, 5, 30, 2, 250, 1000, 2048, 8192, 25, 100, 32, 128)
    ]
    assert pod_response.status_code == 200
    assert monitor.pod_recreates == [("mbox-acceptance", "worker-a", "wp-test")]
    assert runtime_response.status_code == 200
    assert runtime_response.json()["operation_id"] == "op-runtime"
    assert platform.runtime_actions == [("rt-test", "stop")]
    assert fault_response.status_code == 200
    assert monitor.runtime_faults == [("mbox-agent-runtime", "rt-test")]
    assert serving_response.status_code == 200
    assert platform.agent_actions == [("ag-test", "offline")]
    assert publish_response.status_code == 200
    assert slug_response.status_code == 200
    assert slug_response.json()["agent_id"] == published_agent_id
    assert platform.slug_queries == ["customer-service"]
    assert publish_response.json()["serving_state"] == "Inactive"
    assert platform.published_agents == [("a" * 32, "客服智能体", "wp-agent-runtime")]


async def test_revision_traffic_update_is_forwarded() -> None:
    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        monitor=FakeMonitor(),
        platform_client=platform,
    )
    agent_id = "a" * 32
    revisions = [
        {"version": "V1", "traffic_weight": 25},
        {"version": "V2", "traffic_weight": 75},
    ]
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.put(
            f"/api/agents/{agent_id}/revisions/traffic",
            json={"agent_id": agent_id, "revisions": revisions},
        )

    assert response.status_code == 200
    assert platform.revision_traffic == [
        (
            agent_id,
            [
                dict(revision, runtime_replicas=0, zero_traffic_action="keep")
                for revision in revisions
            ],
        )
    ]


async def test_worker_pod_deletes_all_assigned_runtimes() -> None:
    class WorkerRuntimeMonitor(FakeMonitor):
        async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
            snapshot = await super().snapshot(namespace)
            snapshot.runtimes = [
                RuntimeView(
                    runtime_id="rt-worker-1",
                    agent_id="ag-test",
                    worker_pod="worker-a",
                    phase="Running",
                ),
                RuntimeView(
                    runtime_id="rt-worker-2",
                    agent_id="ag-test",
                    worker_pod="worker-a",
                    phase="Failed",
                ),
                RuntimeView(
                    runtime_id="rt-other",
                    agent_id="ag-test",
                    worker_pod="worker-b",
                    phase="Running",
                ),
            ]
            return snapshot

    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        monitor=WorkerRuntimeMonitor(),
        platform_client=platform,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            "/api/workers/pods/worker-a/runtimes/deletions",
            json={
                "worker_pod": "worker-a",
                "confirm_worker_pod": "worker-a",
                "confirm_runtime_count": 2,
            },
        )

    assert response.status_code == 200
    assert response.json()["target_ids"] == ["rt-worker-1", "rt-worker-2"]
    assert platform.runtime_actions == [
        ("rt-worker-1", "delete"),
        ("rt-worker-2", "delete"),
    ]


async def test_runtime_lifecycle_requires_platform_configuration() -> None:
    app = create_app(settings=Settings(cluster_write_enabled=True), monitor=FakeMonitor())
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            "/api/runtimes/rt-test/actions",
            json={"name": "rt-test", "action": "stop", "confirm_name": "rt-test"},
        )

    assert response.status_code == 503
    assert response.json()["detail"] == "Platform lifecycle API is not configured"


async def test_route_action_and_cluster_route_binding_use_platform_api() -> None:
    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        monitor=FakeMonitor(),
        load_tests=FakeLoadTests(),
        platform_client=platform,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        action = await client.post(
            "/api/routes/route-test/actions",
            json={
                "route_id": "route-test",
                "action": "dormant",
                "confirm_route_id": "route-test",
            },
        )
        cluster = await client.get("/api/cluster")

    assert action.status_code == 200
    assert action.json()["operation_id"] == "op-route"
    assert platform.route_actions == [("route-test", "dormant")]
    assert cluster.json()["route_bindings"][0] == {
        "route_id": "route-test",
        "runtime_id": "rt-test",
        "agent_id": "ag-test",
        "revision_id": None,
        "state": "Active",
        "binding_epoch": 2,
        "created_at": None,
        "last_seen_at": None,
        "stop_duration_ms": None,
        "dormant_duration_ms": None,
        "restart_duration_ms": None,
        "unavailable_duration_ms": None,
        "client_wait_duration_ms": None,
        "operation_id": None,
        "operation_phase": None,
    }
    assert cluster.json()["route_visibility"] == "Showing 1/1 Routes observed by this UI"


async def test_csv_export_endpoint_uses_attachment_and_bom(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    store.save_run(
        LoadTestSnapshot(
            id="run-export",
            state=RunState.COMPLETED,
            config=LoadTestRequest(
                gateway_url="http://gateway.test",
                agent_id="ag-test",
            ),
            created_at=datetime.now(timezone.utc),
            finished_at=datetime.now(timezone.utc),
        )
    )
    app = create_app(store=store)
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.get("/api/load/tests/run-export/export.csv")

    assert response.status_code == 200
    assert response.content.startswith(b"\xef\xbb\xbf")
    assert response.headers["content-disposition"] == 'attachment; filename="mboxmonitor-run-expo.csv"'


async def test_batch_runtime_deletion_preview_create_restore_and_retry(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        platform_client=platform,
        store=store,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        preview = await client.post("/api/agents/ag-test/runtimes/deletions/preview")
        created = await client.post(
            "/api/agents/ag-test/runtimes/deletions",
            json={
                "agent_id": "ag-test",
                "confirm_agent_id": "ag-test",
                "confirm_runtime_count": 2,
                "mode": "permanent",
                "release_routes": True,
                "reason": "test",
                "idempotency_key": "idem-123456",
            },
        )
        listed = await client.get("/api/runtimes/deletions/operations")
        retried = await client.post(
            "/api/agents/ag-test/runtimes/deletions:retry"
        )
        exported = await client.get("/api/runtimes/deletions/operations/op-delete/export.csv")

    assert preview.json()["active_routes"][0]["route_id"] == "route-1"
    assert created.status_code == 202
    assert listed.json()[0]["operation_id"] == "op-delete"
    assert retried.status_code == 202
    assert exported.content.startswith(b"\xef\xbb\xbf")
    assert "rt-1" not in exported.text


async def test_complete_agent_deletion_create_status_and_retry() -> None:
    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        platform_client=platform,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        created = await client.request(
            "DELETE",
            "/api/agents/ag-test",
            json={
                "agent_id": "ag-test",
                "confirm_agent_id": "ag-test",
                "release_routes": True,
                "reason": "retired",
            },
        )
        queried = await client.get(
            "/api/agents/ag-test/deletions"
        )
        retried = await client.post(
            "/api/agents/ag-test/deletions:retry"
        )

    assert created.status_code == 202
    assert created.json()["phase"] == "Pending"
    assert queried.json()["phase"] == "Complete"
    assert retried.status_code == 202
    assert platform.agent_deletion_calls == [
        (
            "ag-test",
            {
                "confirm_agent_id": "ag-test",
                "release_routes": True,
                "reason": "retired",
            },
        )
    ]


async def test_agent_offline_restore_and_progress_are_forwarded_without_policy_defaults() -> None:
    platform = FakePlatform()
    app = create_app(settings=Settings(cluster_write_enabled=True), platform_client=platform)
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        status = await client.get("/api/agents/ag-test/lifecycle")
        preview = await client.post("/api/agents/ag-test/offline/preview")
        missing_policy = await client.post(
            "/api/agents/ag-test/offline",
            json={
                "agent_id": "ag-test", "inventory_fingerprint": "inventory-one",
                "idempotency_key": "offline-123",
            },
        )
        offline = await client.post(
            "/api/agents/ag-test/offline",
            json={
                "agent_id": "ag-test", "mode": "force", "runtime_action": "keep",
                "inventory_fingerprint": "inventory-one", "idempotency_key": "offline-123",
            },
        )
        restore = await client.post(
            "/api/agents/ag-test/restore",
            json={"agent_id": "ag-test", "reason": "resume", "idempotency_key": "restore-123"},
        )
        operation = await client.get("/api/agents/ag-test/operations")

    assert status.json()["active_request_count"] is None
    assert preview.json()["runtime_count"] == 2
    assert missing_policy.status_code == 422
    assert offline.status_code == 202
    assert restore.status_code == 202
    assert operation.json()["phase"] == "Complete"
    assert platform.agent_offline_calls[0][1]["mode"] == "force"
    assert platform.agent_offline_calls[0][1]["runtime_action"] == "keep"
    assert "idempotency_key" not in platform.agent_restore_calls[0][1]


async def test_complete_agent_deletion_requires_matching_confirmation() -> None:
    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        platform_client=platform,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.request(
            "DELETE",
            "/api/agents/ag-test",
            json={
                "agent_id": "ag-test",
                "confirm_agent_id": "different",
                "release_routes": True,
                "idempotency_key": "idem-agent-delete",
            },
        )

    assert response.status_code == 422
    assert platform.agent_deletion_calls == []


async def test_platform_conflict_timeout_and_confirmation_failures_are_explicit() -> None:
    class FailingPlatform(FakePlatform):
        async def route_action(self, route_id: str, action: str) -> dict[str, str]:
            from mboxmonitor.platform import PlatformAPIError

            raise PlatformAPIError(409, "route_dormant")

        async def runtime_action(self, name: str, action: str) -> dict[str, str]:
            raise httpx.ReadTimeout("Platform did not answer")
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        platform_client=FailingPlatform(),
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        conflict = await client.post(
            "/api/routes/route-test/actions",
            json={
                "route_id": "route-test",
                "action": "wake",
                "confirm_route_id": "route-test",
            },
        )
        timeout = await client.post(
            "/api/runtimes/rt-test/actions",
            json={"name": "rt-test", "action": "stop", "confirm_name": "rt-test"},
        )
        bad_confirmation = await client.post(
            "/api/routes/route-test/actions",
            json={
                "route_id": "route-test",
                "action": "release",
                "confirm_route_id": "wrong-route",
            },
        )

    assert conflict.status_code == 409
    assert conflict.json()["detail"] == "route_dormant"
    assert timeout.status_code == 504
    assert timeout.json()["detail"] == "Platform lifecycle API timeout"
    assert bad_confirmation.status_code == 422


def test_ui_uses_dialogs_and_preserves_tree_state() -> None:
    script = (Path(__file__).parents[1] / "src" / "mboxmonitor" / "static" / "app.js").read_text(
        encoding="utf-8"
    )
    index = (Path(__file__).parents[1] / "src" / "mboxmonitor" / "static" / "index.html").read_text(
        encoding="utf-8"
    )
    styles = (Path(__file__).parents[1] / "src" / "mboxmonitor" / "static" / "styles.css").read_text(
        encoding="utf-8"
    )

    assert "window.prompt" not in script
    assert "requestResourceConfirmation" in script
    assert "details[data-tree-key]" in script
    assert "dataset.treeKey" in script
    assert "状态未知" in script
    assert "agentStartupChain" in script
    assert 'return `${label} ${resolvedAgentId}`' in script
    assert 'renderAgentIdentity(summary.querySelector(".tree-name"), agent, agentId)' in script
    assert 'id="addAgentButton"' in index
    assert 'id="addAgentVersionButton"' in index
    assert 'id="versionPublishDialog"' in index
    assert 'id="versionManagementTab"' not in index
    assert 'id="versionPublishTab"' not in index
    assert 'id="versionAgentList"' in index
    assert 'id="versionAgentSearch"' in index
    assert 'id="versionTrafficEditor"' in index
    assert 'data-page-target="traffic"' not in index
    assert 'const revisions = (cluster.agent_revisions || []).filter(' in script
    assert '$("versionAgentSearch").addEventListener("input"' in script
    assert '$("addAgentButton").addEventListener("click"' in script
    assert '$("versionPublishDialog").showModal()' in script
    assert 'selectedVersionAgentId = agent.agent_id' in script
    assert 'showPage("versions")' in script
    assert "context.textContent = runtimeAgentLabel" in script
    assert 'fullName(context, runtimeAgent, "Agent 信息")' in script
    assert (
        'context.textContent = `${runtime.worker_pool || "未关联"} · '
        '${runtime.worker_pod || "未分配"}`' in script
    )
    assert '.panel[data-page="versions"] { min-width: 0; overflow-x: hidden; }' in styles
    assert "overflow-x: clip; contain: inline-size;" in styles
    assert (
        ".version-table-wrap table { width: 100%; min-width: 0; max-width: 100%; "
        "table-layout: fixed; }" in styles
    )
    assert ".version-table-wrap th:nth-child(1) { width: 8%; }" in styles
    assert ".version-workspace {" in styles
    assert ".version-agent-item {" in styles
    assert "#agentTree { overflow: visible; overflow-x: clip; }" in styles
    assert ".action-overflow-menu.open-up" in styles
    assert "menuRect.bottom > window.innerHeight - 8" in script
    assert '#trafficRows input[type="checkbox"] { width: 14px; height: 14px;' in styles
    assert "#trafficRows .traffic-weight-input, #trafficRows select { height: 30px;" in styles
    assert "padding: 5px 10px; cursor: pointer;" in styles
    assert "padding: 4px 216px 4px 28px;" in styles
    assert ".agent-identity {" in styles
    assert "height: 12px" in styles
    assert ".agent-identity-label { top: -3px; }" in styles
    assert ".agent-identity-id { bottom: -4px" in styles
    assert "businessPathForAgent" in script
    assert "revision.business_endpoints || []" in script
    assert "postEndpoint?.runtime_path" in script
    assert "worker.cpu_usage_millicores" in script
    assert "worker.memory_usage_bytes" in script
    assert "formatWorkerCpu(worker.cpu_usage_millicores, worker.cpu_limit_millicores)" in script
    assert "formatWorkerMemory(worker.memory_usage_bytes, worker.memory_limit_bytes)" in script
    assert "worker.active_runtime_limit" in script
    assert "Runtime ${worker.runtime_count}/${worker.active_runtime_limit}" in script
    assert "worker.available_runtime_slots" in script
    assert "Kubernetes Ready：${worker.ready}" in script
    assert "worker-state-${normalizedWorkerState}" in script
    assert "worker-state-summary" in script
    assert "Agent 进程：${worker.active_processes}" in script
    assert "`重启${worker.agent_process_restarts}`" in script
    assert ".worker-state-active" in styles
    assert ".worker-state-idle" in styles
    assert ".worker-state-draining" in styles
    assert 'if (identity.includes("mock")) return "/api/stream"' in script
    assert 'id="deleteAllRunsButton"' in index
    assert 'api("/api/load/tests", { method: "DELETE" })' in script
    assert "deleteWorkerPodRuntimes" in script
    assert 'textContent = "全部删除"' in script
    assert 'runtime.phase === "Stopped" && runtimeAgentAllowsServiceOperations(runtime)' in script
    assert "redistributeSelectedTraffic" in script
    assert "Manager Runtime Specs 不包含" in script
    assert "buildRuntimeActions(runtime)" in script
    assert "formatStartTime(runtime.started_at || runtime.created_at)" in script
    assert "最近启动时间" in script
    assert "进程重启次数" in script
    assert "formatRuntimeStartup(runtime)" in script
    assert "runtime.queue_duration_ms" in script
    assert "runtime.dispatch_duration_ms" in script
    assert "runtime.agent_startup_duration_ms" in script
    assert "formatStartTime(worker.started_at || worker.created_at)" in script
    assert ".tree-worker > summary .tree-meta-block { flex: 0 0 auto" in styles
    assert "grid-template-columns: 18px 72px 155px 42px minmax(0, 1fr) auto" in styles
    assert "runtimeSourceLabel" not in script
    assert "Route created by request" not in script
    assert ".tree-runtime > .tree-state" in styles
    assert "width: 72px; min-width: 72px; max-width: 72px" in styles
    assert ".runtime-placement .runtime-startup" in styles
    assert ".agent-runtime-branch .runtime-placement" in styles
    assert "grid-template-columns: 260px 18px 48px minmax(0, 1fr)" in styles
    assert "runtime.active_requests" in script
    assert "runtime.accepting_requests" in script
    assert "grid-template-columns: 260px 18px 90px 48px minmax(0, 1fr)" in styles
    assert "runtimeUiUrl(runtime)" in script
    assert "agent?.agent_slug || runtime.agent_slug" in script
    assert "agent?.agent_slug || runtime.agent_id" not in script
    assert "if (!identifier) return null;" in script
    assert 'runtime.phase === "Running"' in script
    assert 'route_mode: "direct"' in script
    assert "runtime_ids: runtimes.map" in script
    assert "/api/load/tests/auth/check" not in script
    assert 'id="apiKey"' not in index
    assert 'textField("API Key", "", "password")' in script
    assert "不检查有效性" in script
    assert "response_preview" in script
    assert "targetRuntimeIds = selectedRuntimeIds" in script
    assert 'loadButton.textContent = "批量压测"' in script
    assert "loadRuntimeGroup(runtimes)" in script
    assert 'addEventListener("click", loadSelectedRuntimes)' not in script
    assert "selectedRuntimeIds.has(runtime.runtime_id) && runtimeHasLoadTarget(runtime)" in script
    assert "请先勾选要压测的 Runtime" in script
    assert "dataset.runtimeLoadIds" in script
    assert "poolLoadButton" not in script
    assert "workerLoadButton" not in script
    assert "routeTestSummary(route, run)" in script
    assert "routeTestResultCell(route, testSummary)" in script
    assert '<th>进度</th>' in index
    assert ".runtime-request-details" in styles
    assert "runtime.node_ip" in script
    assert "parsed.hostname = runtime.pod_ip" not in script
    assert "parsed.hostname = runtime.node_ip" not in script
    assert "context.textContent = runtimeAgentLabel" in script
    assert 'fullName(context, runtimeAgent, "Agent 信息")' in script
    assert '["节点 IP", runtime.node_ip]' in script
    assert '["Pod IP", runtime.pod_ip]' in script
    assert "runtime_ui_base_url" in script
    assert 'document.createElement("details")' in script
    assert ".runtime-detail-grid" in styles
    for state in (
        "running",
        "starting",
        "restarting",
        "pending",
        "stopping",
        "stopped",
        "failed",
        "interrupted",
        "terminating",
        "unknown",
    ):
        assert f".runtime-state-{state}" in styles
    runtime_colors = re.findall(r"--runtime-[a-z]+:\s*(#[0-9a-fA-F]{6})", styles)
    assert len(runtime_colors) == 10
    assert len(set(runtime_colors)) == 10
    assert "takeResourceActions(runtime.runtime_id)" not in script
    assert 'id="revisionRef"' in index
    assert 'id="runtimeCommand"' in index


async def test_load_test_accepts_existing_active_route_without_starting_runtime() -> None:
    class CapturingLoadTests(FakeLoadTests):
        def __init__(self) -> None:
            self.payload: LoadTestRequest | None = None

        def start(self, payload: LoadTestRequest) -> LoadTestSnapshot:
            self.payload = payload
            return LoadTestSnapshot(
                id='run-existing',
                state=RunState.RUNNING,
                config=payload,
                created_at=datetime.now(timezone.utc),
            )

    load_tests = CapturingLoadTests()
    app = create_app(
        monitor=FakeMonitor(),
        load_tests=load_tests,
        platform_client=FakePlatform(),
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        missing = await client.post(
            '/api/load/tests',
            json={'gateway_url': 'http://127.0.0.1:9080', 'agent_id': 'ag-test'},
        )
        accepted = await client.post(
            '/api/load/tests',
            json={
                'gateway_url': 'http://127.0.0.1:9080',
                'agent_id': 'ag-test',
                'route_ids': ['route-test'],
            },
        )
        assert load_tests.payload is not None
        assert load_tests.payload.route_count == 1
        created = await client.post(
            '/api/load/tests',
            json={
                'gateway_url': 'http://127.0.0.1:9080',
                'agent_id': 'ag-test',
                'route_mode': 'create',
                'route_count': 2,
            },
        )

    assert missing.status_code == 422
    assert accepted.status_code == 202
    assert created.status_code == 202
    assert load_tests.payload is not None
    assert load_tests.payload.route_mode == 'create'
    assert load_tests.payload.route_count == 2


async def test_load_test_accepts_provisioning_route_when_runtime_is_running() -> None:
    class AcceptingLoadTests(FakeLoadTests):
        def start(self, payload: LoadTestRequest) -> LoadTestSnapshot:
            return LoadTestSnapshot(
                id='run-provisioning',
                state=RunState.RUNNING,
                config=payload,
                created_at=datetime.now(timezone.utc),
            )

    class ProvisioningPlatform(FakePlatform):
        async def statistics(self, **targets: str) -> dict[str, object]:
            if 'runtime_id' in targets:
                return {
                    'record': {
                        'metadata': {'name': targets['runtime_id']},
                        'status': {'phase': 'Running'},
                    }
                }
            return {
                'record': {
                    'route_id': targets['route_id'],
                    'runtime_id': 'rt-provisioning',
                    'agent_id': 'ag-test',
                    'state': 'Provisioning',
                }
            }

    app = create_app(
        monitor=FakeMonitor(),
        load_tests=AcceptingLoadTests(),
        platform_client=ProvisioningPlatform(),
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            '/api/load/tests',
            json={
                'gateway_url': 'http://127.0.0.1:9080',
                'agent_id': 'ag-test',
                'route_ids': ['route-provisioning'],
            },
        )

    assert response.status_code == 202


async def test_load_test_rejects_provisioning_route_when_runtime_is_not_running() -> None:
    class ProvisioningPlatform(FakePlatform):
        async def statistics(self, **targets: str) -> dict[str, object]:
            if 'runtime_id' in targets:
                return {'record': {'runtime_id': targets['runtime_id'], 'phase': 'Starting'}}
            return {
                'record': {
                    'route_id': targets['route_id'],
                    'runtime_id': 'rt-provisioning',
                    'agent_id': 'ag-test',
                    'state': 'Provisioning',
                }
            }

    app = create_app(
        monitor=FakeMonitor(),
        load_tests=FakeLoadTests(),
        platform_client=ProvisioningPlatform(),
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            '/api/load/tests',
            json={
                'gateway_url': 'http://127.0.0.1:9080',
                'agent_id': 'ag-test',
                'route_ids': ['route-provisioning'],
            },
        )

    assert response.status_code == 409
    assert '尚未 Running' in response.json()['detail']


async def test_new_route_load_test_rejects_missing_manager_runtime_spec() -> None:
    class MissingSpecMonitor(FakeMonitor):
        async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
            result = await super().snapshot(namespace)
            result.runtime_specs = []
            return result

    app = create_app(monitor=MissingSpecMonitor(), load_tests=FakeLoadTests())
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            '/api/load/tests',
            json={
                'gateway_url': 'http://127.0.0.1:9080',
                'agent_id': 'ag-test',
                'route_mode': 'create',
            },
        )

    assert response.status_code == 409
    assert response.json()['detail'] == (
        'Manager Runtime Specs 在 WorkerPool wp-test 中不包含 agent-test-v1'
    )


async def test_new_route_load_test_rejects_offline_agent_before_gateway_request() -> None:
    class OfflineAgentMonitor(FakeMonitor):
        async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
            result = await super().snapshot(namespace)
            result.agents[0].serving_state = 'Offline'
            result.agents[0].runtime_state = 'Stopped'
            return result

    app = create_app(monitor=OfflineAgentMonitor(), load_tests=FakeLoadTests())
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            '/api/load/tests',
            json={
                'gateway_url': 'http://127.0.0.1:9080',
                'agent_id': 'ag-test',
                'route_mode': 'create',
            },
        )

    assert response.status_code == 409
    assert response.json()['detail'] == (
        'Agent ag-test 未 Online，当前 servingState=Offline'
    )


async def test_agent_runtime_batch_action_uses_exact_phase_and_confirmation_count() -> None:
    class RuntimeMonitor(FakeMonitor):
        async def snapshot(self, namespace: str | None = None) -> ClusterSnapshot:
            return ClusterSnapshot(
                collected_at='2026-07-16T00:00:00Z',
                namespace=namespace or 'mbox-acceptance',
                runtimes=[
                    RuntimeView(runtime_id='rt-running', agent_id='ag-test', phase='Running'),
                    RuntimeView(runtime_id='rt-stopped', agent_id='ag-test', phase='Stopped'),
                    RuntimeView(runtime_id='rt-other', agent_id='ag-other', phase='Running'),
                ],
            )

    platform = FakePlatform()
    app = create_app(
        settings=Settings(cluster_write_enabled=True),
        monitor=RuntimeMonitor(),
        platform_client=platform,
    )
    transport = httpx.ASGITransport(app=app)
    async with operator_client(transport) as client:
        response = await client.post(
            '/api/agents/ag-test/runtimes/actions',
            json={
                'agent_id': 'ag-test',
                'action': 'stop',
                'confirm_agent_id': 'ag-test',
                'confirm_runtime_count': 1,
            },
        )

    assert response.status_code == 200
    assert response.json()['target_ids'] == ['rt-running']
    assert response.json()['actor'] == 'mboxmonitor'
    assert platform.runtime_actions == [('rt-running', 'stop')]


async def test_internal_lifecycle_requires_url_and_token() -> None:
    for fields in ({"platform_lifecycle_url": "http://controller.test"},
                   {"platform_lifecycle_token": "test-secret"},
                   {"platform_lifecycle_url": "http://controller.test", "platform_lifecycle_token": "  "}):
        assert create_app(settings=Settings(**fields)).state.platform is None


async def test_internal_lifecycle_sends_token_to_controller() -> None:
    observed = []
    def handler(request):
        observed.append(request)
        return httpx.Response(200, json={"kind": "AgentRuntime"})
    app = create_app(settings=Settings(
        platform_lifecycle_url="http://controller.test:18082",
        platform_lifecycle_token="test-secret", gateway_lifecycle_url="http://gateway.test"))
    client = app.state.platform
    client._client_factory = lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler))
    await client.statistics(runtime_id="rt-test")
    assert observed[0].url.host == "controller.test"
    assert observed[0].headers["Authorization"] == "Bearer test-secret"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://ui.test") as browser:
        response = await browser.get("/api/config")
    assert "test-secret" not in response.text
    assert response.json()["lifecycle_controls_available"] is True


async def test_overview_and_operator_permissions():
    class PartialMonitor:
        async def gateway_components(self):
            raise ValueError("gateway namespace unavailable")

        async def snapshot(self, namespace):
            return ClusterSnapshot(
                collected_at=datetime.now(timezone.utc),
                namespace=namespace,
                workers=[WorkerView(name="worker-a", ready="1/1", manager_state="ready")],
            )

    app = create_app(
        settings=Settings(
            viewer_password="test-viewer",
            cluster_write_enabled=True,
            manager_admin_urls={"worker-a": "https://manager.example.test/admin/"},
        ),
        monitor=PartialMonitor(),
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://mboxmonitor.test"
    ) as browser:
        assert (await browser.get("/api/config")).status_code == 401
        viewer = ("viewer", "test-viewer")
        config = await browser.get("/api/config", auth=viewer)
        assert not config.json()["cluster_write_enabled"]
        assert (await browser.delete("/api/load/tests", auth=viewer)).status_code == 401
        gateway = await browser.get("/api/overview/gateway", auth=viewer)
        assert gateway.json()["deployment_error"]
        managers = await browser.get("/api/overview/managers?namespace=demo", auth=viewer)
        assert managers.json()["workers"][0]["manager_state"] == "ready"
        assert managers.json()["admin_urls"]["worker-a"].endswith("/admin/")

    async with operator_client(transport) as operator:
        config = await operator.get("/api/config")
        assert config.json()["cluster_write_enabled"]
        blocked = await operator.delete("/api/load/tests", headers={"Origin": "https://other.test"})
        assert blocked.status_code == 403
        blocked = await operator.post(
            "/api/load/tests", json={"gateway_url": "https://other.test", "agent_id": "ag-test"}
        )
        assert blocked.status_code == 422
        assert "MagicBox Gateway" in blocked.json()["detail"]
