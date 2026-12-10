import asyncio
import json
import socket
import sqlite3
import time
from datetime import UTC, datetime
from uuid import uuid4

from fastapi.testclient import TestClient

from mboxmgr.app import create_app
from mboxmgr.core.config import get_settings
from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.models import StoredRuntime
from mboxmgr.storage.sqlite import SqliteRuntimeRepository


def available_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def create_runtime(client: TestClient, agent_id: str) -> dict:
    response = client.post(
        f"/internal/agents/{agent_id}/runtimes",
        json={
            "runtime_id": f"runtime-{uuid4().hex[:12]}",
            "runtime_spec": "agent-mock-v1",
        },
    )
    assert response.status_code in {200, 202}
    runtime = response.json()
    return wait_for_runtime(client, agent_id, runtime["runtime_id"])


def wait_for_runtime(
    client: TestClient,
    agent_id: str,
    runtime_id: str,
    *,
    expected: set[str] | None = None,
) -> dict:
    states = expected or {"running", "failed", "stopped"}
    path = f"/internal/agents/{agent_id}/runtimes/{runtime_id}"
    for _ in range(500):
        response = client.get(path)
        if response.status_code == 200 and response.json()["state"] in states:
            return response.json()
        time.sleep(0.02)
    raise AssertionError(f"Runtime {runtime_id} did not reach {sorted(states)}")


def runtime_path(runtime: dict) -> str:
    return f"/internal/agents/{runtime['agent_id']}/runtimes/{runtime['runtime_id']}"


def test_healthz_and_metrics() -> None:
    with TestClient(create_app()) as client:
        assert client.get("/internal/healthz").json() == {"status": "ok"}
        assert "mboxmgr_local_runtimes" in client.get("/internal/metrics").text
        assert "mboxmgr_runtime_records" in client.get("/internal/metrics").text
        assert "mboxmgr_runtime_active_processes" in client.get("/internal/metrics").text
        assert "mboxmgr_runtime_stopped_records" in client.get("/internal/metrics").text
        assert "mboxmgr_runtime_lifecycle_operations" in client.get("/internal/metrics").text
        assert "mboxmgr_runtime_starts_in_progress" in client.get("/internal/metrics").text
        assert "mboxmgr_runtime_start_rejected" in client.get("/internal/metrics").text
        assert "mboxmgr_capacity_ledger_inconsistency" in client.get("/internal/metrics").text
        assert "mboxmgr_manager_state" in client.get("/internal/metrics").text
        metrics = client.get("/internal/metrics").text
        assert "mboxmgr_allocatable_cpu_millicores" in metrics
        assert "mboxmgr_memory_limit_bytes" in metrics
        assert "mboxmgr_manager_memory_bytes" in metrics
        assert "mboxmgr_agent_process_memory_bytes" in metrics
        capacity = client.get("/internal/capacity").json()
        assert capacity["statistics_version"] == "v1"
        assert capacity["manager_instance_id"]
        assert capacity["captured_at"].endswith("Z")
        assert capacity["active_processes"] == 0
        assert capacity["fault_injection_enabled"] is False
        disabled_fault = client.post(
            "/internal/agents/ag-test/runtimes/rt-test/faults/process/crash"
        )
        assert disabled_fault.status_code == 403
        assert {
            key: capacity[key]
            for key in (
                "manager_state",
                "active_runtimes",
                "active_runtime_limit",
                "available_runtime_slots",
                "starts_in_progress",
                "starts_pending",
                "capacity_consistent",
                "capacity_inconsistency",
                "concurrent_start_limit",
                "per_agent_runtime_limit",
                "draining",
                "shutting_down",
            )
        } == {
            "manager_state": "ready",
            "active_runtimes": 0,
            "active_runtime_limit": 32,
            "available_runtime_slots": 32,
            "starts_in_progress": 0,
            "starts_pending": 0,
            "capacity_consistent": True,
            "capacity_inconsistency": 0,
            "concurrent_start_limit": 4,
            "per_agent_runtime_limit": 8,
            "draining": False,
            "shutting_down": False,
        }


def test_manager_status_drain_and_probe_contract() -> None:
    with TestClient(create_app()) as client:
        assert client.get("/internal/readyz").json() == {
            "status": "ready",
            "manager_state": "ready",
        }
        initial = client.get("/internal/status").json()
        assert initial["state"] == "ready"
        assert initial["capacity"]["manager_state"] == "ready"
        assert initial["runtimes"] == []
        assert initial["manager_instance_id"]
        assert "command" not in initial
        assert "environment" not in initial

        drained = client.post("/internal/drain")
        assert drained.status_code == 200
        assert drained.json()["state"] == "draining"
        assert drained.json()["capacity"]["available_runtime_slots"] == 32
        assert drained.json()["capacity"]["draining"] is True
        assert client.get("/internal/healthz").status_code == 200
        readiness = client.get("/internal/readyz")
        assert readiness.status_code == 503
        assert readiness.json() == {
            "status": "not_ready",
            "manager_state": "draining",
        }
        metrics = client.get("/internal/metrics").text
        assert 'mboxmgr_manager_state{state="ready"} 0.0' in metrics
        assert 'mboxmgr_manager_state{state="draining"} 1.0' in metrics

        rejected = client.post(
            "/internal/agents/agent-drained/runtimes",
            json={
                "runtime_id": "runtime-drained",
                "runtime_spec": "agent-mock-v1",
            },
        )
        assert rejected.status_code == 503
        assert rejected.json()["detail"] == "MagicBox Manager is draining"
        assert client.post("/internal/drain?wait=true").status_code == 200
        assert client.get("/internal/livez").status_code == 404
        assert client.get("/internal/snapshot").status_code == 404
        assert client.post("/internal/prestop").status_code == 404


def test_manager_instance_id_changes_after_process_restart() -> None:
    with TestClient(create_app()) as client:
        first = client.get("/internal/status").json()["manager_instance_id"]
    with TestClient(create_app()) as client:
        second = client.get("/internal/status").json()["manager_instance_id"]
    assert first != second


def test_drain_cancels_an_accepted_runtime_before_registration() -> None:
    app = create_app()
    with TestClient(app) as client:
        manager = app.state.runtime_manager

        async def slow_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            await asyncio.sleep(60)

        manager._start_process = slow_start
        accepted = client.post(
            "/internal/agents/agent-race/runtimes",
            json={
                "runtime_id": "runtime-race",
                "runtime_spec": "agent-mock-v1",
            },
        )
        assert accepted.status_code == 202
        assert accepted.json()["state"] == "starting"

        drained = client.post("/internal/drain")
        assert drained.status_code == 200
        runtime = wait_for_runtime(
            client,
            "agent-race",
            "runtime-race",
            expected={"stopped"},
        )
        assert runtime["state"] == "stopped"
        assert runtime["components"]["agent"]["pid"] is None
        assert client.get("/internal/capacity").json()["active_runtimes"] == 0


def test_drain_wait_timeout_keeps_existing_runtime_controllable(monkeypatch) -> None:
    monkeypatch.setenv("MBOX_MANAGER_DRAIN_TIMEOUT_SECONDS", "0.05")
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            runtime = create_runtime(client, "agent-drain-wait")
            assert runtime["state"] == "running", runtime
            response = client.post("/internal/drain?wait=true")
            assert response.status_code == 409
            assert "drain timed out with 1 active Runtime(s)" in response.json()["detail"]
            current = client.get(runtime_path(runtime)).json()
            assert current["state"] == "running"
            stopped = client.post(f"{runtime_path(runtime)}/stop")
            assert stopped.status_code == 200
            assert stopped.json()["state"] == "stopped"
            assert client.post("/internal/drain?wait=true").status_code == 200
    finally:
        get_settings.cache_clear()


def test_manager_ui_is_disabled_by_default(monkeypatch) -> None:
    monkeypatch.delenv("MBOX_MANAGER_ADMIN_UI_ENABLED", raising=False)
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            assert client.get("/admin/").status_code == 404
    finally:
        get_settings.cache_clear()


def test_manager_ui_can_be_enabled(monkeypatch) -> None:
    monkeypatch.setenv("MBOX_MANAGER_ADMIN_UI_ENABLED", "true")
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            response = client.get("/admin/")
            redirect = client.get("/admin", follow_redirects=False)
        assert response.status_code == 200
        assert "MagicBox Manager UI" in response.text
        assert 'api("/internal/runtimes")' in response.text
        assert 'api("/internal/capacity")' in response.text
        assert "renderCapacity(capacity)" in response.text
        assert 'id="drain"' in response.text
        assert 'api("/internal/drain", { method: "POST" })' in response.text
        assert 'capacity.manager_state !== "ready"' in response.text
        assert "!capacity.capacity_consistent" in response.text
        assert 'id="runtimeParameters"' in response.text
        assert 'id="runtimeGeneration"' in response.text
        assert "Runtime 参数必须是值均为字符串的 JSON 对象" in response.text
        assert "width: min(1600px, calc(100% - 32px))" in response.text
        assert ".action-cell { width: 1%; min-width: 190px; white-space: nowrap }" in response.text
        assert ".actions { display: inline-flex; flex-wrap: nowrap" in response.text
        assert "flex: 0 0 32px" in response.text
        assert "#content { overflow-x: auto }" in response.text
        assert "/runtimes" in response.text
        assert "调试对话" not in response.text
        assert 'setAttribute("aria-label", label)' in response.text
        assert "icons[icon]" in response.text
        assert "<svg" in response.text
        assert "fetch(`${runtimePath(agentId, runtimeId)}/stream`" not in response.text
        assert "new TextDecoder()" not in response.text
        assert "查看日志" in response.text
        assert "/logs?tail=200&stream=all" in response.text
        assert "body.append(row, logDetails.row)" in response.text
        assert "runtime.capabilities?.pause" in response.text
        assert "runtime.capabilities?.resume" in response.text
        assert redirect.status_code == 307
        assert redirect.headers["location"] == "/admin/"
    finally:
        get_settings.cache_clear()


def test_agent_mock_is_registered_with_a_runtime(monkeypatch) -> None:
    port = available_port()
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_ENABLED", "true")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_ID", "agent-mock-test")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_PORT", str(port))
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            agents = client.get("/internal/agents").json()["items"]
            runtimes = client.get("/internal/agents/agent-mock-test/runtimes").json()["items"]
            assert agents[0]["agent_id"] == "agent-mock-test"
            assert agents[0]["runtime_count"] == 1
            assert runtimes[0]["state"] == "running"
            assert runtimes[0]["port"] == port
    finally:
        get_settings.cache_clear()


def test_agent_mock_starts_a_new_generation_after_manager_restart(monkeypatch) -> None:
    port = available_port()
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_ENABLED", "true")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_PORT", str(port))
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            first = client.get("/internal/agents/agent-mock/runtimes/runtime-agent-mock").json()
            assert first["state"] == "running"
            assert first["generation"] == 1

        with TestClient(create_app()) as client:
            second = client.get("/internal/agents/agent-mock/runtimes/runtime-agent-mock").json()
            assert second["state"] == "running"
            assert second["generation"] == 2
    finally:
        get_settings.cache_clear()


def test_agent_collection_and_multiple_runtimes() -> None:
    with TestClient(create_app()) as client:
        first = create_runtime(client, "agent-abc")
        second = create_runtime(client, "agent-abc")
        create_runtime(client, "agent-other")

        assert first["runtime_id"] != second["runtime_id"]
        agents = client.get("/internal/agents").json()["items"]
        assert [agent["agent_id"] for agent in agents] == ["agent-abc", "agent-other"]
        assert agents[0]["runtime_count"] == 2
        assert agents[0]["running_count"] == 2

        agent = client.get("/internal/agents/agent-abc").json()
        assert agent["runtime_count"] == 2
        nested = client.get("/internal/agents/agent-abc/runtimes").json()
        assert nested["agent_id"] == "agent-abc"
        assert len(nested["items"]) == 2

        filtered = client.get("/internal/runtimes?agent_id=agent-abc").json()["items"]
        assert len(filtered) == 2
        assert all(runtime["agent_id"] == "agent-abc" for runtime in filtered)


def test_runtime_create_is_idempotent_and_rejects_identity_conflicts() -> None:
    path = "/internal/agents/agent-abc/runtimes"
    payload = {"runtime_id": "runtime-stable", "runtime_spec": "agent-mock-v1"}
    with TestClient(create_app()) as client:
        first = client.post(path, json=payload)
        repeated = client.post(path, json=payload)
        assert first.status_code == repeated.status_code == 202
        wait_for_runtime(client, "agent-abc", "runtime-stable")
        completed_repeat = client.post(path, json=payload)
        assert completed_repeat.status_code == 200
        assert first.json()["runtime_id"] == repeated.json()["runtime_id"] == "runtime-stable"
        assert len(client.get("/internal/runtimes").json()["items"]) == 1

        identity_conflict = client.post("/internal/agents/agent-other/runtimes", json=payload)
        assert identity_conflict.status_code == 409


def test_runtime_generation_rejects_rollback_and_replaces_with_higher_value() -> None:
    path = "/internal/agents/agent-generation/runtimes"
    base = {
        "runtime_id": "runtime-generation",
        "runtime_spec": "agent-mock-v1",
        "generation": 2,
    }
    with TestClient(create_app()) as client:
        created = client.post(path, json=base)
        repeated = client.post(path, json=base)
        assert created.status_code == repeated.status_code == 202
        created_payload = wait_for_runtime(
            client,
            "agent-generation",
            "runtime-generation",
        )
        assert created_payload["generation"] == 2
        old_pid = created_payload["components"]["agent"]["pid"]

        rollback = client.post(path, json={**base, "generation": 1})
        assert rollback.status_code == 409
        assert "older than current generation 2" in rollback.json()["detail"]

        replacement = client.post(path, json={**base, "generation": 3})
        assert replacement.status_code == 202
        replacement_payload = wait_for_runtime(
            client,
            "agent-generation",
            "runtime-generation",
        )
        assert replacement_payload["generation"] == 3
        assert replacement_payload["components"]["agent"]["pid"] != old_pid

        repository = client.app.state.runtime_manager._repository
        with sqlite3.connect(repository.path) as connection:
            rows = connection.execute(
                "SELECT generation, state FROM runtimes WHERE runtime_id = ? ORDER BY generation",
                ("runtime-generation",),
            ).fetchall()
        assert rows == [(2, "stopped"), (3, "running")]


def test_runtime_start_returns_immediately_and_can_be_stopped_while_starting() -> None:
    app = create_app()
    with TestClient(app) as client:
        manager = app.state.runtime_manager

        async def slow_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            await asyncio.sleep(60)

        manager._start_process = slow_start
        collection = "/internal/agents/agent-slow/runtimes"
        payload = {"runtime_id": "runtime-slow", "runtime_spec": "agent-mock-v1"}
        blocked_home = app.state.workspace.runtimes_dir / "runtime-slow"
        blocked_home.write_text("directory collision", encoding="utf-8")
        unavailable = client.post(collection, json=payload)
        assert unavailable.status_code == 503
        assert client.get("/internal/capacity").json()["available_runtime_slots"] == 32
        blocked_home.unlink()

        started_at = time.perf_counter()
        response = client.post(f"{collection}?create_only=true", json=payload)
        assert response.status_code == 202
        assert response.json()["state"] == "starting"
        assert time.perf_counter() - started_at < 1
        accepted = manager._repository.get("runtime-slow")
        assert accepted is not None
        assert accepted.state == RuntimePhase.STARTING

        duplicate = client.post(f"{collection}?create_only=true", json=payload)
        assert duplicate.status_code == 409
        stale_stop = client.post(f"{collection}/runtime-slow/stop?expected_generation=2")
        assert stale_stop.status_code == 409
        assert client.get(f"{collection}/runtime-slow").json()["state"] == "starting"

        stopped = client.post(f"{collection}/runtime-slow/stop?expected_generation=1")
        assert stopped.status_code == 200
        assert stopped.json()["state"] == "stopped"
        repeated = client.post("/internal/agents/agent-slow/runtimes/runtime-slow/stop")
        assert repeated.status_code == 200
        assert repeated.json()["state"] == "stopped"
        persisted = manager._repository.get("runtime-slow")
        assert persisted is not None
        assert persisted.state == RuntimePhase.STOPPED
        assert client.get("/internal/capacity").json()["available_runtime_slots"] == 32


def test_stopped_runtime_start_endpoint_is_idempotent() -> None:
    with TestClient(create_app()) as client:
        runtime = create_runtime(client, "agent-dormant")
        path = runtime_path(runtime)
        stopped = client.post(f"{path}/stop")
        assert stopped.status_code == 200
        assert stopped.json()["state"] == "stopped"

        collection_repeat = client.post(
            "/internal/agents/agent-dormant/runtimes",
            json={
                "runtime_id": runtime["runtime_id"],
                "runtime_spec": runtime["runtime_spec"],
                "generation": runtime["generation"],
            },
        )
        assert collection_repeat.status_code == 200
        assert collection_repeat.json()["state"] == "stopped"

        first = client.post(f"{path}/start")
        repeated = client.post(f"{path}/start")
        assert first.status_code in {200, 202}
        assert repeated.status_code in {200, 202}
        running = wait_for_runtime(client, "agent-dormant", runtime["runtime_id"])
        assert running["state"] == "running"
        assert running["runtime_id"] == runtime["runtime_id"]
        assert running["generation"] == runtime["generation"]


def test_runtime_reset_and_delete_endpoints_are_explicit_and_idempotent() -> None:
    with TestClient(create_app()) as client:
        runtime = create_runtime(client, "agent-persistent-api")
        path = runtime_path(runtime)
        assert client.post(f"{path}/reset").status_code == 409

        client.post(f"{path}/stop").raise_for_status()
        reset = client.post(f"{path}/reset")
        assert reset.status_code == 200
        assert reset.json()["state"] == "stopped"
        assert reset.json()["generation"] == runtime["generation"] + 1

        deleted = client.delete(path)
        repeated = client.delete(path)
        assert deleted.status_code == repeated.status_code == 204
        assert deleted.headers["X-Mbox-Delete-Result"] == "deleted"
        assert repeated.headers["X-Mbox-Delete-Result"] == "already-absent"
        assert deleted.headers["X-Mbox-Delete-Started-At"].endswith("Z")
        assert deleted.headers["X-Mbox-Deleted-At"].endswith("Z")
        assert float(deleted.headers["X-Mbox-Delete-Duration-Ms"]) >= 0
        assert client.get(path).status_code == 404
        assert client.post(f"{path}/start").status_code == 404


def test_runtime_on_failure_restart_is_bounded_and_persisted(
    monkeypatch,
    tmp_path,
) -> None:
    specs_path = tmp_path / "runtime-specs.json"
    specs_path.write_text(
        json.dumps(
            {
                "specs": {
                    "restartable-mock-v1": {
                        "command": [
                            "{python_executable}",
                            "-m",
                            "mock.server.agent_process",
                        ],
                        "restart_policy": "OnFailure",
                        "max_restarts": 1,
                        "restart_backoff_seconds": 0,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MBOX_MANAGER_RUNTIME_SPECS", str(specs_path))
    monkeypatch.setenv("MBOX_MANAGER_ENABLE_FAULT_INJECTION", "true")
    get_settings.cache_clear()
    try:
        app = create_app()
        with TestClient(app) as client:
            response = client.post(
                "/internal/agents/agent-restart/runtimes",
                json={
                    "runtime_id": "runtime-restart",
                    "runtime_spec": "restartable-mock-v1",
                },
            )
            assert response.status_code == 202
            running = wait_for_runtime(
                client,
                "agent-restart",
                "runtime-restart",
            )
            first_pid = running["components"]["agent"]["pid"]
            manager = app.state.runtime_manager
            assert client.get("/internal/capacity").json()["fault_injection_enabled"] is True
            injected = client.post(
                "/internal/agents/agent-restart/runtimes/runtime-restart/faults/process/crash"
            )
            assert injected.status_code == 200
            assert injected.json()["runtime_id"] == "runtime-restart"
            assert injected.json()["pid"] == first_pid
            assert injected.json()["fault"] == "process_crash"
            assert injected.json()["triggered_at"].endswith("Z")

            restarted = None
            for _ in range(200):
                current = client.get(
                    "/internal/agents/agent-restart/runtimes/runtime-restart"
                ).json()
                if (
                    current["state"] == "running"
                    and current["components"]["agent"]["pid"] != first_pid
                ):
                    restarted = current
                    break
                time.sleep(0.02)
            assert restarted is not None
            assert restarted["components"]["agent"]["restart_count"] == 1
            listed = client.get("/internal/runtimes").json()["items"]
            assert listed[0]["restart_count"] == 1
            stored = manager._repository.get("runtime-restart")
            assert stored is not None
            assert stored.restart_count == 1
            assert stored.pid == restarted["components"]["agent"]["pid"]

            manager._runtimes["runtime-restart"].agent_process.kill()
            failed = wait_for_runtime(
                client,
                "agent-restart",
                "runtime-restart",
                expected={"failed"},
            )
            assert failed["components"]["agent"]["restart_count"] == 1
            assert failed["components"]["agent"]["pid"] is None
            assert failed["components"]["agent"]["port"] is None
            assert "exited with code" in failed["last_error"]
            failed_stored = manager._repository.get("runtime-restart")
            assert failed_stored is not None
            assert failed_stored.pid is None
            assert failed_stored.port is None
    finally:
        get_settings.cache_clear()


def test_runtime_create_rejects_unknown_spec_and_missing_identity() -> None:
    path = "/internal/agents/agent-abc/runtimes"
    with TestClient(create_app()) as client:
        unknown = client.post(
            path,
            json={"runtime_id": "runtime-unknown", "runtime_spec": "missing-v1"},
        )
        assert unknown.status_code == 422
        assert unknown.json()["detail"] == "Runtime Spec not found: missing-v1"
        assert client.post(path, json={}).status_code == 422


def test_runtime_create_rejects_route_id_without_side_effects() -> None:
    app = create_app()
    runtime_id = "runtime-route-contract"
    route_value = "route-must-not-enter-manager"
    path = "/internal/agents/agent-route-contract/runtimes"
    with TestClient(app) as client:
        response = client.post(
            path,
            json={
                "runtime_id": runtime_id,
                "runtime_spec": "agent-mock-v1",
                "route_id": route_value,
            },
        )

        assert response.status_code == 422
        assert app.state.runtime_manager._repository.get(runtime_id) is None
        assert not (app.state.workspace.runtimes_dir / runtime_id).exists()
        assert route_value not in client.get("/internal/status").text
        assert route_value not in client.get("/internal/metrics").text


def test_runtime_create_validates_parameters_and_keeps_secrets_out_of_state(
    monkeypatch,
    tmp_path,
) -> None:
    secret_path = tmp_path / "db-password"
    secret_path.write_text("database-secret\n", encoding="utf-8")
    specs_path = tmp_path / "runtime-specs.json"
    specs_path.write_text(
        json.dumps(
            {
                "specs": {
                    "parameterized-mock-v1": {
                        "command": [
                            "{python_executable}",
                            "-m",
                            "mock.server.agent_process",
                        ],
                        "parameters": {
                            "app_id": {
                                "environment": "APPID",
                                "pattern": r"app-[0-9]+",
                            }
                        },
                        "secrets": {
                            "DB_PASSWORD": {"file": str(secret_path)},
                        },
                        "health_check": {
                            "path": "/internal/healthz",
                            "failure_threshold": 3,
                        },
                        "identity_check": None,
                    },
                    "unhealthy-mock-v1": {
                        "command": [
                            "{python_executable}",
                            "-m",
                            "mock.server.agent_process",
                        ],
                        "health_check": {
                            "path": "/missing-healthz",
                            "failure_threshold": 1,
                        },
                        "identity_check": None,
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MBOX_MANAGER_RUNTIME_SPECS", str(specs_path))
    get_settings.cache_clear()
    path = "/internal/agents/agent-real/runtimes"
    try:
        with TestClient(create_app()) as client:
            missing = client.post(
                path,
                json={
                    "runtime_id": "runtime-missing",
                    "runtime_spec": "parameterized-mock-v1",
                },
            )
            assert missing.status_code == 422
            assert missing.json()["detail"] == "Missing Runtime parameter: app_id"

            payload = {
                "runtime_id": "runtime-parameterized",
                "runtime_spec": "parameterized-mock-v1",
                "parameters": {"app_id": "app-123"},
            }
            created = client.post(path, json=payload)
            repeated = client.post(path, json=payload)
            assert created.status_code == repeated.status_code == 202
            created_payload = wait_for_runtime(
                client,
                "agent-real",
                "runtime-parameterized",
            )
            assert created_payload["version"] == "parameterized-mock-v1"
            assert created_payload["capabilities"] == {}

            changed = client.post(
                path,
                json={**payload, "parameters": {"app_id": "app-456"}},
            )
            assert changed.status_code == 409
            assert "launch configuration" in changed.json()["detail"]

            stored = client.app.state.runtime_manager._repository.get("runtime-parameterized")
            assert stored is not None
            assert stored.runtime_config_hash
            assert stored.runtime_config_hash != stored.runtime_spec_hash
            assert "database-secret" not in repr(stored)
            status_payload = client.get("/internal/status").text
            assert "database-secret" not in status_payload
            assert "app-123" not in status_payload

            unhealthy = client.post(
                path,
                json={
                    "runtime_id": "runtime-unhealthy",
                    "runtime_spec": "unhealthy-mock-v1",
                },
            )
            assert unhealthy.status_code == 202
            unhealthy_payload = wait_for_runtime(
                client,
                "agent-real",
                "runtime-unhealthy",
                expected={"failed"},
            )
            assert unhealthy_payload["last_error"].startswith(
                "Agent health check failed: /missing-healthz"
            )
            failed_runtime = client.app.state.runtime_manager._runtimes.get("runtime-unhealthy")
            assert failed_runtime is not None
            assert failed_runtime.status.state == RuntimePhase.FAILED
    finally:
        get_settings.cache_clear()


def test_unknown_agent_runtime_and_mismatched_identity_return_404() -> None:
    with TestClient(create_app()) as client:
        assert client.get("/internal/agents/missing").status_code == 404
        assert client.get("/internal/agents/missing/runtimes").status_code == 404
        runtime = create_runtime(client, "agent-abc")
        wrong = f"/internal/agents/agent-other/runtimes/{runtime['runtime_id']}"
        assert client.get(wrong).status_code == 404
        assert client.post(f"{wrong}/stop").status_code == 404


def test_runtime_list_is_sorted_and_includes_terminal_states() -> None:
    app = create_app()
    with TestClient(app) as client:
        running = create_runtime(client, "agent-running")
        failed = create_runtime(client, "agent-failed")
        stopped = create_runtime(client, "agent-stopped")
        assert client.post(f"{runtime_path(stopped)}/stop").status_code == 200
        failed_runtime = app.state.runtime_manager._runtimes[failed["runtime_id"]]
        assert failed_runtime.resolved_spec is not None
        failed_runtime.resolved_spec.spec.restart_policy = "Never"
        failed_runtime.agent_process.terminate()

        for _ in range(20):
            items = client.get("/internal/runtimes").json()["items"]
            states = {item["runtime_id"]: item["state"] for item in items}
            if states.get(failed["runtime_id"]) == "failed":
                break
            time.sleep(0.02)

        assert [item["agent_id"] for item in items] == [
            "agent-failed",
            "agent-running",
            "agent-stopped",
        ]
        assert states == {
            failed["runtime_id"]: "failed",
            running["runtime_id"]: "running",
            stopped["runtime_id"]: "stopped",
        }


def test_runtime_lifecycle_logs_and_data_plane_boundary() -> None:
    with TestClient(create_app()) as client:
        runtime = create_runtime(client, "agent-abc")
        path = runtime_path(runtime)
        assert runtime["state"] == "running"
        assert runtime["components"]["agent"]["port"]
        assert runtime["capabilities"] == {
            "healthz": True,
            "pause": True,
            "resume": True,
            "route_recovery": True,
        }

        logs = client.get(f"{path}/logs?tail=20&stream=stdout")
        assert f"Mock Agent agent-abc/{runtime['runtime_id']} starting" in logs.json()["stdout"]
        assert logs.json()["stderr"] == ""

        blocked_stream = client.post(f"{path}/stream", json={"message": "control-plane-block"})
        assert blocked_stream.status_code == 404
        upstream = client.get(f"{path}/upstream")
        assert upstream.status_code == 204
        assert upstream.headers["x-agent-port"] == str(runtime["components"]["agent"]["port"])
        assert client.post(f"{path}/pause").json()["state"] == "paused"
        assert client.get(f"{path}/upstream").status_code == 403
        assert client.post(f"{path}/resume").json()["state"] == "running"
        assert client.post(f"{path}/stop").json()["state"] == "stopped"
        assert client.get(f"{path}/upstream").status_code == 403
        assert client.get(f"{path}/logs").json()["state"] == "stopped"


def test_runtime_without_pause_capability_rejects_control() -> None:
    app = create_app()
    with TestClient(app) as client:
        runtime = create_runtime(client, "agent-no-pause")
        app.state.runtime_manager._runtimes[runtime["runtime_id"]].status.capabilities = {}
        response = client.post(f"{runtime_path(runtime)}/pause")
        assert response.status_code == 409
        assert response.json()["detail"] == "Runtime does not support pause"


def test_runtime_lifecycle_is_persisted() -> None:
    app = create_app()
    with TestClient(app) as client:
        runtime = create_runtime(client, "agent-persisted")
        path = runtime_path(runtime)
        database_path = app.state.workspace.database_path

        def stored_state() -> str:
            with sqlite3.connect(database_path) as connection:
                row = connection.execute(
                    "SELECT state FROM runtimes WHERE runtime_id = ?",
                    (runtime["runtime_id"],),
                ).fetchone()
                assert row is not None
                return str(row[0])

        assert stored_state() == "running"
        client.post(f"{path}/pause").raise_for_status()
        assert stored_state() == "paused"
        client.post(f"{path}/resume").raise_for_status()
        assert stored_state() == "running"
        client.post(f"{path}/stop").raise_for_status()
        assert stored_state() == "stopped"


def test_startup_marks_previous_runtime_interrupted_and_loads_history() -> None:
    workspace = get_settings().workspace.resolve()
    runtime_dir = workspace / "runtimes" / "runtime-previous"
    logs_dir = runtime_dir / "logs"
    logs_dir.mkdir(parents=True)
    (logs_dir / "stdout.log").write_text("previous output\n", encoding="utf-8")
    now = datetime.now(UTC)
    repository = SqliteRuntimeRepository(workspace / "data" / "mboxmgr.db")
    repository.initialize()
    repository.create(
        StoredRuntime(
            runtime_id="runtime-previous",
            generation=1,
            agent_id="agent-previous",
            runtime_spec="agent-mock-v1",
            runtime_spec_hash="stored-hash",
            runtime_config_hash="stored-config-hash",
            pid=1234,
            port=18191,
            state=RuntimePhase.RUNNING,
            runtime_dir=runtime_dir,
            version="test-1.0",
            restart_count=0,
            last_error=None,
            started_at=now,
            stopped_at=None,
            updated_at=now,
            capabilities={},
        )
    )
    repository.close()

    path = "/internal/agents/agent-previous/runtimes/runtime-previous"
    with TestClient(create_app()) as client:
        status = client.get(path)
        assert status.status_code == 200
        assert status.json()["state"] == "interrupted"
        assert status.json()["components"]["agent"]["pid"] is None
        assert status.json()["components"]["agent"]["port"] is None
        assert "upper control-plane" in status.json()["last_error"]
        assert client.get(f"{path}/logs").json()["stdout"] == "previous output"
        stopped = client.post(f"{path}/stop")
        assert stopped.status_code == 200
        assert stopped.json()["state"] == "stopped"
        agent = client.get("/internal/agents/agent-previous").json()
        assert agent["stopped_count"] == 1

    repository = SqliteRuntimeRepository(workspace / "data" / "mboxmgr.db")
    repository.initialize()
    stored = repository.get("runtime-previous")
    assert stored is not None
    assert stored.state == RuntimePhase.STOPPED
    assert stored.pid is None
    assert stored.port is None
    assert "upper control-plane" in (stored.last_error or "")
    repository.close()


def test_runtime_logs_validate_query() -> None:
    with TestClient(create_app()) as client:
        runtime = create_runtime(client, "agent-abc")
        path = f"{runtime_path(runtime)}/logs"
        assert client.get(f"{path}?tail=0").status_code == 422
        assert client.get(f"{path}?stream=invalid").status_code == 422


def test_runtime_limits_return_429_and_stopped_runtime_releases_capacity(monkeypatch) -> None:
    monkeypatch.setenv("MBOX_MANAGER_MAX_ACTIVE_RUNTIMES", "2")
    monkeypatch.setenv("MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT", "1")
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            first = create_runtime(client, "agent-a")
            assert client.get("/internal/capacity").json()["available_runtime_slots"] == 1
            same_agent = client.post(
                "/internal/agents/agent-a/runtimes",
                json={"runtime_id": "runtime-same", "runtime_spec": "agent-mock-v1"},
            )
            assert same_agent.status_code == 429
            second = create_runtime(client, "agent-b")
            pod_full = client.post(
                "/internal/agents/agent-c/runtimes",
                json={"runtime_id": "runtime-full", "runtime_spec": "agent-mock-v1"},
            )
            assert pod_full.status_code == 429
            client.post(f"{runtime_path(first)}/stop").raise_for_status()
            repeated = client.post(f"{runtime_path(first)}/stop")
            assert repeated.status_code == 200
            assert repeated.json()["state"] == "stopped"
            replacement = create_runtime(client, "agent-c")
            assert replacement["state"] == "running"
            client.post(f"{runtime_path(second)}/stop").raise_for_status()
    finally:
        get_settings.cache_clear()


def test_api_reserves_five_starts_and_rejects_sixth_without_side_effects(
    monkeypatch,
) -> None:
    monkeypatch.setenv("MBOX_MANAGER_MAX_ACTIVE_RUNTIMES", "5")
    monkeypatch.setenv("MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT", "5")
    get_settings.cache_clear()
    app = create_app()
    try:
        with TestClient(app) as client:
            manager = app.state.runtime_manager

            async def slow_start(
                agent_id,
                runtime_id,
                generation,
                runtime_spec,
                runtime_config_hash,
                runtime_parameters,
                port,
            ):
                await asyncio.sleep(60)

            manager._start_process = slow_start
            path = "/internal/agents/agent-capacity/runtimes"
            runtime_ids = [f"runtime-capacity-{index}" for index in range(5)]
            responses = [
                client.post(
                    path,
                    json={
                        "runtime_id": runtime_id,
                        "runtime_spec": "agent-mock-v1",
                    },
                )
                for runtime_id in runtime_ids
            ]
            assert [response.status_code for response in responses] == [202] * 5

            rejected_id = "runtime-capacity-rejected"
            rejected = client.post(
                path,
                json={
                    "runtime_id": rejected_id,
                    "runtime_spec": "agent-mock-v1",
                },
            )
            assert rejected.status_code == 429
            capacity = client.get("/internal/capacity").json()
            assert capacity["active_runtime_limit"] == 5
            assert capacity["per_agent_runtime_limit"] == 5
            assert capacity["active_runtimes"] == 0
            assert capacity["starts_in_progress"] + capacity["starts_pending"] == 5
            assert capacity["available_runtime_slots"] == 0
            assert manager._repository.get(rejected_id) is None
            assert not (app.state.workspace.runtimes_dir / rejected_id).exists()
            assert rejected_id not in manager._background_starts
            assert rejected_id not in manager._runtime_start_reservations

            for runtime_id in runtime_ids:
                stopped = client.post(f"/internal/agents/agent-capacity/runtimes/{runtime_id}/stop")
                assert stopped.status_code == 200
                assert stopped.json()["state"] == "stopped"
            released = client.get("/internal/capacity").json()
            assert released["active_runtimes"] == 0
            assert released["starts_in_progress"] == 0
            assert released["starts_pending"] == 0
            assert released["available_runtime_slots"] == 5
    finally:
        get_settings.cache_clear()


def test_control_timeout_returns_504_and_keeps_original_state() -> None:
    app = create_app()
    with TestClient(app) as client:
        runtime = create_runtime(client, "agent-timeout")
        manager = app.state.runtime_manager
        manager._agent_control_timeout = 0.01

        def slow_control(port, action, timeout):
            time.sleep(0.1)

        manager._post_control = slow_control
        response = client.post(f"{runtime_path(runtime)}/pause")
        assert response.status_code == 504
        assert client.get(runtime_path(runtime)).json()["state"] == "running"
