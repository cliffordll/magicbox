import importlib
import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient

from mock.server.agent_process import app as agent_app
from mock.server.route_state import RouteStateStore

agent_process = importlib.import_module("mock.server.agent_process")


def test_agent_process_health_status_and_stream() -> None:
    with TestClient(agent_app) as client:
        assert client.get("/healthz").json()["process"] == "agent"
        status = client.get("/status").json()
        assert status["state"] == "running"
        assert status["runtime_id"] == "runtime-standalone"
        response = client.post("/stream", json={"message": "你好"})
        assert response.headers["X-Mbox-Test-Runtime-ID"] == "runtime-standalone"
        assert client.post("/api/stream", json={"message": "api"}).status_code == 200
        internal_status = client.get("/internal/status").json()
        assert internal_status["capabilities"] == {
            "healthz": True,
            "pause": True,
            "resume": True,
            "route_recovery": True,
        }
        assert client.get("/internal/healthz").status_code == 200
    assert response.status_code == 200
    assert "你好" in response.text
    assert "Agent Process" in response.text


def test_agent_process_pause_and_resume() -> None:
    with TestClient(agent_app) as client:
        assert client.post("/pause").json()["state"] == "paused"
        assert client.post("/stream", json={"message": "hello"}).status_code == 409
        assert client.post("/resume").json()["state"] == "running"


def test_route_state_survives_replacement_and_fences_old_epoch(
    monkeypatch,
    tmp_path,
) -> None:
    state_path = tmp_path / "external" / "route-state.sqlite3"
    monkeypatch.setattr(agent_process, "ROUTE_STATE", RouteStateStore(state_path))
    epoch_one = {
        "X-Mbox-Route-ID": "route-a",
        "X-Mbox-Binding-Epoch": "1",
        "X-Mbox-Request-ID": "request-1",
    }

    with TestClient(agent_app) as runtime_one:
        recovered = runtime_one.post(
            "/internal/recover",
            json={"route_id": "route-a", "binding_epoch": 1},
        )
        assert recovered.status_code == 200
        assert recovered.json()["message_count"] == 0

        with runtime_one.stream(
            "POST",
            "/api/stream",
            headers=epoch_one,
            json={"message": "记住这个状态"},
        ) as interrupted:
            assert interrupted.status_code == 200
            assert interrupted.headers["X-Mbox-State-Version"] == "1"

    monkeypatch.setattr(agent_process, "ROUTE_STATE", RouteStateStore(state_path))
    with TestClient(agent_app) as runtime_two:
        recovered = runtime_two.post(
            "/api/_mbox/recover",
            json={"route_id": "route-a", "binding_epoch": 2},
        )
        assert recovered.status_code == 200
        assert recovered.json() == {
            "route_id": "route-a",
            "binding_epoch": 2,
            "state_version": 1,
            "message_count": 1,
            "recovered": True,
        }

        replay = runtime_two.post(
            "/api/stream",
            headers={**epoch_one, "X-Mbox-Binding-Epoch": "2"},
            json={"message": "记住这个状态"},
        )
        assert replay.status_code == 200
        assert replay.headers["X-Mbox-Request-Replayed"] == "true"
        assert replay.headers["X-Mbox-State-Version"] == "1"

        stale = runtime_two.post(
            "/api/stream",
            headers={
                **epoch_one,
                "X-Mbox-Request-ID": "request-from-old-runtime",
            },
            json={"message": "旧实例写入"},
        )
        assert stale.status_code == 409
        assert stale.json()["detail"] == {
            "error": "stale_binding_epoch",
            "current_epoch": 2,
        }

        current = runtime_two.post(
            "/api/stream",
            headers={
                **epoch_one,
                "X-Mbox-Binding-Epoch": "2",
                "X-Mbox-Request-ID": "request-2",
            },
            json={"message": "恢复后的消息"},
        )
        assert current.status_code == 200
        assert current.headers["X-Mbox-State-Version"] == "2"
        assert "第 2 条消息" in current.text


def test_route_request_id_conflict_and_recovery_fail_closed(monkeypatch, tmp_path) -> None:
    state_path = tmp_path / "route-state.sqlite3"
    monkeypatch.setattr(agent_process, "ROUTE_STATE", RouteStateStore(state_path))
    headers = {
        "X-Mbox-Route-ID": "route-b",
        "X-Mbox-Binding-Epoch": "1",
        "X-Mbox-Request-ID": "same-request",
    }

    with TestClient(agent_app) as client:
        missing = client.post(
            "/internal/recover",
            json={"route_id": "missing-route", "binding_epoch": 2},
        )
        assert missing.status_code == 409
        assert missing.json()["detail"]["error"] == "route_state_missing"

        assert (
            client.post(
                "/internal/recover",
                json={"route_id": "route-b", "binding_epoch": 1},
            ).status_code
            == 200
        )
        assert (
            client.post(
                "/api/stream",
                headers=headers,
                json={"message": "first"},
            ).status_code
            == 200
        )
        conflict = client.post(
            "/api/stream",
            headers=headers,
            json={"message": "different"},
        )
        assert conflict.status_code == 409
        assert conflict.json()["detail"]["error"] == "request_id_conflict"

        incomplete = client.post(
            "/api/stream",
            headers={"X-Mbox-Route-ID": "route-b"},
            json={"message": "missing headers"},
        )
        assert incomplete.status_code == 400
        assert incomplete.json()["detail"]["error"] == "route_context_incomplete"

        invalid_epoch = client.post(
            "/api/stream",
            headers={**headers, "X-Mbox-Binding-Epoch": "0"},
            json={"message": "invalid epoch"},
        )
        assert invalid_epoch.status_code == 400
        assert invalid_epoch.json()["detail"]["error"] == "route_context_invalid"

    with sqlite3.connect(state_path) as connection:
        connection.execute(
            "UPDATE route_state SET messages_json = ? WHERE route_id = ?",
            ("not-json", "route-b"),
        )
        connection.commit()

    with TestClient(agent_app) as replacement:
        unavailable = replacement.post(
            "/internal/recover",
            json={"route_id": "route-b", "binding_epoch": 2},
        )
        assert unavailable.status_code == 503
        assert unavailable.json()["detail"]["error"] == "state_store_unavailable"


def test_shared_ui_exposes_only_runtime_data_plane_and_contains_chat_client() -> None:
    project_directory = Path(__file__).parents[2]
    ui_directory = project_directory / "mock" / "web"
    nginx_directory = project_directory / "nginx"
    nginx_config = (nginx_directory / "nginx.conf.template").read_text(encoding="utf-8")
    container_script = (project_directory / "scripts" / "start-nginx-container.sh").read_text(
        encoding="utf-8"
    )
    local_script = (project_directory / "scripts" / "start-nginx-local.py").read_text(
        encoding="utf-8"
    )
    html = (ui_directory / "index.html").read_text(encoding="utf-8")

    assert "proxy_pass ${MBOX_MANAGER_UPSTREAM}" in nginx_config
    assert "auth_request /_mboxmgr_request_context" in nginx_config
    assert "auth_request_set $agent_port $upstream_http_x_agent_port" in nginx_config
    assert "proxy_pass http://127.0.0.1:$agent_port" in nginx_config
    assert "(?<runtime_api>/.*)" in nginx_config
    assert "runtimes/[^/]+/internal(?:/.*)?$" in nginx_config
    assert "proxy_set_header Upgrade $http_upgrade" in nginx_config
    assert "proxy_pass ${MBOX_MANAGER_UPSTREAM}/internal/agent-ui/request-context" in nginx_config
    assert "proxy_method GET" in nginx_config
    assert "location ^~ /internal/" in nginx_config
    assert "location /internal/" not in nginx_config
    assert "rewrite ^ /stream" not in nginx_config
    assert "location ~ ^/agents/(?<ui_agent_id>" in nginx_config
    assert "location = /index.html" in nginx_config
    assert "proxy_buffering off" in nginx_config
    assert "$http_referer" not in nginx_config
    assert "rewrite ^/agents/[^/]+/runtimes/[^/]+(/.*)$ $1 break" in nginx_config
    assert "${MBOX_MANAGER_IDAM_UPSTREAM}" in nginx_config
    assert "client_max_body_size ${MBOX_MANAGER_CLIENT_MAX_BODY_SIZE};" in nginx_config
    assert "resolver ${MBOX_MANAGER_DNS_RESOLVER} valid=10s ipv6=off;" in nginx_config
    assert "MBOX_MANAGER_DNS_RESOLVER" in container_script
    assert "MBOX_MANAGER_CLIENT_MAX_BODY_SIZE" in container_script
    assert 'setting("CLIENT_MAX_BODY_SIZE", "3072m")' in local_script
    assert "${MBOX_MANAGER_NGINX_LISTEN}" in nginx_config
    assert "${MBOX_MANAGER_WORKSPACE}/nginx/logs/access.log" in nginx_config
    assert "${MBOX_MANAGER_WORKSPACE}/nginx/temp/proxy_temp" in nginx_config
    assert "${MBOX_MANAGER_WORKSPACE}/nginx/nginx.pid" in nginx_config
    assert "${workspace}/nginx" in container_script
    assert "nginx.conf" in container_script
    assert "/internal/agents/" not in html
    assert "/agents/{agent_id}/runtimes/{runtime_id}/" in html
    assert "/api/${action}" in html
    assert "runtimeCapabilities" not in html
    assert 'id="pause"' not in html
    assert 'id="connect"' not in html
    assert "生命周期控制请使用 8080 管理面" in html
    assert "window.location.pathname" in html
    assert "encodeURIComponent(agentId)" in html
    assert "encodeURIComponent(runtimeId)" in html
    assert 'request("started"' not in html
    assert 'id="mode"' not in html
    assert 'id="runtimeIds"' not in html
    assert 'id="refresh"' not in html
    assert "/runtimes/" in html
    assert " · direct" not in html
    assert (nginx_directory / "Dockerfile").is_file()
    assert (nginx_directory / "nginx.conf.template").is_file()
    assert not (nginx_directory / "default.conf.template").exists()
    assert not (nginx_directory / "nginx.local.conf.template").exists()
    assert not (nginx_directory / "nginx.local.conf").exists()
    assert (project_directory / "scripts" / "start-nginx-container.sh").is_file()
