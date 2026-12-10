import pytest

from mmctl import cli, client


def test_command_group_and_action_are_required() -> None:
    with pytest.raises(SystemExit) as root_error:
        cli.main([])
    with pytest.raises(SystemExit) as group_error:
        cli.main(["runtime"])
    assert root_error.value.code == 2
    assert group_error.value.code == 2


def test_health_prints_human_readable_table(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(
        client,
        "request",
        lambda method, path, base_url, timeout: '{"status":"ok"}',
    )
    assert cli.main(["health"]) == 0
    output = capsys.readouterr().out
    assert "KEY" in output
    assert "status" in output
    assert "ok" in output


def test_json_option_precedes_command_group(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(
        client,
        "request",
        lambda method, path, base_url, timeout: '{"status":"ok"}',
    )
    assert cli.main(["--json", "health"]) == 0
    assert capsys.readouterr().out == '{\n  "status": "ok"\n}\n'


def test_capacity_requests_status_and_prints_capacity_table(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    call = None

    def fake_request(method, path, base_url, timeout, payload=None):
        nonlocal call
        call = (method, path, base_url, timeout)
        return (
            '{"manager_state":"ready","active_runtimes":12,"active_runtime_limit":32,'
            '"available_runtime_slots":17,"starts_in_progress":2,"starts_pending":1,'
            '"capacity_consistent":true,"capacity_inconsistency":0,'
            '"concurrent_start_limit":4,"per_agent_runtime_limit":8,'
            '"draining":false,"shutting_down":false}'
        )

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["capacity"]) == 0
    assert call == ("GET", "/internal/capacity", "http://127.0.0.1:8080", 5.0)
    output = capsys.readouterr().out
    assert "STATE" in output
    assert "ready" in output
    assert "AVAILABLE" in output
    assert "START LIMIT" in output
    assert "LEDGER" in output
    assert "17" in output


@pytest.mark.parametrize(
    ("argv", "method", "path", "timeout"),
    [
        (["status"], "GET", "/internal/status", 5.0),
        (["drain"], "POST", "/internal/drain", 5.0),
        (["drain", "--wait"], "POST", "/internal/drain?wait=true", 35.0),
    ],
)
def test_manager_status_and_drain_commands(
    argv: list[str],
    method: str,
    path: str,
    timeout: float,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    call = None

    def fake_request(request_method, request_path, base_url, request_timeout):
        nonlocal call
        call = (request_method, request_path, base_url, request_timeout)
        return (
            '{"manager_instance_id":"manager-1","state":"ready",'
            '"started_at":"2026-07-13T00:00:00Z",'
            '"captured_at":"2026-07-13T00:00:01Z",'
            '"capacity":{"active_runtimes":0,"available_runtime_slots":32},'
            '"runtimes":[]}'
        )

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(argv) == 0
    assert call == (method, path, "http://127.0.0.1:8080", timeout)
    output = capsys.readouterr().out
    assert "MANAGER ID" in output
    assert "manager-1" in output
    assert "No Runtimes." in output


def test_ready_requests_readiness_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    call = None

    def fake_request(method, path, base_url, timeout):
        nonlocal call
        call = (method, path, base_url, timeout)
        return '{"status":"ready","manager_state":"ready"}'

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["ready"]) == 0
    assert call == ("GET", "/internal/readyz", "http://127.0.0.1:8080", 5.0)


def test_agent_list_requests_collection_and_prints_agent_table(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    call = None

    def fake_request(method, path, base_url, timeout):
        nonlocal call
        call = (method, path, base_url, timeout)
        return (
            '{"items":[{"agent_id":"agent-abc","runtime_count":2,'
            '"running_count":1,"paused_count":0,"stopped_count":1,"failed_count":0,'
            '"interrupted_count":0}]}'
        )

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["agent", "list"]) == 0
    assert call == ("GET", "/internal/agents", "http://127.0.0.1:8080", 5.0)
    output = capsys.readouterr().out
    assert "AGENT ID" in output
    assert "RUNTIMES" in output
    assert "INTERRUPTED" in output
    assert "agent-abc" in output


def test_agent_runtimes_escapes_agent_id(monkeypatch: pytest.MonkeyPatch) -> None:
    call = None

    def fake_request(method, path, base_url, timeout):
        nonlocal call
        call = (method, path, base_url, timeout)
        return '{"agent_id":"agent/a","items":[]}'

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["agent", "runtimes", "agent/a"]) == 0
    assert call[1] == "/internal/agents/agent%2Fa/runtimes"


def test_runtime_list_supports_agent_filter(monkeypatch: pytest.MonkeyPatch) -> None:
    call = None

    def fake_request(method, path, base_url, timeout):
        nonlocal call
        call = (method, path, base_url, timeout)
        return '{"items":[]}'

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["runtime", "list", "--agent-id", "agent/a"]) == 0
    assert call[1] == "/internal/runtimes?agent_id=agent%2Fa"


def test_runtime_start_posts_to_agent_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    call = None

    def fake_request(method, path, base_url, timeout, payload=None):
        nonlocal call
        call = (method, path, base_url, timeout, payload)
        return '{"agent_id":"agent-abc","runtime_id":"runtime-1","state":"running"}'

    monkeypatch.setattr(client, "request", fake_request)
    assert (
        cli.main(
            [
                "runtime",
                "start",
                "agent-abc",
                "--runtime-id",
                "runtime-1",
                "--runtime-spec",
                "agent-mock-v1",
                "--param",
                "app_id=app-123",
            ]
        )
        == 0
    )
    assert call[0:2] == ("POST", "/internal/agents/agent-abc/runtimes")
    assert call[4] == {
        "runtime_id": "runtime-1",
        "runtime_spec": "agent-mock-v1",
        "generation": 1,
        "parameters": {"app_id": "app-123"},
    }


def test_runtime_status_escapes_both_ids(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    call = None

    def fake_request(method, path, base_url, timeout):
        nonlocal call
        call = (method, path, base_url, timeout)
        return (
            '{"agent_id":"agent/a","runtime_id":"runtime/1","state":"running",'
            '"capabilities":{"resume":false,"pause":true,"healthz":true}}'
        )

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["runtime", "status", "agent/a", "runtime/1"]) == 0
    assert call[0:2] == (
        "GET",
        "/internal/agents/agent%2Fa/runtimes/runtime%2F1",
    )
    output = capsys.readouterr().out
    assert "CAPABILITIES" in output
    assert "healthz,pause" in output


@pytest.mark.parametrize(
    ("command", "method", "suffix"),
    [
        ("wake", "POST", "/start"),
        ("reset", "POST", "/reset"),
        ("delete", "DELETE", ""),
    ],
)
def test_runtime_persistent_lifecycle_commands(
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    method: str,
    suffix: str,
) -> None:
    call = None

    def fake_request(request_method, path, base_url, timeout):
        nonlocal call
        call = (request_method, path, base_url, timeout)
        return ""

    monkeypatch.setattr(client, "request", fake_request)
    assert cli.main(["runtime", command, "agent/a", "runtime/1"]) == 0
    assert call[0:2] == (
        method,
        f"/internal/agents/agent%2Fa/runtimes/runtime%2F1{suffix}",
    )


def test_runtime_logs_builds_nested_query(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    call = None

    def fake_request(method, path, base_url, timeout):
        nonlocal call
        call = (method, path, base_url, timeout)
        return '{"stdout":"ready","stderr":"warning"}'

    monkeypatch.setattr(client, "request", fake_request)
    assert (
        cli.main(["runtime", "logs", "agent-abc", "runtime-1", "--tail", "25", "--stream", "all"])
        == 0
    )
    assert call[1] == "/internal/agents/agent-abc/runtimes/runtime-1/logs?tail=25&stream=all"
    assert "==> stdout <==\nready" in capsys.readouterr().out


def test_runtime_logs_rejects_invalid_tail() -> None:
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["runtime", "logs", "agent-abc", "runtime-1", "--tail", "0"])
    assert exc_info.value.code == 2


def test_connection_error_has_nonzero_exit_code(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_request(method, path, base_url, timeout):
        raise client.CLIError("connection failed")

    monkeypatch.setattr(client, "request", fail_request)
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["health"])
    assert exc_info.value.code == 1
    assert "connection failed" in capsys.readouterr().err
