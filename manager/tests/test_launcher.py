import json
import sys
from pathlib import Path

import pytest

from mboxmgr.runtimes.launcher import (
    RuntimeLaunchContext,
    load_runtime_specs,
    prepare_runtime_venv,
    render_runtime_spec,
    resolve_runtime_parameters,
    runtime_config_digest,
)
from mboxmgr.runtimes.manager import RuntimeManager


def test_launch_spec_maps_runtime_context_to_custom_process(tmp_path) -> None:
    path = tmp_path / "launch.json"
    path.write_text(
        json.dumps(
            {
                "specs": {
                    "custom-v1": {
                        "command": ["custom-agent"],
                        "arguments": [
                            "serve",
                            "--listen",
                            "{runtime_port}",
                            "--instance",
                            "{runtime_id}",
                        ],
                        "environment": {
                            "MY_AGENT_ID": "{agent_id}",
                            "MY_DATA_HOME": "{runtime_dir}/data",
                        },
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("custom-v1")
    assert spec is not None

    context = RuntimeLaunchContext("agent-abc", "runtime-1", 18191, tmp_path / "runtime-1")
    command, environment = render_runtime_spec(spec, context)

    assert command == (
        "custom-agent",
        "serve",
        "--listen",
        "18191",
        "--instance",
        "runtime-1",
    )
    assert environment == {
        "MY_AGENT_ID": "agent-abc",
        "MY_DATA_HOME": f"{tmp_path / 'runtime-1'}/data",
    }
    assert context.values()["runtime_base_path"] == ("/agents/agent-abc/runtimes/runtime-1/")


def test_launch_spec_can_reuse_manager_python(tmp_path) -> None:
    path = tmp_path / "launch.json"
    path.write_text(
        '{"specs":{"mock-v1":{"command":["{python_executable}","-m","mock.server.agent_process"]}}}',
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("mock-v1")
    assert spec is not None

    command, _ = render_runtime_spec(
        spec,
        RuntimeLaunchContext("agent-abc", "runtime-1", 18191, tmp_path),
    )

    assert command[0] == sys.executable


def test_runtime_base_path_encodes_resource_ids(tmp_path) -> None:
    context = RuntimeLaunchContext("agent/a", "runtime one", 18191, tmp_path)

    assert context.values()["runtime_base_path"] == ("/agents/agent%2Fa/runtimes/runtime%20one/")


def test_launch_spec_rejects_reserved_runtime_environment(tmp_path) -> None:
    path = tmp_path / "launch.json"
    path.write_text(
        '{"specs":{"agent-v1":{"command":["agent"],"environment":{"MBOX_RUNTIME_ID":"custom"}}}}',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="cannot override MBOX_RUNTIME_ID"):
        load_runtime_specs(path)


def test_launch_spec_rejects_unknown_placeholder(tmp_path) -> None:
    path = tmp_path / "launch.json"
    path.write_text(
        '{"specs":{"agent-v1":{"command":["agent"],"arguments":["{unknown}"]}}}',
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("agent-v1")
    assert spec is not None

    with pytest.raises(ValueError, match="Unknown Runtime Spec placeholder"):
        render_runtime_spec(
            spec,
            RuntimeLaunchContext("agent-abc", "runtime-1", 18191, tmp_path),
        )


def test_configured_launch_spec_requires_command(tmp_path) -> None:
    path = tmp_path / "launch.json"
    path.write_text('{"specs":{"invalid":{"arguments":[]}}}', encoding="utf-8")

    with pytest.raises(ValueError, match="Invalid Runtime Spec registry"):
        load_runtime_specs(path)


def test_runtime_spec_digest_is_stable_for_equivalent_json(tmp_path) -> None:
    first = tmp_path / "first.json"
    second = tmp_path / "second.json"
    first.write_text(
        '{"specs":{"agent-v1":{"command":["agent"],"environment":{"B":"2","A":"1"}}}}',
        encoding="utf-8",
    )
    second.write_text(
        '{"specs":{"agent-v1":{"environment":{"A":"1","B":"2"},"command":["agent"]}}}',
        encoding="utf-8",
    )
    left = load_runtime_specs(first).resolve("agent-v1")
    right = load_runtime_specs(second).resolve("agent-v1")
    assert left is not None and right is not None
    assert left.digest == right.digest


def test_runtime_parameters_and_secret_files_are_resolved(tmp_path) -> None:
    (tmp_path / "db-password").write_text("secret-value\n", encoding="utf-8")
    path = tmp_path / "runtime-specs.json"
    path.write_text(
        json.dumps(
            {
                "specs": {
                    "real-v1": {
                        "command": ["real-agent"],
                        "parameters": {
                            "app_id": {
                                "environment": "APPID",
                                "pattern": r"[a-z0-9-]+",
                            },
                            "log_level": {
                                "environment": "APP_LOG_LEVEL",
                                "required": False,
                                "default": "info",
                            },
                        },
                        "secrets": {
                            "DB_PASSWORD": {"file": "db-password"},
                        },
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("real-v1")
    assert spec is not None

    command, environment = render_runtime_spec(
        spec,
        RuntimeLaunchContext("agent-abc", "runtime-1", 18191, tmp_path / "runtime-1"),
        {"app_id": "app-123"},
    )

    assert command == ("real-agent",)
    assert environment == {
        "APPID": "app-123",
        "APP_LOG_LEVEL": "info",
        "DB_PASSWORD": "secret-value",
    }


def test_runtime_parameters_reject_missing_unknown_and_invalid_values(tmp_path) -> None:
    path = tmp_path / "runtime-specs.json"
    path.write_text(
        json.dumps(
            {
                "specs": {
                    "real-v1": {
                        "command": ["real-agent"],
                        "parameters": {
                            "app_id": {
                                "environment": "APPID",
                                "pattern": r"app-[0-9]+",
                                "max_length": 16,
                            }
                        },
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("real-v1")
    assert spec is not None

    with pytest.raises(ValueError, match="Missing Runtime parameter: app_id"):
        resolve_runtime_parameters(spec.spec, {})
    with pytest.raises(ValueError, match="Unknown Runtime parameter: extra"):
        resolve_runtime_parameters(spec.spec, {"app_id": "app-1", "extra": "value"})
    with pytest.raises(ValueError, match="Invalid Runtime parameter: app_id"):
        resolve_runtime_parameters(spec.spec, {"app_id": "invalid"})


def test_runtime_config_digest_includes_normalized_parameters(tmp_path) -> None:
    path = tmp_path / "runtime-specs.json"
    path.write_text(
        '{"specs":{"real-v1":{"command":["real-agent"]}}}',
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("real-v1")
    assert spec is not None

    first = runtime_config_digest(spec.digest, {"b": "2", "a": "1"})
    reordered = runtime_config_digest(spec.digest, {"a": "1", "b": "2"})
    changed = runtime_config_digest(spec.digest, {"a": "different", "b": "2"})

    assert first == reordered
    assert first != changed


def test_child_environment_does_not_inherit_manager_secrets(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("MBOX_MANAGER_CONTROL_TOKEN", "manager-secret")
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT", "443")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")
    monkeypatch.setenv("UNRELATED_SECRET", "unrelated-secret")
    context = RuntimeLaunchContext("agent-abc", "runtime-1", 18191, tmp_path)

    environment = RuntimeManager._build_environment(context, {"APP_VALUE": "safe"})

    assert "MBOX_MANAGER_CONTROL_TOKEN" not in environment
    assert "UNRELATED_SECRET" not in environment
    assert "MBOX_ROUTE_ID" not in environment
    assert environment["MBOX_AGENT_ID"] == "agent-abc"
    assert environment["APP_VALUE"] == "safe"
    assert environment["KUBERNETES_SERVICE_HOST"] == "10.96.0.1"
    assert environment["KUBERNETES_SERVICE_PORT"] == "443"
    assert environment["KUBERNETES_SERVICE_PORT_HTTPS"] == "443"


def test_runtime_venv_is_created_inside_runtime_home(tmp_path) -> None:
    path = tmp_path / "runtime-specs.json"
    path.write_text(
        json.dumps(
            {
                "specs": {
                    "python-v1": {
                        "command": ["{python_executable}", "-c", "print('ready')"],
                        "venv": {
                            "enabled": True,
                            "path": ".venv",
                            "create_policy": "IfMissing",
                            "system_site_packages": True,
                        },
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("python-v1")
    assert spec is not None
    runtime_dir = tmp_path / "runtime-1"

    executable, environment = prepare_runtime_venv(spec.spec, runtime_dir)

    assert Path(executable).is_file()
    assert Path(environment["VIRTUAL_ENV"]) == runtime_dir / ".venv"
    assert str(Path(executable).parent) in environment["PATH"]


def test_runtime_venv_never_policy_requires_existing_environment(tmp_path) -> None:
    path = tmp_path / "runtime-specs.json"
    path.write_text(
        json.dumps(
            {
                "specs": {
                    "python-v1": {
                        "command": ["{python_executable}"],
                        "venv": {
                            "enabled": True,
                            "create_policy": "Never",
                        },
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    spec = load_runtime_specs(path).resolve("python-v1")
    assert spec is not None

    with pytest.raises(ValueError, match="create_policy is Never"):
        prepare_runtime_venv(spec.spec, tmp_path / "runtime-1")


def test_runtime_spec_rejects_venv_escape_and_invalid_http_path(tmp_path) -> None:
    outside = tmp_path / "outside.json"
    outside.write_text(
        json.dumps(
            {
                "specs": {
                    "invalid-v1": {
                        "command": ["agent"],
                        "venv": {"enabled": True, "path": "../outside"},
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="venv path must stay inside Runtime Home"):
        load_runtime_specs(outside)

    health = tmp_path / "health.json"
    health.write_text(
        json.dumps(
            {
                "specs": {
                    "invalid-v1": {
                        "command": ["agent"],
                        "health_check": {"path": "healthz"},
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="HTTP check path must start with"):
        load_runtime_specs(health)
