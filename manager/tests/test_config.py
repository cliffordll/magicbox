from pathlib import Path

from mboxmgr.core.config import Settings, get_settings


def test_runtime_specs_can_be_set_by_environment(monkeypatch, tmp_path) -> None:
    runtime_specs = tmp_path / "runtime-specs.json"
    monkeypatch.setenv("MBOX_MANAGER_RUNTIME_SPECS", str(runtime_specs))
    get_settings.cache_clear()
    try:
        assert get_settings().runtime_specs == runtime_specs
    finally:
        get_settings.cache_clear()


def test_manager_ui_can_be_enabled_by_environment(monkeypatch) -> None:
    monkeypatch.setenv("MBOX_MANAGER_ADMIN_UI_ENABLED", "true")
    get_settings.cache_clear()
    try:
        assert get_settings().admin_ui_enabled is True
    finally:
        get_settings.cache_clear()


def test_agent_mock_can_be_configured_by_environment(monkeypatch) -> None:
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_ENABLED", "true")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_ID", "agent-test")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_MOCK_PORT", "19091")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        assert settings.agent_mock_enabled is True
        assert settings.agent_mock_id == "agent-test"
        assert settings.agent_mock_port == 19091
    finally:
        get_settings.cache_clear()


def test_workspace_and_runtime_logs_can_be_configured_by_environment(monkeypatch, tmp_path) -> None:
    workspace = tmp_path / "workspace"
    monkeypatch.setenv("MBOX_MANAGER_WORKSPACE", str(workspace))
    monkeypatch.setenv("MBOX_MANAGER_RUNTIME_LOG_MAX_BYTES", "2048")
    monkeypatch.setenv("MBOX_MANAGER_RUNTIME_LOG_RETENTION", "7")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        assert settings.workspace == workspace
        assert settings.runtime_log_max_bytes == 2048
        assert settings.runtime_log_retention == 7
    finally:
        get_settings.cache_clear()


def test_resource_limits_can_be_configured_by_environment(monkeypatch) -> None:
    monkeypatch.setenv("MBOX_MANAGER_MAX_ACTIVE_RUNTIMES", "12")
    monkeypatch.setenv("MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT", "3")
    monkeypatch.setenv("MBOX_MANAGER_MAX_CONCURRENT_STARTS", "2")
    monkeypatch.setenv("MBOX_MANAGER_MAX_CONCURRENT_DELETES", "6")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_START_TIMEOUT_SECONDS", "7.5")
    monkeypatch.setenv("MBOX_MANAGER_AGENT_CONTROL_TIMEOUT_SECONDS", "1.5")
    monkeypatch.setenv("MBOX_MANAGER_DRAIN_TIMEOUT_SECONDS", "45")
    monkeypatch.setenv("MBOX_MANAGER_ENABLE_FAULT_INJECTION", "true")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        assert settings.max_active_runtimes == 12
        assert settings.max_active_runtimes_per_agent == 3
        assert settings.max_concurrent_starts == 2
        assert settings.max_concurrent_deletes == 6
        assert settings.agent_start_timeout_seconds == 7.5
        assert settings.agent_control_timeout_seconds == 1.5
        assert settings.drain_timeout_seconds == 45
        assert settings.enable_fault_injection is True
    finally:
        get_settings.cache_clear()


def test_all_manager_environment_variables_are_documented() -> None:
    readme = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
    for field_name in Settings.model_fields:
        variable = f"MBOX_MANAGER_{field_name.upper()}"
        assert variable in readme, f"Document {variable} in README.md"
