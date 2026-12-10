"""MagicBox Manager configuration."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MBOX_MANAGER_",
        env_file=".env",
        extra="ignore",
    )

    host: str = "0.0.0.0"
    port: int = Field(default=8080, ge=1, le=65535)
    log_level: str = "info"
    admin_ui_enabled: bool = False
    agent_mock_enabled: bool = False
    agent_mock_id: str = Field(default="agent-mock", min_length=1, max_length=128)
    agent_mock_runtime_id: str = Field(
        default="runtime-agent-mock",
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$",
    )
    agent_mock_runtime_spec: str = Field(
        default="agent-mock-v1",
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$",
    )
    agent_mock_port: int = Field(default=8091, ge=1, le=65535)
    workspace: Path = Path(".mboxmgr")
    runtime_log_max_bytes: int = Field(default=1_048_576, ge=1024)
    runtime_log_retention: int = Field(default=20, ge=0)
    runtime_specs: Path = Path("mock/runtime-specs.json")
    max_active_runtimes: int = Field(default=32, ge=1)
    max_active_runtimes_per_agent: int = Field(default=8, ge=1)
    max_concurrent_starts: int = Field(default=4, ge=1)
    max_concurrent_deletes: int = Field(default=4, ge=1)
    agent_start_timeout_seconds: float = Field(default=10, gt=0)
    agent_control_timeout_seconds: float = Field(default=3, gt=0)
    drain_timeout_seconds: float = Field(default=30, gt=0)
    enable_fault_injection: bool = False
    agent_ui_session_ttl_seconds: int = Field(default=28_800, ge=60, le=604_800)


@lru_cache
def get_settings() -> Settings:
    return Settings()
