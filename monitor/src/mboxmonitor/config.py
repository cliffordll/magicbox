from pathlib import Path

from pydantic import Field, HttpUrl, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MBOX_MONITOR_")

    host: str = "127.0.0.1"
    port: int = Field(default=8070, ge=1, le=65535)
    kubectl: str = "kubectl"
    kubernetes_ssh_host: str | None = None
    kubernetes_in_cluster: bool = False
    ssh: str = "ssh"
    kubernetes_context: str | None = None
    worker_namespace: str = "mbox-agent-runtime"
    platform_namespace: str = "mboxplatform-system"
    gateway_namespace: str = "mboxgateway-system"
    default_gateway_url: HttpUrl = HttpUrl("http://127.0.0.1:9080")
    runtime_ui_base_url: str = "http://127.0.0.1:9080"
    default_agent_id: str = "ag-mock-acceptance"
    default_business_path: str = "/api/stream"
    command_timeout_seconds: float = Field(default=10, gt=0, le=60)
    snapshot_cache_seconds: float = Field(default=3, ge=0, le=30)
    cluster_write_enabled: bool = False
    viewer_password: SecretStr | None = None
    operator_password: SecretStr | None = None
    prometheus_url: HttpUrl | None = None
    gateway_metrics_job: str = "mboxgw"
    manager_admin_urls: dict[str, HttpUrl] = Field(default_factory=dict)
    gateway_lifecycle_url: str | None = None
    platform_lifecycle_url: str | None = None
    platform_lifecycle_token: SecretStr | None = None
    platform_lifecycle_actor: str = "mboxmonitor"
    platform_request_timeout_seconds: float = Field(default=10, gt=0, le=60)
    database_path: Path = Path("data/mboxmonitor.db")
    retention_days: int = Field(default=30, ge=1, le=3650)
    retention_runs: int = Field(default=1000, ge=1, le=100000)
    retention_max_bytes: int = Field(default=1073741824, ge=1048576)

    @property
    def static_dir(self) -> Path:
        return Path(__file__).resolve().parent / "static"
