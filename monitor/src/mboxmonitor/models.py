from datetime import datetime
from enum import Enum
from typing import Any, Literal
from urllib.parse import unquote

from pydantic import BaseModel, Field, HttpUrl, SecretStr, field_validator, model_validator


class RunState(str, Enum):
    RUNNING = "running"
    STOPPING = "stopping"
    COMPLETED = "completed"
    STOPPED = "stopped"
    FAILED = "failed"


class VerificationState(str, Enum):
    PENDING = "pending"
    PASSED = "passed"
    FAILED = "failed"
    UNVERIFIABLE = "unverifiable"


class UIConfig(BaseModel):
    gateway_url: HttpUrl
    runtime_ui_base_url: HttpUrl
    agent_id: str
    business_path: str = "/api/stream"
    worker_namespace: str
    cluster_write_enabled: bool = False
    lifecycle_controls_available: bool = False


class WorkerPoolUpdate(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    min_replicas: int = Field(ge=0, le=10000)
    max_replicas: int = Field(ge=1, le=10000)
    max_runtimes_per_pod: int = Field(ge=1, le=10000)
    max_streams_per_pod: int = Field(ge=1, le=1000000)
    max_concurrent_starts: int = Field(default=1, ge=1, le=10000)
    manager_cpu_request_millicores: int = Field(ge=0, le=1000000)
    manager_cpu_limit_millicores: int = Field(ge=0, le=1000000)
    manager_memory_request_mebibytes: int = Field(ge=0, le=1048576)
    manager_memory_limit_mebibytes: int = Field(ge=0, le=1048576)
    nginx_cpu_request_millicores: int = Field(ge=0, le=1000000)
    nginx_cpu_limit_millicores: int = Field(ge=0, le=1000000)
    nginx_memory_request_mebibytes: int = Field(ge=0, le=1048576)
    nginx_memory_limit_mebibytes: int = Field(ge=0, le=1048576)
    confirm_name: str

    @model_validator(mode="after")
    def validate_update(self) -> "WorkerPoolUpdate":
        if self.min_replicas > self.max_replicas:
            raise ValueError("min_replicas must not exceed max_replicas")
        if (
            self.manager_cpu_limit_millicores
            and self.manager_cpu_request_millicores > self.manager_cpu_limit_millicores
        ):
            raise ValueError("manager CPU request must not exceed CPU limit")
        if (
            self.nginx_cpu_limit_millicores
            and self.nginx_cpu_request_millicores > self.nginx_cpu_limit_millicores
        ):
            raise ValueError("nginx CPU request must not exceed CPU limit")
        if (
            self.manager_memory_limit_mebibytes
            and self.manager_memory_request_mebibytes > self.manager_memory_limit_mebibytes
        ):
            raise ValueError("manager memory request must not exceed memory limit")
        if (
            self.nginx_memory_limit_mebibytes
            and self.nginx_memory_request_mebibytes > self.nginx_memory_limit_mebibytes
        ):
            raise ValueError("nginx memory request must not exceed memory limit")
        if self.confirm_name != self.name:
            raise ValueError("confirm_name must match WorkerPool name")
        return self


class WorkerPodRecreate(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    namespace: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    worker_pool: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    confirm_name: str

    @model_validator(mode="after")
    def confirm_pod_name(self) -> "WorkerPodRecreate":
        if self.confirm_name != self.name:
            raise ValueError("confirm_name must match Worker Pod name")
        return self


class ClusterMutationResult(BaseModel):
    message: str


class StorageCleanupRequest(BaseModel):
    confirm: Literal["DELETE HISTORY"]


class LifecycleOperationResult(BaseModel):
    operation_id: str
    actor: str = 'mboxmonitor'
    target_id: str
    target_state: str
    phase: str


class RouteLifecycleAction(BaseModel):
    route_id: str = Field(min_length=1, max_length=256)
    action: Literal["dormant", "wake", "release"]
    confirm_route_id: str

    @model_validator(mode="after")
    def confirm_route(self) -> "RouteLifecycleAction":
        if self.confirm_route_id != self.route_id:
            raise ValueError("confirm_route_id must match Route ID")
        return self


class RuntimeDeletionRequest(BaseModel):
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    confirm_agent_id: str
    confirm_runtime_count: int = Field(ge=0, le=100000)
    mode: Literal["permanent", "rebuild"] = "permanent"
    release_routes: bool = False
    reason: str = Field(default="", max_length=256)
    idempotency_key: str = Field(min_length=8, max_length=128)

    @model_validator(mode="after")
    def confirm_agent(self) -> "RuntimeDeletionRequest":
        if self.confirm_agent_id != self.agent_id:
            raise ValueError("confirm_agent_id must match Agent ID")
        return self


class AgentDeletionRequest(BaseModel):
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    confirm_agent_id: str
    release_routes: Literal[True] = True
    reason: str = Field(default="", max_length=256)

    @model_validator(mode="after")
    def confirm_agent(self) -> "AgentDeletionRequest":
        if self.confirm_agent_id != self.agent_id:
            raise ValueError("confirm_agent_id must match Agent ID")
        return self


class AgentOfflineRequest(BaseModel):
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    mode: Literal["graceful", "force"]
    runtime_action: Literal["keep", "stop", "delete"]
    drain_timeout_seconds: int | None = Field(default=None, ge=1, le=86400)
    timeout_action: Literal["fail", "force"] | None = None
    reason: str = Field(default="", max_length=256)
    inventory_fingerprint: str = Field(min_length=1, max_length=128)

    @model_validator(mode="after")
    def validate_graceful_policy(self) -> "AgentOfflineRequest":
        if self.mode == "graceful" and (
            self.drain_timeout_seconds is None or self.timeout_action is None
        ):
            raise ValueError("graceful mode requires drain timeout and timeout action")
        if self.mode == "force" and (
            self.drain_timeout_seconds is not None or self.timeout_action is not None
        ):
            raise ValueError("force mode must not include graceful policy")
        return self


class AgentRestoreRequest(BaseModel):
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    reason: str = Field(default="", max_length=256)


class AgentServingAction(BaseModel):
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    action: Literal["online", "offline"]
    confirm_agent_id: str

    @model_validator(mode="after")
    def confirm_agent(self) -> "AgentServingAction":
        if self.confirm_agent_id != self.agent_id:
            raise ValueError("confirm_agent_id must match Agent ID")
        return self


class AgentPublishRequest(BaseModel):
    agent_id: str = Field(pattern=r"^[a-z0-9]{32}$")
    agent_slug: str = Field(
        min_length=3,
        max_length=63,
        pattern=r"^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$",
    )
    agent_name: str = Field(min_length=1, max_length=128)
    worker_pool_id: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    version: str | None = Field(
        default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"
    )
    image: str | None = Field(default=None, min_length=1, max_length=512)
    runtime_spec: str | None = Field(
        default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"
    )
    runtime_allocation_mode: Literal["shared", "exclusive"] = "shared"
    runtime_replicas: int = Field(default=0, ge=0, le=10_000)
    parameters: dict[str, str] | None = None
    config_ref: dict[str, str] | None = None
    secret_refs: list[dict[str, str]] = Field(default_factory=list, max_length=16)

    @model_validator(mode="after")
    def validate_runtime_replicas(self) -> "AgentPublishRequest":
        if self.runtime_replicas != 0:
            raise ValueError("runtime_replicas must be configured through gray release")
        return self


class RevisionTrafficTarget(BaseModel):
    version: str = Field(
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"
    )
    traffic_weight: int = Field(ge=0, le=100)
    runtime_replicas: int = Field(default=0, ge=0, le=10_000)

    zero_traffic_action: Literal["keep", "stop", "delete"] = "keep"


class AgentRevisionTrafficUpdate(BaseModel):
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    revisions: list[RevisionTrafficTarget] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_weights(self) -> "AgentRevisionTrafficUpdate":
        versions = [target.version.lower() for target in self.revisions]
        if len(versions) != len(set(versions)):
            raise ValueError("version must be unique ignoring case")
        total = sum(target.traffic_weight for target in self.revisions)
        if total not in {0, 100}:
            raise ValueError("traffic weights must total 0 or 100")
        return self


class AgentRuntimeAction(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    action: Literal["start", "stop", "delete"]
    confirm_name: str

    @model_validator(mode="after")
    def confirm_runtime_name(self) -> "AgentRuntimeAction":
        if self.confirm_name != self.name:
            raise ValueError("confirm_name must match AgentRuntime name")
        return self


class RuntimeFaultRequest(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    confirm_name: str

    @model_validator(mode="after")
    def confirm_runtime_name(self) -> "RuntimeFaultRequest":
        if self.confirm_name != self.name:
            raise ValueError("confirm_name must match AgentRuntime name")
        return self


class AgentRuntimeBatchAction(BaseModel):
    agent_id: str = Field(pattern=r'^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$')
    action: Literal['start', 'stop']
    confirm_agent_id: str
    confirm_runtime_count: int = Field(ge=1, le=100000)

    @model_validator(mode='after')
    def confirm_agent(self) -> 'AgentRuntimeBatchAction':
        if self.confirm_agent_id != self.agent_id:
            raise ValueError('confirm_agent_id must match Agent ID')
        return self


class AgentRuntimeBatchResult(BaseModel):
    operation_id: str
    actor: str
    agent_id: str
    action: Literal['start', 'stop']
    target_ids: list[str]
    operations: list[LifecycleOperationResult]
    result: Literal['accepted', 'partial_failed']
    failures: dict[str, str] = Field(default_factory=dict)


class WorkerPodRuntimeDeletion(BaseModel):
    worker_pod: str = Field(pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    confirm_worker_pod: str
    confirm_runtime_count: int = Field(ge=1, le=100000)

    @model_validator(mode="after")
    def confirm_worker_pod_name(self) -> "WorkerPodRuntimeDeletion":
        if self.confirm_worker_pod != self.worker_pod:
            raise ValueError("confirm_worker_pod must match Worker Pod name")
        return self


class WorkerPodRuntimeDeletionResult(BaseModel):
    operation_id: str
    actor: str
    worker_pod: str
    target_ids: list[str]
    operations: list[LifecycleOperationResult]
    result: Literal["accepted", "partial_failed"]
    failures: dict[str, str] = Field(default_factory=dict)


class LoadTestRequest(BaseModel):
    gateway_url: HttpUrl
    agent_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    agent_slug: str | None = Field(
        default=None,
        min_length=3,
        max_length=63,
        pattern=r"^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$",
    )
    business_path: str = "/api/stream"
    route_mode: Literal['shared', 'create', 'existing', 'direct'] = 'existing'
    route_count: int = Field(default=3, ge=1, le=500)
    route_ids: list[str] = Field(default_factory=list, max_length=500)
    runtime_ids: list[str] = Field(default_factory=list, max_length=500)
    api_key: SecretStr | None = Field(default=None, exclude=True)
    requests_per_route: int = Field(default=2, ge=1, le=100)
    concurrency: int = Field(default=3, ge=1, le=100)
    message: str = Field(default="mboxmonitor load test", min_length=1, max_length=4000)
    request_timeout_seconds: float = Field(default=30, gt=0, le=600)
    ready_retry_limit: int = Field(default=10, ge=0, le=100)
    max_retry_after_seconds: float = Field(default=5, gt=0, le=60)
    worker_namespace: str = Field(
        default="mbox-agent-runtime",
        pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$",
    )
    duration_seconds: float | None = Field(default=None, ge=1, le=60)
    target_rps: float | None = Field(default=None, ge=0.1, le=50)
    lifecycle_scenario: bool = False
    release_after_lifecycle: bool = False
    lifecycle_timeout_seconds: float = Field(default=30, gt=0, le=300)

    @field_validator('route_ids', 'runtime_ids')
    @classmethod
    def route_ids_must_be_unique_and_nonempty(cls, values: list[str]) -> list[str]:
        normalized = [value.strip() for value in values]
        if any(not value or len(value) > 256 for value in normalized):
            raise ValueError('target IDs must contain non-empty IDs of at most 256 characters')
        if len(set(normalized)) != len(normalized):
            raise ValueError('target IDs must be unique')
        return normalized

    @field_validator("business_path")
    @classmethod
    def business_path_must_be_safe(cls, value: str) -> str:
        decoded = unquote(value.strip())
        if (
            not decoded.startswith("/")
            or decoded == "/"
            or any(character in decoded for character in "\\?#")
            or any(segment in {".", ".."} for segment in decoded.split("/"))
            or decoded == "/internal"
            or decoded.startswith("/internal/")
        ):
            raise ValueError("business_path must be a non-internal absolute Runtime path")
        return decoded

    @field_validator("gateway_url")
    @classmethod
    def gateway_must_be_http(cls, value: HttpUrl) -> HttpUrl:
        if value.scheme not in {"http", "https"}:
            raise ValueError("gateway_url must use http or https")
        return value

    @model_validator(mode="after")
    def duration_and_rate_must_be_used_together(self) -> "LoadTestRequest":
        if (self.duration_seconds is None) != (self.target_rps is None):
            raise ValueError("duration_seconds and target_rps must be set together")
        if self.lifecycle_scenario and self.requests_per_route < 2:
            raise ValueError("lifecycle_scenario requires at least 2 requests per Route")
        if self.release_after_lifecycle and not self.lifecycle_scenario:
            raise ValueError("release_after_lifecycle requires lifecycle_scenario")
        if self.route_mode == 'direct':
            if not self.runtime_ids:
                raise ValueError('direct Runtime load test requires runtime_ids')
            if self.route_ids:
                raise ValueError('direct Runtime load test cannot include route_ids')
            self.route_count = len(self.runtime_ids)
        elif self.runtime_ids:
            raise ValueError('runtime_ids are only valid in direct mode')
        elif self.route_mode == 'shared' and self.route_ids:
            raise ValueError('shared load test cannot include route_ids')
        elif self.route_ids:
            self.route_count = len(self.route_ids)
        return self


class RequestSample(BaseModel):
    sequence: int
    request_id: str
    status_code: int
    latency_ms: float
    first_byte_ms: float | None = None
    retry_after: str | None = None
    error_code: str | None = None
    response_preview: str | None = None
    response_truncated: bool = False


class RecoveryEvent(BaseModel):
    timestamp: datetime
    state: str
    detail: str
    runtime_id: str | None = None


class RouteResult(BaseModel):
    index: int
    route_id: str | None = None
    runtime_id: str | None = None
    route_create_requested_at: datetime | None = None
    first_503_at: datetime | None = None
    runtime_assigned_at: datetime | None = None
    runtime_ready_at: datetime | None = None
    requests: list[RequestSample] = Field(default_factory=list)
    ready_retries: int = 0
    recovery_state: str | None = None
    recovery_events: list[RecoveryEvent] = Field(default_factory=list)
    previous_runtime_ids: list[str] = Field(default_factory=list)
    lifecycle_state: str | None = None
    lifecycle_operation_id: str | None = None
    stop_duration_ms: float | None = None
    dormant_duration_ms: float | None = None
    restart_duration_ms: float | None = None
    unavailable_duration_ms: float | None = None
    client_wait_duration_ms: float | None = None
    waiting_for_user_start: bool = False
    released_verified: bool = False
    error: str | None = None


class RuntimeView(BaseModel):
    runtime_id: str
    allocation_mode: str | None = None
    agent_id: str | None = None
    agent_name: str | None = None
    agent_slug: str | None = None
    revision_id: str | None = None
    desired_state: str | None = None
    placement_policy: str | None = None
    phase: str | None = None
    accepting_requests: bool = False
    active_requests: int = 0
    drain_started_at: str | None = None
    worker_pod: str | None = None
    worker_pool: str | None = None
    worker_pod_uid: str | None = None
    node_name: str | None = None
    node_ip: str | None = None
    pod_ip: str | None = None
    created_at: str | None = None
    started_at: str | None = None
    startup_duration_ms: float | None = None
    process_started_at: str | None = None
    queue_duration_ms: float | None = None
    dispatch_duration_ms: float | None = None
    agent_startup_duration_ms: float | None = None
    restart_count: int = 0
    observed_generation: int = 0
    conditions: list[str] = Field(default_factory=list)
    reason: str | None = None
    message: str | None = None
    recovery_route_id: str | None = None
    recovery_binding_epoch: int | None = None
    recovery_previous_runtime_id: str | None = None
    recovery_ready: bool = False


class RouteBindingView(BaseModel):
    route_id: str
    runtime_id: str
    agent_id: str | None = None
    revision_id: str | None = None
    state: str
    binding_epoch: int = 0
    created_at: datetime | None = None
    last_seen_at: datetime | None = None
    stop_duration_ms: float | None = None
    dormant_duration_ms: float | None = None
    restart_duration_ms: float | None = None
    unavailable_duration_ms: float | None = None
    client_wait_duration_ms: float | None = None
    operation_id: str | None = None
    operation_phase: str | None = None


class AgentRevisionTargetView(BaseModel):
    revision_ref: str
    traffic_weight: int = 0
    replicas: int = 0


class AgentView(BaseModel):
    desired_replicas: int = 0
    actual_replicas: int = 0
    available_replicas: int = 0
    traffic_update: dict[str, Any] | None = None
    agent_id: str
    agent_name: str | None = None
    agent_slug: str | None = None
    serving_state: str | None = None
    runtime_state: str | None = None
    lifecycle_status: str | None = None
    current_operation_id: str | None = None
    restorable: bool = False
    runtime_allocation_mode: Literal["shared", "exclusive"] = "shared"
    worker_pool: str | None = None
    placement_policy: str | None = None
    revisions: list[AgentRevisionTargetView] = Field(default_factory=list)
    ready_replicas: int = 0
    conditions: list[str] = Field(default_factory=list)


class AgentPageItem(AgentView):
    runtime_count: int = 0
    running_runtime_count: int = 0


class BusinessEndpointView(BaseModel):
    name: str
    platform_path: str
    runtime_path: str
    methods: list[str] = Field(default_factory=list)


class AgentRevisionView(BaseModel):
    desired_replicas: int = 0
    actual_replicas: int = 0
    available_replicas: int = 0
    revision_id: str
    agent_id: str
    version: str | None = None
    runtime_spec_ref: str | None = None
    lifecycle_state: str | None = None
    zero_traffic_action: Literal["", "keep", "stop", "delete"] = ""
    image: str | None = None
    config_ref: str | None = None
    business_endpoints: list[BusinessEndpointView] = Field(default_factory=list)
    observed_generation: int = 0
    conditions: list[str] = Field(default_factory=list)


class ManagerRuntimeSpecView(BaseModel):
    name: str
    command_summary: str
    source: str
    worker_pools: list[str] = Field(default_factory=list)


class ComponentView(BaseModel):
    name: str
    role: str
    namespace: str
    desired_replicas: int = 0
    ready_replicas: int = 0
    available_replicas: int = 0
    updated_replicas: int = 0


class WorkerPoolView(BaseModel):
    name: str
    min_replicas: int = 0
    max_replicas: int = 0
    ready_pods: int = 0
    active_pods: int = 0
    idle_pods: int = 0
    max_runtimes_per_pod: int = 0
    max_streams_per_pod: int = 0
    max_concurrent_starts: int = 1
    manager_cpu_request_millicores: int = 0
    manager_cpu_limit_millicores: int = 0
    manager_memory_request_mebibytes: int = 0
    manager_memory_limit_mebibytes: int = 0
    nginx_cpu_request_millicores: int = 0
    nginx_cpu_limit_millicores: int = 0
    nginx_memory_request_mebibytes: int = 0
    nginx_memory_limit_mebibytes: int = 0
    runtime_count: int = 0
    pending_runtimes: int = 0
    configured_runtime_limit: int = 0
    measured_stable_runtime_limit: int = 0
    active_runtimes: int = 0
    available_runtime_slots: int = 0
    cpu_limit_millicores: int = 0
    memory_limit_bytes: int = 0
    manager_overhead_bytes: int = 0
    agent_cpu_p95_millicores: float | None = None
    agent_memory_p95_bytes: int | None = None
    startup_p95_ms: float | None = None
    recommended_max_runtimes_per_pod: int | None = None
    capacity_matrix: dict[str, int | None] = Field(default_factory=dict)


class WorkerView(BaseModel):
    name: str
    worker_pool: str | None = None
    worker_state: str | None = None
    uid: str | None = None
    created_at: str | None = None
    started_at: str | None = None
    startup_duration_ms: int | None = None
    phase: str | None = None
    ready: str
    pod_ip: str | None = None
    node: str | None = None
    node_ip: str | None = None
    runtime_count: int = 0
    runtime_ids: list[str] = Field(default_factory=list)
    manager_state: str | None = None
    manager_inventory_available: bool = False
    manager_runtime_ids: list[str] = Field(default_factory=list)
    active_processes: int = 0
    active_runtimes: int = 0
    active_runtime_limit: int = 0
    available_runtime_slots: int = 0
    starts_in_progress: int = 0
    starts_pending: int = 0
    cpu_usage_millicores: float = 0
    memory_usage_bytes: int = 0
    cpu_limit_millicores: int = 0
    memory_limit_bytes: int = 0
    manager_memory_limit_bytes: int = 0
    fault_injection_enabled: bool = False
    agent_process_restarts: int = 0
    containers: list["WorkerContainerView"] = Field(default_factory=list)


class WorkerContainerView(BaseModel):
    name: str
    image: str | None = None
    ready: bool = False
    restart_count: int = 0
    state: str | None = None
    requests: dict[str, str] = Field(default_factory=dict)
    limits: dict[str, str] = Field(default_factory=dict)


class NodeView(BaseModel):
    name: str
    internal_ip: str | None = None
    ready: bool = False
    schedulable: bool = True
    roles: list[str] = Field(default_factory=list)
    cpu_capacity_millicores: int = 0
    memory_capacity_bytes: int = 0
    cpu_usage_millicores: int | None = None
    memory_usage_bytes: int | None = None
    pod_count: int = 0
    worker_pod_count: int = 0
    runtime_count: int = 0
    kubelet_version: str | None = None
    conditions: list[str] = Field(default_factory=list)


class ClusterSnapshot(BaseModel):
    collected_at: datetime
    context: str | None = None
    namespace: str
    agents: list[AgentView] = Field(default_factory=list)
    agent_revisions: list[AgentRevisionView] = Field(default_factory=list)
    runtime_specs: list[ManagerRuntimeSpecView] = Field(default_factory=list)
    runtimes: list[RuntimeView] = Field(default_factory=list)
    workers: list[WorkerView] = Field(default_factory=list)
    components: list[ComponentView] = Field(default_factory=list)
    worker_pools: list[WorkerPoolView] = Field(default_factory=list)
    nodes: list[NodeView] = Field(default_factory=list)
    runtime_states: dict[str, int] = Field(default_factory=dict)
    route_bindings: list[RouteBindingView] = Field(default_factory=list)
    route_visibility: str = "known-ui-routes"
    stale: bool = False
    warning: str | None = None
    error: str | None = None


class ClusterSummary(BaseModel):
    collected_at: datetime
    context: str | None = None
    namespace: str
    agent_count: int = 0
    worker_pod_count: int = 0
    runtime_count: int = 0
    ready_runtime_count: int = 0
    agent_states: dict[str, int] = Field(default_factory=dict)
    worker_states: dict[str, int] = Field(default_factory=dict)
    runtime_states: dict[str, int] = Field(default_factory=dict)
    components: list[ComponentView] = Field(default_factory=list)
    worker_pools: list[WorkerPoolView] = Field(default_factory=list)
    nodes: list[NodeView] = Field(default_factory=list)
    stale: bool = False
    warning: str | None = None
    error: str | None = None


class AgentPage(BaseModel):
    items: list[AgentPageItem] = Field(default_factory=list)
    revisions: list[AgentRevisionView] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    page_size: int = 20
    total_pages: int = 0


class AgentDetail(BaseModel):
    agent: AgentView
    revisions: list[AgentRevisionView] = Field(default_factory=list)
    runtimes: list[RuntimeView] = Field(default_factory=list)
    route_bindings: list[RouteBindingView] = Field(default_factory=list)


class WorkerPodPage(BaseModel):
    items: list[WorkerView] = Field(default_factory=list)
    total: int = 0
    page: int = 1
    page_size: int = 20
    total_pages: int = 0


class WorkerPodRuntimePage(BaseModel):
    items: list[RuntimeView] = Field(default_factory=list)
    total: int = 0


class VerificationCheck(BaseModel):
    key: str
    name: str
    state: VerificationState
    detail: str


class LoadTestSummary(BaseModel):
    id: str
    state: RunState
    config: LoadTestRequest
    created_at: datetime
    finished_at: datetime | None = None
    duration_ms: float = 0
    throughput_rps: float = 0
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    completed_routes: int = 0
    verification_state: VerificationState = VerificationState.PENDING
    error: str | None = None


class LoadTestSnapshot(BaseModel):
    id: str
    state: RunState
    config: LoadTestRequest
    created_at: datetime
    finished_at: datetime | None = None
    duration_ms: float = 0
    throughput_rps: float = 0
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    status_counts: dict[int, int] = Field(default_factory=dict)
    unique_routes: int = 0
    observed_runtimes: int = 0
    one_to_one_violations: int = 0
    latency_p50_ms: float | None = None
    latency_p95_ms: float | None = None
    latency_p99_ms: float | None = None
    verification_state: VerificationState = VerificationState.PENDING
    checks: list[VerificationCheck] = Field(default_factory=list)
    cluster: ClusterSnapshot | None = None
    routes: list[RouteResult] = Field(default_factory=list)
    error: str | None = None
    persistence_warning: str | None = None
