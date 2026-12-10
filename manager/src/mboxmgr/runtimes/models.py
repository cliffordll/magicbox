"""MagicBox Manager API and runtime state models."""

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class RuntimePhase(StrEnum):
    STARTING = "starting"
    RESTARTING = "restarting"
    RUNNING = "running"
    PAUSED = "paused"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"
    INTERRUPTED = "interrupted"


class ManagerPhase(StrEnum):
    READY = "ready"
    DRAINING = "draining"
    SHUTTING_DOWN = "shutting_down"


class ComponentStatus(BaseModel):
    pid: int | None = None
    port: int | None = None
    state: RuntimePhase
    restart_count: int = Field(default=0, ge=0)


class RuntimeStatus(BaseModel):
    cleanup_in_progress: bool = False
    runtime_id: str
    generation: int = Field(default=1, ge=1)
    agent_id: str
    runtime_spec: str
    version: str
    state: RuntimePhase
    components: dict[str, ComponentStatus]
    current_streams: int = Field(default=0, ge=0)
    started_at: datetime | None = None
    start_requested_at: datetime | None = None
    process_started_at: datetime | None = None
    running_at: datetime | None = None
    stop_requested_at: datetime | None = None
    stopped_at: datetime | None = None
    stop_duration_ms: float | None = Field(default=None, ge=0)
    restart_duration_ms: float | None = Field(default=None, ge=0)
    queue_duration_ms: float | None = Field(default=None, ge=0)
    dispatch_duration_ms: float | None = Field(default=None, ge=0)
    agent_startup_duration_ms: float | None = Field(default=None, ge=0)
    last_error: str | None = None
    capabilities: dict[str, bool] = Field(default_factory=dict)


class RuntimeSummary(BaseModel):
    agent_id: str
    runtime_id: str
    generation: int = Field(default=1, ge=1)
    runtime_spec: str
    state: RuntimePhase
    pid: int | None = None
    port: int | None = None
    restart_count: int = Field(default=0, ge=0)
    started_at: datetime | None = None
    start_requested_at: datetime | None = None
    process_started_at: datetime | None = None
    running_at: datetime | None = None
    stop_requested_at: datetime | None = None
    stopped_at: datetime | None = None
    stop_duration_ms: float | None = Field(default=None, ge=0)
    restart_duration_ms: float | None = Field(default=None, ge=0)
    queue_duration_ms: float | None = Field(default=None, ge=0)
    dispatch_duration_ms: float | None = Field(default=None, ge=0)
    agent_startup_duration_ms: float | None = Field(default=None, ge=0)
    last_error: str | None = None
    capabilities: dict[str, bool] = Field(default_factory=dict)

    @classmethod
    def from_status(cls, runtime: RuntimeStatus) -> "RuntimeSummary":
        agent = runtime.components.get("agent")
        return cls(
            agent_id=runtime.agent_id,
            runtime_id=runtime.runtime_id,
            generation=runtime.generation,
            runtime_spec=runtime.runtime_spec,
            state=runtime.state,
            pid=agent.pid if agent else None,
            port=agent.port if agent else None,
            restart_count=agent.restart_count if agent else 0,
            started_at=runtime.started_at,
            start_requested_at=runtime.start_requested_at,
            process_started_at=runtime.process_started_at,
            running_at=runtime.running_at,
            stop_requested_at=runtime.stop_requested_at,
            stopped_at=runtime.stopped_at,
            stop_duration_ms=runtime.stop_duration_ms,
            restart_duration_ms=runtime.restart_duration_ms,
            queue_duration_ms=runtime.queue_duration_ms,
            dispatch_duration_ms=runtime.dispatch_duration_ms,
            agent_startup_duration_ms=runtime.agent_startup_duration_ms,
            last_error=runtime.last_error,
            capabilities=runtime.capabilities,
        )


class AgentSummary(BaseModel):
    agent_id: str
    runtime_count: int = 0
    starting_count: int = 0
    running_count: int = 0
    restarting_count: int = 0
    paused_count: int = 0
    stopped_count: int = 0
    failed_count: int = 0
    interrupted_count: int = 0

    @classmethod
    def from_runtimes(cls, agent_id: str, runtimes: list[RuntimeStatus]) -> "AgentSummary":
        return cls(
            agent_id=agent_id,
            runtime_count=len(runtimes),
            starting_count=sum(runtime.state == RuntimePhase.STARTING for runtime in runtimes),
            running_count=sum(runtime.state == RuntimePhase.RUNNING for runtime in runtimes),
            restarting_count=sum(runtime.state == RuntimePhase.RESTARTING for runtime in runtimes),
            paused_count=sum(runtime.state == RuntimePhase.PAUSED for runtime in runtimes),
            stopped_count=sum(runtime.state == RuntimePhase.STOPPED for runtime in runtimes),
            failed_count=sum(runtime.state == RuntimePhase.FAILED for runtime in runtimes),
            interrupted_count=sum(
                runtime.state == RuntimePhase.INTERRUPTED for runtime in runtimes
            ),
        )


class AgentListResponse(BaseModel):
    items: list[AgentSummary]


class RuntimeListResponse(BaseModel):
    items: list[RuntimeSummary]


class AgentRuntimeListResponse(RuntimeListResponse):
    agent_id: str


class RuntimeLogsResponse(BaseModel):
    agent_id: str
    runtime_id: str
    state: RuntimePhase
    stdout: str = ""
    stderr: str = ""


class RuntimeDeletionResult(BaseModel):
    deleted: bool
    delete_started_at: datetime
    deleted_at: datetime
    delete_duration_ms: float = Field(ge=0)


class StartRuntimeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    runtime_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    runtime_spec: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    generation: int = Field(default=1, ge=1)
    parameters: dict[str, str] = Field(default_factory=dict, max_length=64)


class CapacityStatus(BaseModel):
    statistics_version: str = "v1"
    manager_instance_id: str
    captured_at: datetime
    manager_state: ManagerPhase
    active_runtimes: int = Field(ge=0)
    active_runtime_limit: int = Field(ge=1)
    available_runtime_slots: int = Field(ge=0)
    starts_in_progress: int = Field(ge=0)
    starts_pending: int = Field(ge=0)
    capacity_consistent: bool
    capacity_inconsistency: int = Field(ge=0)
    concurrent_start_limit: int = Field(ge=1)
    per_agent_runtime_limit: int = Field(ge=1)
    draining: bool
    shutting_down: bool
    fault_injection_enabled: bool = False
    allocatable_cpu_millicores: int | None = Field(default=None, ge=0)
    memory_limit_bytes: int | None = Field(default=None, ge=0)
    cpu_usage_millicores: float | None = Field(default=None, ge=0)
    memory_usage_bytes: int | None = Field(default=None, ge=0)
    manager_memory_bytes: int | None = Field(default=None, ge=0)
    agent_process_memory_bytes: int | None = Field(default=None, ge=0)
    agent_process_pss_bytes: int | None = Field(default=None, ge=0)
    active_processes: int = Field(default=0, ge=0)
    oom_events: int | None = Field(default=None, ge=0)
    agent_process_restarts: int = Field(default=0, ge=0)


class RuntimeFaultResult(BaseModel):
    agent_id: str
    runtime_id: str
    pid: int = Field(gt=0)
    fault: Literal["process_crash"] = "process_crash"
    triggered_at: datetime


class ManagerStatus(BaseModel):
    manager_instance_id: str
    state: ManagerPhase
    started_at: datetime
    captured_at: datetime
    capacity: CapacityStatus
    runtimes: list[RuntimeSummary]
