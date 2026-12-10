from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from mboxmgr.core.metrics import (
    CAPACITY_LEDGER_INCONSISTENCY,
    LOCAL_RUNTIMES,
    RUNTIME_ACTIVE_PROCESSES,
    RUNTIME_LIFECYCLE_OPERATIONS,
    RUNTIME_RECORDS,
    RUNTIME_START_REJECTED,
    RUNTIME_STARTS_IN_PROGRESS,
    RUNTIME_STOPPED_RECORDS,
    set_manager_state,
    set_resource_metrics,
)
from mboxmgr.core.resources import ResourceSampler
from mboxmgr.runtimes.launcher import (
    RUNTIME_ENVIRONMENT,
    ResolvedRuntimeSpec,
    RuntimeLaunchContext,
    load_runtime_specs,
    prepare_runtime_venv,
    render_runtime_spec,
    resolve_runtime_parameters,
    runtime_config_digest,
)
from mboxmgr.runtimes.logs import RuntimeLogCapture
from mboxmgr.runtimes.models import (
    CapacityStatus,
    ComponentStatus,
    ManagerPhase,
    ManagerStatus,
    RuntimeDeletionResult,
    RuntimeFaultResult,
    RuntimeLogsResponse,
    RuntimePhase,
    RuntimeStatus,
    RuntimeSummary,
)
from mboxmgr.runtimes.workspace import RuntimeHome
from mboxmgr.storage.models import StoredRuntime
from mboxmgr.storage.repository import RuntimeRepository

LOGGER = logging.getLogger(__name__)
PROCESS_STOP_TIMEOUT = 3.0


class RuntimeConflictError(Exception):
    pass


class RuntimeNotFoundError(Exception):
    pass


class RuntimeSpecNotFoundError(Exception):
    pass


class RuntimeSpecValidationError(Exception):
    pass


class RuntimeLimitError(RuntimeConflictError):
    pass


class RuntimeUnavailableError(RuntimeConflictError):
    pass


class RuntimeTimeoutError(RuntimeConflictError):
    pass


class FaultInjectionDisabledError(RuntimeConflictError):
    pass


@dataclass
class ManagedRuntime:
    status: RuntimeStatus
    agent_process: asyncio.subprocess.Process | None
    logs: RuntimeLogCapture
    home: RuntimeHome
    runtime_spec_hash: str
    runtime_config_hash: str
    resolved_spec: ResolvedRuntimeSpec | None = None
    runtime_parameters: dict[str, str] = field(default_factory=dict)
    command: tuple[str, ...] = ()
    environment: dict[str, str] = field(default_factory=dict)
    supervisor_task: asyncio.Task[None] | None = None


@dataclass
class PendingRuntimeStart:
    agent_id: str
    generation: int
    runtime_spec: str
    runtime_spec_hash: str
    runtime_config_hash: str
    completed: asyncio.Event


CHILD_ENVIRONMENT_ALLOWLIST = {
    "COMSPEC",
    "KUBERNETES_SERVICE_HOST",
    "KUBERNETES_SERVICE_PORT",
    "KUBERNETES_SERVICE_PORT_HTTPS",
    "LANG",
    "LC_ALL",
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "TEMP",
    "TMP",
    "TZ",
    "WINDIR",
}


class RuntimeManager:
    """Owns runtime state and coordinates local Agent processes."""

    def __init__(
        self,
        log_dir: Path | None = None,
        log_max_bytes: int = 1_048_576,
        log_retention: int = 20,
        runtime_specs: Path = Path("mock/runtime-specs.json"),
        repository: RuntimeRepository | None = None,
        max_active_runtimes: int = 32,
        max_active_runtimes_per_agent: int = 8,
        max_concurrent_starts: int = 4,
        max_concurrent_deletes: int = 4,
        agent_start_timeout_seconds: float = 10,
        agent_control_timeout_seconds: float = 3,
        drain_timeout_seconds: float = 30,
        enable_fault_injection: bool = False,
        resource_sampler: ResourceSampler | None = None,
    ) -> None:
        self._runtimes: dict[str, ManagedRuntime] = {}
        self._agent_runtimes: dict[str, set[str]] = {}
        self._lock = asyncio.Lock()
        self._cwd = Path(__file__).parents[3]
        specs_path = runtime_specs if runtime_specs.is_absolute() else self._cwd / runtime_specs
        self._runtime_specs = load_runtime_specs(specs_path)
        self._repository = repository
        configured_log_dir = log_dir or Path(".mboxmgr/runtimes")
        self._runtimes_dir = (
            configured_log_dir
            if configured_log_dir.is_absolute()
            else self._cwd / configured_log_dir
        )
        self._log_max_bytes = log_max_bytes
        self._log_retention = log_retention
        self._max_active_runtimes = max_active_runtimes
        self._max_active_runtimes_per_agent = max_active_runtimes_per_agent
        self._start_semaphore = asyncio.Semaphore(max_concurrent_starts)
        self._delete_semaphore = asyncio.Semaphore(max_concurrent_deletes)
        self._max_concurrent_starts = max_concurrent_starts
        self._agent_start_timeout = agent_start_timeout_seconds
        self._agent_control_timeout = agent_control_timeout_seconds
        self._drain_timeout = drain_timeout_seconds
        self._fault_injection_enabled = enable_fault_injection
        self._resource_sampler = resource_sampler or ResourceSampler()
        self._manager_instance_id = str(uuid4())
        self._manager_started_at = datetime.now(UTC)
        self._manager_state = ManagerPhase.READY
        self._start_reservations: dict[str, int] = {}
        self._runtime_start_reservations: dict[str, PendingRuntimeStart] = {}
        self._pending_statuses: dict[str, RuntimeStatus] = {}
        self._background_starts: dict[str, asyncio.Task[None]] = {}
        self._inflight_starts: dict[str, asyncio.Task] = {}
        self._starting_processes: dict[str, ManagedRuntime] = {}
        self._shutdown_persist_pending: set[str] = set()
        self._background_stops: dict[str, asyncio.Task[RuntimeStatus]] = {}
        self._background_deletes: dict[str, asyncio.Task[RuntimeDeletionResult]] = {}
        self._background_resets: dict[str, asyncio.Task[RuntimeStatus]] = {}
        self._start_monotonic: dict[str, float] = {}
        self._dispatch_monotonic: dict[str, float] = {}
        self._stop_monotonic: dict[str, float] = {}
        self._starts_in_progress = 0
        self._load_persisted_runtimes()
        self._update_runtime_metrics_locked()
        set_manager_state(self._manager_state.value)

    async def get(self, runtime_id: str, agent_id: str | None = None) -> RuntimeStatus | None:
        async with self._lock:
            runtime = self._runtimes.get(runtime_id)
            if runtime is None:
                pending = self._pending_statuses.get(runtime_id)
                if pending is None or (agent_id is not None and pending.agent_id != agent_id):
                    return None
                return pending.model_copy(deep=True)
            if agent_id is not None and runtime.status.agent_id != agent_id:
                return None
            self._refresh(runtime)
            result = runtime.status.model_copy(deep=True)
            result.cleanup_in_progress = (
                runtime_id in self._background_deletes or runtime_id in self._background_stops
            )
            return result

    async def list(self, agent_id: str | None = None) -> list[RuntimeStatus]:
        async with self._lock:
            for runtime in self._runtimes.values():
                self._refresh(runtime)
            running = [
                runtime.status.model_copy(deep=True)
                for runtime in sorted(
                    self._runtimes.values(),
                    key=lambda item: (item.status.agent_id, item.status.runtime_id),
                )
                if agent_id is None or runtime.status.agent_id == agent_id
            ]
            pending = [
                status.model_copy(deep=True)
                for runtime_id, status in sorted(self._pending_statuses.items())
                if runtime_id not in self._runtimes
                and (agent_id is None or status.agent_id == agent_id)
            ]
            return sorted(
                running + pending,
                key=lambda status: (status.agent_id, status.runtime_id),
            )

    async def count(self) -> int:
        async with self._lock:
            return len(self._runtimes)

    async def capacity(self) -> CapacityStatus:
        async with self._lock:
            for runtime in self._runtimes.values():
                self._refresh(runtime)
            return self._capacity_locked()

    async def status(self) -> ManagerStatus:
        async with self._lock:
            for runtime in self._runtimes.values():
                self._refresh(runtime)
            statuses = [runtime.status.model_copy(deep=True) for runtime in self._runtimes.values()]
            statuses.extend(
                status.model_copy(deep=True)
                for runtime_id, status in self._pending_statuses.items()
                if runtime_id not in self._runtimes
            )
            return ManagerStatus(
                manager_instance_id=self._manager_instance_id,
                state=self._manager_state,
                started_at=self._manager_started_at,
                captured_at=datetime.now(UTC),
                capacity=self._capacity_locked(),
                runtimes=[
                    RuntimeSummary.from_status(status)
                    for status in sorted(
                        statuses,
                        key=lambda item: (item.agent_id, item.runtime_id),
                    )
                ],
            )

    async def drain(self, *, wait: bool = False) -> ManagerStatus:
        async with self._lock:
            if self._manager_state == ManagerPhase.SHUTTING_DOWN:
                raise RuntimeUnavailableError("MagicBox Manager is shutting down")
            self._manager_state = ManagerPhase.DRAINING
            set_manager_state(self._manager_state.value)
            background_starts = list(self._background_starts.values())
            for task in background_starts:
                task.cancel()
        if background_starts:
            await asyncio.gather(*background_starts, return_exceptions=True)
        if not wait:
            return await self.status()
        deadline = time.monotonic() + self._drain_timeout
        while True:
            async with self._lock:
                for runtime in self._runtimes.values():
                    self._refresh(runtime)
                active = self._active_count()
                reservations = sum(self._start_reservations.values())
            if active == 0 and reservations == 0:
                return await self.status()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeConflictError(
                    "MagicBox Manager drain timed out with "
                    f"{active} active Runtime(s) and {reservations} pending start(s)"
                )
            await asyncio.sleep(min(0.1, remaining))

    def _capacity_locked(self) -> CapacityStatus:
        reserved_runtime_ids = set(self._runtime_start_reservations)
        active = sum(
            self._is_active(runtime.status.state) and runtime_id not in reserved_runtime_ids
            for runtime_id, runtime in self._runtimes.items()
        )
        reservations = len(reserved_runtime_ids)
        reservation_total = sum(self._start_reservations.values())
        starts_in_progress = self._starts_in_progress
        starts_pending = max(0, reservations - starts_in_progress)
        available = max(0, self._max_active_runtimes - active - reservations)
        categorized = active + starts_in_progress + starts_pending + available
        inconsistency = abs(self._max_active_runtimes - categorized) + abs(
            reservation_total - reservations
        )
        CAPACITY_LEDGER_INCONSISTENCY.set(inconsistency)
        live_pids = [
            runtime.agent_process.pid
            for runtime in self._runtimes.values()
            if runtime.agent_process is not None and runtime.agent_process.returncode is None
        ]
        resources = self._resource_sampler.sample(live_pids)
        set_resource_metrics(resources)
        return CapacityStatus(
            manager_instance_id=self._manager_instance_id,
            captured_at=resources.captured_at,
            manager_state=self._manager_state,
            active_runtimes=active,
            active_runtime_limit=self._max_active_runtimes,
            available_runtime_slots=available,
            starts_in_progress=starts_in_progress,
            starts_pending=starts_pending,
            capacity_consistent=inconsistency == 0,
            capacity_inconsistency=inconsistency,
            concurrent_start_limit=self._max_concurrent_starts,
            per_agent_runtime_limit=self._max_active_runtimes_per_agent,
            draining=self._manager_state == ManagerPhase.DRAINING,
            shutting_down=self._manager_state == ManagerPhase.SHUTTING_DOWN,
            fault_injection_enabled=self._fault_injection_enabled,
            allocatable_cpu_millicores=resources.allocatable_cpu_millicores,
            memory_limit_bytes=resources.memory_limit_bytes,
            cpu_usage_millicores=resources.cpu_usage_millicores,
            memory_usage_bytes=resources.memory_usage_bytes,
            manager_memory_bytes=resources.manager_memory_bytes,
            agent_process_memory_bytes=resources.agent_process_memory_bytes,
            agent_process_pss_bytes=resources.agent_process_pss_bytes,
            active_processes=resources.active_processes,
            oom_events=resources.oom_events,
            agent_process_restarts=sum(
                component.restart_count
                for runtime in self._runtimes.values()
                for component in runtime.status.components.values()
            ),
        )

    async def agents(self) -> dict[str, list[RuntimeStatus]]:
        statuses = await self.list()
        result: dict[str, list[RuntimeStatus]] = {}
        for status in statuses:
            result.setdefault(status.agent_id, []).append(status)
        return result

    async def has_agent(self, agent_id: str) -> bool:
        async with self._lock:
            return agent_id in self._agent_runtimes or any(
                status.agent_id == agent_id for status in self._pending_statuses.values()
            )

    async def logs(
        self, agent_id: str, runtime_id: str, lines: int, stream: str
    ) -> RuntimeLogsResponse:
        async with self._lock:
            runtime = self._require(runtime_id, agent_id)
            status = runtime.status.model_copy(deep=True)
            capture = runtime.logs
        stdout = await capture.read_tail("stdout", lines) if stream in {"all", "stdout"} else ""
        stderr = await capture.read_tail("stderr", lines) if stream in {"all", "stderr"} else ""
        return RuntimeLogsResponse(
            agent_id=status.agent_id,
            runtime_id=status.runtime_id,
            state=status.state,
            stdout=stdout,
            stderr=stderr,
        )

    async def start(
        self,
        agent_id: str,
        runtime_id: str,
        runtime_spec: str,
        agent_port: int | None = None,
        runtime_parameters: dict[str, str] | None = None,
        generation: int = 1,
    ) -> RuntimeStatus:
        resolved_spec = self._runtime_specs.resolve(runtime_spec)
        if resolved_spec is None:
            raise RuntimeSpecNotFoundError(f"Runtime Spec not found: {runtime_spec}")
        try:
            parameters = resolve_runtime_parameters(resolved_spec.spec, runtime_parameters)
        except ValueError as exc:
            raise RuntimeSpecValidationError(str(exc)) from exc
        config_hash = runtime_config_digest(resolved_spec.digest, parameters)
        reserved = await self._reserve_start(
            agent_id,
            runtime_id,
            generation,
            resolved_spec,
            config_hash,
        )
        if isinstance(reserved, RuntimeStatus):
            return reserved
        if isinstance(reserved, asyncio.Event):
            await reserved.wait()
            async with self._lock:
                existing = self._runtimes.get(runtime_id)
                if (
                    existing is not None
                    and existing.status.agent_id == agent_id
                    and existing.status.generation == generation
                    and existing.status.runtime_spec == resolved_spec.name
                    and existing.runtime_spec_hash == resolved_spec.digest
                    and existing.runtime_config_hash == config_hash
                ):
                    self._refresh(existing)
                    return existing.status.model_copy(deep=True)
            raise RuntimeConflictError(f"Runtime {runtime_id} creation failed")
        try:
            try:
                return await self._start_with_slot(
                    agent_id,
                    runtime_id,
                    generation,
                    resolved_spec,
                    config_hash,
                    parameters,
                    agent_port,
                )
            except TimeoutError as exc:
                RUNTIME_START_REJECTED.labels(reason="start_timeout").inc()
                raise RuntimeTimeoutError(
                    f"Agent Process did not start within {self._agent_start_timeout:g} seconds"
                ) from exc
        finally:
            await self._release_start_reservation(agent_id, runtime_id)

    async def accept_start(
        self,
        agent_id: str,
        runtime_id: str,
        runtime_spec: str,
        *,
        runtime_parameters: dict[str, str] | None = None,
        generation: int = 1,
        agent_port: int | None = None,
        create_only: bool = False,
    ) -> RuntimeStatus:
        resolved_spec = self._runtime_specs.resolve(runtime_spec)
        if resolved_spec is None:
            raise RuntimeSpecNotFoundError(f"Runtime Spec not found: {runtime_spec}")
        try:
            parameters = resolve_runtime_parameters(
                resolved_spec.spec,
                runtime_parameters,
            )
        except ValueError as exc:
            raise RuntimeSpecValidationError(str(exc)) from exc
        config_hash = runtime_config_digest(resolved_spec.digest, parameters)
        reserved = await self._reserve_start(
            agent_id,
            runtime_id,
            generation,
            resolved_spec,
            config_hash,
            create_only=create_only,
        )
        if isinstance(reserved, RuntimeStatus):
            return reserved
        if isinstance(reserved, asyncio.Event):
            async with self._lock:
                pending_status = self._pending_statuses.get(runtime_id)
                if pending_status is not None:
                    return pending_status.model_copy(deep=True)
            return self._new_starting_status(
                agent_id,
                runtime_id,
                generation,
                resolved_spec.name,
            )

        background_started = False
        try:
            status = self._new_starting_status(
                agent_id,
                runtime_id,
                generation,
                resolved_spec.name,
            )
            try:
                home = RuntimeHome.create(self._runtimes_dir, runtime_id)
            except OSError as exc:
                raise RuntimeUnavailableError("Runtime workspace could not be prepared") from exc
            if self._repository is not None:
                try:
                    started_at = status.started_at or datetime.now(UTC)
                    self._repository.create(
                        StoredRuntime(
                            runtime_id=runtime_id,
                            generation=generation,
                            agent_id=agent_id,
                            runtime_spec=resolved_spec.name,
                            runtime_spec_hash=resolved_spec.digest,
                            runtime_config_hash=config_hash,
                            runtime_parameters=dict(parameters),
                            pid=None,
                            port=None,
                            state=RuntimePhase.STARTING,
                            runtime_dir=home.root,
                            version=resolved_spec.name,
                            restart_count=0,
                            last_error=None,
                            started_at=started_at,
                            stopped_at=None,
                            updated_at=started_at,
                            capabilities={},
                        )
                    )
                except Exception as exc:
                    raise RuntimeConflictError(
                        "Runtime starting state could not be persisted"
                    ) from exc
            async with self._lock:
                if self._manager_state == ManagerPhase.READY:
                    self._pending_statuses[runtime_id] = status
                    self._start_monotonic[runtime_id] = time.monotonic()
                    self._update_runtime_metrics_locked()
                    task = asyncio.create_task(
                        self._finish_background_start(
                            status,
                            resolved_spec,
                            config_hash,
                            parameters,
                            agent_port,
                        )
                    )
                    self._background_starts[runtime_id] = task
                    background_started = True
                    return status.model_copy(deep=True)
            await self._record_terminal_start(
                status,
                resolved_spec,
                config_hash,
                parameters,
                RuntimePhase.STOPPED,
                "Runtime start was cancelled because MagicBox Manager is draining",
            )
            return status.model_copy(deep=True)
        finally:
            if not background_started:
                await self._release_start_reservation(agent_id, runtime_id)

    async def accept_persisted_start(
        self,
        agent_id: str,
        runtime_id: str,
    ) -> RuntimeStatus:
        try:
            result = await self._accept_persisted_start(agent_id, runtime_id)
        except Exception:
            self._record_lifecycle("start", "failure", agent_id, runtime_id)
            raise
        self._record_lifecycle("start", "success", agent_id, runtime_id)
        return result

    async def _accept_persisted_start(
        self,
        agent_id: str,
        runtime_id: str,
    ) -> RuntimeStatus:
        async with self._lock:
            runtime = self._require(runtime_id, agent_id)
            self._refresh(runtime)
            if runtime.status.state in {
                RuntimePhase.STARTING,
                RuntimePhase.RESTARTING,
                RuntimePhase.RUNNING,
            }:
                return runtime.status.model_copy(deep=True)
            if runtime.status.state != RuntimePhase.STOPPED:
                raise RuntimeConflictError(
                    f"Runtime must be stopped before start (currently {runtime.status.state.value})"
                )
            generation = runtime.status.generation
            runtime_spec_name = runtime.status.runtime_spec
            expected_spec_hash = runtime.runtime_spec_hash
            expected_config_hash = runtime.runtime_config_hash
            stored_parameters = dict(runtime.runtime_parameters)

        resolved_spec = self._runtime_specs.resolve(runtime_spec_name)
        if resolved_spec is None:
            raise RuntimeSpecNotFoundError(f"Persisted Runtime Spec not found: {runtime_spec_name}")
        if resolved_spec.digest != expected_spec_hash:
            raise RuntimeConflictError("Persisted Runtime Spec has changed")
        try:
            parameters = resolve_runtime_parameters(resolved_spec.spec, stored_parameters)
        except ValueError as exc:
            raise RuntimeSpecValidationError(str(exc)) from exc
        config_hash = runtime_config_digest(resolved_spec.digest, parameters)
        if config_hash != expected_config_hash:
            raise RuntimeConflictError("Persisted Runtime launch configuration has changed")

        reserved = await self._reserve_start(
            agent_id,
            runtime_id,
            generation,
            resolved_spec,
            config_hash,
            resume_stopped=True,
        )
        if isinstance(reserved, RuntimeStatus):
            return reserved
        if isinstance(reserved, asyncio.Event):
            async with self._lock:
                pending_status = self._pending_statuses.get(runtime_id)
                if pending_status is not None:
                    return pending_status.model_copy(deep=True)
            return self._new_starting_status(
                agent_id,
                runtime_id,
                generation,
                resolved_spec.name,
            )

        status = self._new_starting_status(
            agent_id,
            runtime_id,
            generation,
            resolved_spec.name,
        )
        persistence_error: Exception | None = None
        async with self._lock:
            runtime = self._require(runtime_id, agent_id)
            if self._manager_state == ManagerPhase.READY:
                previous_status = runtime.status
                runtime.status = status.model_copy(deep=True)
                runtime.resolved_spec = resolved_spec
                runtime.runtime_parameters = dict(parameters)
                runtime.runtime_config_hash = config_hash
                try:
                    self._persist_state(
                        runtime.status,
                        RuntimePhase.STARTING,
                        clear_process=True,
                    )
                except Exception as exc:
                    runtime.status = previous_status
                    persistence_error = exc
                else:
                    self._pending_statuses[runtime_id] = status
                    self._start_monotonic[runtime_id] = time.monotonic()
                    self._update_runtime_metrics_locked()
                    task = asyncio.create_task(
                        self._finish_background_start(
                            status,
                            resolved_spec,
                            config_hash,
                            parameters,
                            None,
                        )
                    )
                    self._background_starts[runtime_id] = task
                    return status.model_copy(deep=True)
        await self._release_start_reservation(agent_id, runtime_id)
        if persistence_error is not None:
            raise RuntimeConflictError(
                "Runtime starting state could not be persisted"
            ) from persistence_error
        raise RuntimeUnavailableError(
            f"MagicBox Manager is {self._manager_state.value.replace('_', ' ')}"
        )

    @staticmethod
    def _new_starting_status(
        agent_id: str,
        runtime_id: str,
        generation: int,
        runtime_spec: str,
    ) -> RuntimeStatus:
        requested_at = datetime.now(UTC)
        return RuntimeStatus(
            runtime_id=runtime_id,
            generation=generation,
            agent_id=agent_id,
            runtime_spec=runtime_spec,
            version=runtime_spec,
            state=RuntimePhase.STARTING,
            components={
                "agent": ComponentStatus(
                    state=RuntimePhase.STARTING,
                )
            },
            started_at=requested_at,
            start_requested_at=requested_at,
        )

    async def _finish_background_start(
        self,
        status: RuntimeStatus,
        runtime_spec: ResolvedRuntimeSpec,
        runtime_config_hash: str,
        runtime_parameters: dict[str, str],
        agent_port: int | None,
    ) -> None:
        try:
            await self._start_with_slot(
                status.agent_id,
                status.runtime_id,
                status.generation,
                runtime_spec,
                runtime_config_hash,
                runtime_parameters,
                agent_port,
            )
        except asyncio.CancelledError:
            await self._record_terminal_start(
                status,
                runtime_spec,
                runtime_config_hash,
                runtime_parameters,
                RuntimePhase.STOPPED,
                "Runtime start was cancelled",
            )
        except Exception as exc:
            if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
                message = (
                    f"Agent Process did not start within {self._agent_start_timeout:g} seconds"
                )
                RUNTIME_START_REJECTED.labels(reason="start_timeout").inc()
            else:
                message = str(exc) or type(exc).__name__
            await self._record_terminal_start(
                status,
                runtime_spec,
                runtime_config_hash,
                runtime_parameters,
                RuntimePhase.FAILED,
                message[:2048],
            )
        finally:
            await self._release_start_reservation(
                status.agent_id,
                status.runtime_id,
            )
            async with self._lock:
                self._pending_statuses.pop(status.runtime_id, None)
                self._background_starts.pop(status.runtime_id, None)
                self._start_monotonic.pop(status.runtime_id, None)
                self._dispatch_monotonic.pop(status.runtime_id, None)

    async def _record_terminal_start(
        self,
        status: RuntimeStatus,
        runtime_spec: ResolvedRuntimeSpec,
        runtime_config_hash: str,
        runtime_parameters: dict[str, str],
        state: RuntimePhase,
        last_error: str,
    ) -> None:
        now = datetime.now(UTC)
        async with self._lock:
            existing = self._runtimes.get(status.runtime_id)
            if existing is not None and existing.status.generation != status.generation:
                return
            process = existing.agent_process if existing is not None else None
            logs = existing.logs if existing is not None else None
            if process is not None:
                existing.status.state = RuntimePhase.STOPPING
                for component in existing.status.components.values():
                    component.state = RuntimePhase.STOPPING
        try:
            if process is not None:
                await self._terminate(process)
            if logs is not None:
                await logs.wait_closed()
        except Exception as exc:
            if existing is None:
                raise
            async with self._lock:
                existing.status.state = RuntimePhase.STOPPING
                existing.status.last_error = f"{last_error}; cleanup incomplete: {exc}"[:2048]
                for component in existing.status.components.values():
                    component.state = RuntimePhase.STOPPING
                self._persist_state(
                    existing.status, RuntimePhase.STOPPING,
                    last_error=existing.status.last_error,
                )
            return
        status.state = state
        status.last_error = last_error
        if state == RuntimePhase.STOPPED:
            status.stopped_at = datetime.now(UTC)
            stop_monotonic = self._stop_monotonic.pop(status.runtime_id, None)
            status.stop_duration_ms = (
                max(0.0, (time.monotonic() - stop_monotonic) * 1000)
                if stop_monotonic is not None
                else 0.0
            )
        for component in status.components.values():
            component.state = state
            component.pid = None
            component.port = None
        async with self._lock:
            existing = self._runtimes.get(status.runtime_id)
            if existing is not None:
                if existing.status.generation != status.generation:
                    return
                existing.agent_process = None
                existing.status.state = state
                existing.status.last_error = last_error
                existing.status.stop_requested_at = status.stop_requested_at
                existing.status.stopped_at = status.stopped_at
                existing.status.stop_duration_ms = status.stop_duration_ms
                for component in existing.status.components.values():
                    component.state = state
                    component.pid = None
                    component.port = None
                self._persist_state(
                    existing.status,
                    state,
                    stopped=state == RuntimePhase.STOPPED,
                    last_error=last_error,
                    clear_process=True,
                )
                return
            home = RuntimeHome.create(self._runtimes_dir, status.runtime_id)
            if self._repository is not None:
                try:
                    record = StoredRuntime(
                        runtime_id=status.runtime_id,
                        generation=status.generation,
                        agent_id=status.agent_id,
                        runtime_spec=runtime_spec.name,
                        runtime_spec_hash=runtime_spec.digest,
                        runtime_config_hash=runtime_config_hash,
                        runtime_parameters=dict(runtime_parameters),
                        pid=None,
                        port=None,
                        state=state,
                        runtime_dir=home.root,
                        version=runtime_spec.name,
                        restart_count=0,
                        last_error=last_error,
                        started_at=status.started_at or now,
                        stopped_at=now if state == RuntimePhase.STOPPED else None,
                        updated_at=now,
                        capabilities={},
                    )
                    stored = self._repository.get(status.runtime_id)
                    if stored is not None and stored.generation == status.generation:
                        self._repository.update_record(record)
                    else:
                        self._repository.create(record)
                except Exception:
                    status.last_error = (
                        f"{last_error}; Runtime failure state could not be persisted"
                    )[:2048]
            self._runtimes[status.runtime_id] = ManagedRuntime(
                status=status.model_copy(deep=True),
                agent_process=None,
                logs=RuntimeLogCapture(
                    home.logs_dir,
                    self._log_max_bytes,
                    create=False,
                ),
                home=home,
                runtime_spec_hash=runtime_spec.digest,
                runtime_config_hash=runtime_config_hash,
                runtime_parameters=dict(runtime_parameters),
            )
            self._agent_runtimes.setdefault(status.agent_id, set()).add(status.runtime_id)
            self._update_runtime_metrics_locked()

    async def _release_start_reservation(
        self,
        agent_id: str,
        runtime_id: str,
    ) -> None:
        async with self._lock:
            owned = self._starting_processes.get(runtime_id)
            if owned is not None and owned.status.state == RuntimePhase.STOPPING:
                self._retain_start_cleanup(owned)
            reservations = self._start_reservations.get(agent_id, 0)
            if reservations > 1:
                self._start_reservations[agent_id] = reservations - 1
            elif reservations == 1:
                self._start_reservations.pop(agent_id, None)
            pending = self._runtime_start_reservations.pop(runtime_id, None)
            if pending is not None:
                pending.completed.set()

    async def _reserve_start(
        self,
        agent_id: str,
        runtime_id: str,
        generation: int,
        runtime_spec: ResolvedRuntimeSpec,
        runtime_config_hash: str,
        *,
        resume_stopped: bool = False,
        create_only: bool = False,
    ) -> RuntimeStatus | asyncio.Event | None:
        async with self._lock:
            if runtime_id in self._background_deletes:
                raise RuntimeConflictError(f"Runtime {runtime_id} deletion is in progress")
            if runtime_id in self._background_resets:
                raise RuntimeConflictError(f"Runtime {runtime_id} reset is in progress")
            if self._manager_state != ManagerPhase.READY:
                RUNTIME_START_REJECTED.labels(reason=self._manager_state.value).inc()
                raise RuntimeUnavailableError(
                    f"MagicBox Manager is {self._manager_state.value.replace('_', ' ')}"
                )
            pending = self._runtime_start_reservations.get(runtime_id)
            existing = self._runtimes.get(runtime_id)
            if create_only and (pending is not None or existing is not None):
                raise RuntimeConflictError(f"Runtime {runtime_id} already exists or is starting")
            if pending is not None:
                if (
                    pending.agent_id == agent_id
                    and pending.generation == generation
                    and pending.runtime_spec == runtime_spec.name
                    and pending.runtime_spec_hash == runtime_spec.digest
                    and pending.runtime_config_hash == runtime_config_hash
                ):
                    return pending.completed
                raise RuntimeConflictError(f"Runtime {runtime_id} creation is already in progress")
            if existing is not None:
                resume_existing = False
                if existing.status.agent_id != agent_id:
                    raise RuntimeConflictError(
                        f"Runtime {runtime_id} already belongs to another Agent"
                    )
                if generation < existing.status.generation:
                    raise RuntimeConflictError(
                        f"Runtime generation {generation} is older than current generation "
                        f"{existing.status.generation}"
                    )
                if (
                    generation == existing.status.generation
                    and existing.status.runtime_spec == runtime_spec.name
                    and existing.runtime_spec_hash == runtime_spec.digest
                    and existing.runtime_config_hash == runtime_config_hash
                ):
                    self._refresh(existing)
                    resume_existing = (
                        resume_stopped and existing.status.state == RuntimePhase.STOPPED
                    )
                    if not resume_existing:
                        return existing.status.model_copy(deep=True)
                if resume_existing:
                    pass
                elif generation > existing.status.generation:
                    await self._retire_for_new_generation(existing)
                    self._runtimes.pop(runtime_id)
                    agent_runtimes = self._agent_runtimes.get(agent_id)
                    if agent_runtimes is not None:
                        agent_runtimes.discard(runtime_id)
                        if not agent_runtimes:
                            self._agent_runtimes.pop(agent_id)
                else:
                    raise RuntimeConflictError(
                        f"Runtime {runtime_id} generation {generation} already exists with a "
                        "different launch configuration"
                    )
            for runtime in self._runtimes.values():
                self._refresh(runtime)
            reservations = sum(self._start_reservations.values())
            if self._active_count() + reservations >= self._max_active_runtimes:
                RUNTIME_START_REJECTED.labels(reason="pod_limit").inc()
                raise RuntimeLimitError("Active Runtime limit reached for this Pod")
            agent_active = sum(
                self._is_active(self._runtimes[runtime_id].status.state)
                for runtime_id in self._agent_runtimes.get(agent_id, set())
            )
            if (
                agent_active + self._start_reservations.get(agent_id, 0)
                >= self._max_active_runtimes_per_agent
            ):
                RUNTIME_START_REJECTED.labels(reason="agent_limit").inc()
                raise RuntimeLimitError(f"Active Runtime limit reached for Agent {agent_id}")
            self._start_reservations[agent_id] = self._start_reservations.get(agent_id, 0) + 1
            self._runtime_start_reservations[runtime_id] = PendingRuntimeStart(
                agent_id,
                generation,
                runtime_spec.name,
                runtime_spec.digest,
                runtime_config_hash,
                asyncio.Event(),
            )
            return None

    async def _retire_for_new_generation(self, runtime: ManagedRuntime) -> None:
        if runtime.agent_process is not None:
            runtime.status.state = RuntimePhase.STOPPING
            for component in runtime.status.components.values():
                component.state = RuntimePhase.STOPPING
            self._persist_state(runtime.status, RuntimePhase.STOPPING)
            try:
                await self._terminate(runtime.agent_process)
                await runtime.logs.wait_closed()
            except TimeoutError as exc:
                raise RuntimeTimeoutError(
                    "Previous generation cleanup timed out; retry stop"
                ) from exc
            runtime.agent_process = None
        if runtime.status.state not in {
            RuntimePhase.STOPPED,
            RuntimePhase.FAILED,
            RuntimePhase.INTERRUPTED,
        }:
            self._mark_stopped_locked(runtime)

    def _persist_cleanup_owner(self, runtime: ManagedRuntime) -> None:
        if self._repository is None:
            return
        status = runtime.status
        component = status.components["agent"]
        now = datetime.now(UTC)
        record = StoredRuntime(
            runtime_id=status.runtime_id, generation=status.generation, agent_id=status.agent_id,
            runtime_spec=status.runtime_spec, runtime_spec_hash=runtime.runtime_spec_hash,
            runtime_config_hash=runtime.runtime_config_hash,
            runtime_parameters=runtime.runtime_parameters,
            pid=component.pid, port=component.port, state=RuntimePhase.STOPPING,
            runtime_dir=runtime.home.root, version=status.version or status.runtime_spec,
            restart_count=component.restart_count, last_error=status.last_error,
            started_at=status.started_at or now, stopped_at=None, updated_at=now,
            capabilities=status.capabilities,
        )
        try:
            previous = self._repository.get(status.runtime_id)
            if previous is not None and previous.generation == status.generation:
                self._repository.update_record(record)
            else:
                self._repository.create(record)
        except Exception:
            # In-memory ownership must survive even if the database is unavailable.
            LOGGER.exception("Could not persist incomplete startup cleanup")

    def _retain_start_cleanup(self, owned: ManagedRuntime) -> None:
        """Transfer a failed startup's ownership before releasing its reservation."""
        runtime_id, agent_id = owned.status.runtime_id, owned.status.agent_id
        owned.status.state = RuntimePhase.STOPPING
        for component in owned.status.components.values():
            component.state = RuntimePhase.STOPPING
        self._runtimes[runtime_id] = owned
        self._agent_runtimes.setdefault(agent_id, set()).add(runtime_id)
        self._persist_cleanup_owner(owned)
        self._starting_processes.pop(runtime_id, None)
        self._update_runtime_metrics_locked()

    async def _start_with_slot(
        self,
        agent_id: str,
        runtime_id: str,
        generation: int,
        runtime_spec: ResolvedRuntimeSpec,
        runtime_config_hash: str,
        runtime_parameters: dict[str, str],
        requested_port: int | None,
    ) -> RuntimeStatus:
        task = asyncio.current_task()
        assert task is not None
        async with self._lock:
            if self._manager_state != ManagerPhase.READY:
                raise RuntimeUnavailableError("MagicBox Manager is not accepting starts")
            self._inflight_starts[runtime_id] = task
        try:
            return await self._dispatch_start(
                agent_id, runtime_id, generation, runtime_spec,
                runtime_config_hash, runtime_parameters, requested_port,
            )
        finally:
            async with self._lock:
                if self._inflight_starts.get(runtime_id) is task:
                    self._inflight_starts.pop(runtime_id, None)

    async def _dispatch_start(
        self,
        agent_id: str,
        runtime_id: str,
        generation: int,
        runtime_spec: ResolvedRuntimeSpec,
        runtime_config_hash: str,
        runtime_parameters: dict[str, str],
        requested_port: int | None,
    ) -> RuntimeStatus:
        async with self._start_semaphore:
            dispatch_monotonic = time.monotonic()
            async with self._lock:
                self._dispatch_monotonic[runtime_id] = dispatch_monotonic
                self._starts_in_progress += 1
            RUNTIME_STARTS_IN_PROGRESS.inc()
            try:
                return await asyncio.wait_for(
                    self._start_process(
                        agent_id,
                        runtime_id,
                        generation,
                        runtime_spec,
                        runtime_config_hash,
                        runtime_parameters,
                        requested_port,
                    ),
                    timeout=self._agent_start_timeout,
                )
            finally:
                RUNTIME_STARTS_IN_PROGRESS.dec()
                async with self._lock:
                    self._starts_in_progress -= 1

    async def _start_process(
        self,
        agent_id: str,
        runtime_id: str,
        generation: int,
        runtime_spec: ResolvedRuntimeSpec,
        runtime_config_hash: str,
        runtime_parameters: dict[str, str],
        requested_port: int | None,
    ) -> RuntimeStatus:
        agent_port = self._select_port(requested_port)
        home = RuntimeHome.create(self._runtimes_dir, runtime_id)
        capture = RuntimeLogCapture(home.logs_dir, self._log_max_bytes)
        try:
            python_executable, venv_environment = await asyncio.to_thread(
                prepare_runtime_venv,
                runtime_spec.spec,
                home.root,
            )
        except ValueError as exc:
            raise RuntimeSpecValidationError(str(exc)) from exc
        context = RuntimeLaunchContext(
            agent_id=agent_id,
            runtime_id=runtime_id,
            runtime_port=agent_port,
            runtime_dir=home.root,
            python_executable=python_executable,
        )
        try:
            command, custom_environment = render_runtime_spec(
                runtime_spec,
                context,
                runtime_parameters,
            )
        except ValueError as exc:
            raise RuntimeSpecValidationError(str(exc)) from exc
        custom_environment = {**venv_environment, **custom_environment}
        environment = self._build_environment(context, custom_environment)
        agent: asyncio.subprocess.Process | None = None
        owned = ManagedRuntime(
            status=self._new_starting_status(agent_id, runtime_id, generation, runtime_spec.name),
            agent_process=None, logs=capture, home=home,
            runtime_spec_hash=runtime_spec.digest,
            runtime_config_hash=runtime_config_hash,
            resolved_spec=runtime_spec, runtime_parameters=dict(runtime_parameters),
            command=command, environment=environment,
        )

        def own_start(spawned: asyncio.subprocess.Process) -> None:
            nonlocal agent
            agent = owned.agent_process = spawned
            self._starting_processes[runtime_id] = owned
            owned.status.process_started_at = datetime.now(UTC)
            owned.status.components["agent"].pid = spawned.pid
            owned.status.components["agent"].port = agent_port

        registered = False
        try:
            await self._spawn(capture, environment, command, on_spawn=own_start)
            assert agent is not None
            process_started_at = datetime.now(UTC)
            process_started_monotonic = time.monotonic()
            await self._wait_for_port(agent_port, agent)
            if runtime_spec.spec.health_check is not None:
                await self._wait_for_health(
                    agent_port,
                    agent,
                    runtime_spec.spec.health_check.path,
                    runtime_spec.spec.health_check.initial_delay_seconds,
                    runtime_spec.spec.health_check.period_seconds,
                    runtime_spec.spec.health_check.timeout_seconds,
                    runtime_spec.spec.health_check.failure_threshold,
                )
            if runtime_spec.spec.identity_check is None:
                identity = {}
            else:
                identity = await asyncio.to_thread(
                    self._validate_identity,
                    agent_port,
                    agent_id,
                    runtime_id,
                    home.root,
                    runtime_spec.spec.identity_check.paths,
                )

            started_at = datetime.now(UTC)
            async with self._lock:
                pending = self._pending_statuses.get(runtime_id)
                start_monotonic = self._start_monotonic.get(runtime_id)
                dispatch_monotonic = self._dispatch_monotonic.get(runtime_id)
            start_requested_at = (
                pending.start_requested_at
                if pending is not None
                else process_started_at
            )
            running_monotonic = time.monotonic()
            restart_duration_ms = (
                max(0.0, (running_monotonic - start_monotonic) * 1000)
                if start_monotonic is not None
                else None
            )
            queue_duration_ms = (
                max(0.0, (dispatch_monotonic - start_monotonic) * 1000)
                if start_monotonic is not None and dispatch_monotonic is not None
                else 0.0
            )
            dispatch_duration_ms = (
                max(0.0, (process_started_monotonic - dispatch_monotonic) * 1000)
                if dispatch_monotonic is not None
                else 0.0
            )
            agent_startup_duration_ms = max(
                0.0,
                (running_monotonic - process_started_monotonic) * 1000,
            )
            status_model = RuntimeStatus(
                runtime_id=runtime_id,
                generation=generation,
                agent_id=agent_id,
                runtime_spec=runtime_spec.name,
                version=(
                    str(identity["version"])
                    if isinstance(identity.get("version"), str)
                    else runtime_spec.name
                ),
                state=RuntimePhase.RUNNING,
                components={
                    "agent": ComponentStatus(
                        pid=agent.pid,
                        port=agent_port,
                        state=RuntimePhase.RUNNING,
                    ),
                },
                started_at=started_at,
                start_requested_at=start_requested_at,
                process_started_at=process_started_at,
                running_at=started_at,
                restart_duration_ms=restart_duration_ms,
                queue_duration_ms=queue_duration_ms,
                dispatch_duration_ms=dispatch_duration_ms,
                agent_startup_duration_ms=agent_startup_duration_ms,
                capabilities=self._capabilities(identity),
            )
            async with self._lock:
                if self._manager_state != ManagerPhase.READY:
                    raise RuntimeUnavailableError(
                        f"MagicBox Manager is {self._manager_state.value.replace('_', ' ')}"
                    )
                if self._repository is not None:
                    try:
                        record = StoredRuntime(
                            runtime_id=runtime_id,
                            generation=generation,
                            agent_id=agent_id,
                            runtime_spec=runtime_spec.name,
                            runtime_spec_hash=runtime_spec.digest,
                            runtime_config_hash=runtime_config_hash,
                            runtime_parameters=dict(runtime_parameters),
                            pid=agent.pid,
                            port=agent_port,
                            state=RuntimePhase.RUNNING,
                            runtime_dir=home.root,
                            version=status_model.version,
                            restart_count=0,
                            last_error=None,
                            started_at=started_at,
                            stopped_at=None,
                            updated_at=started_at,
                            capabilities=status_model.capabilities,
                        )
                        stored = self._repository.get(runtime_id)
                        if stored is not None and stored.generation == generation:
                            self._repository.update_record(record)
                        else:
                            self._repository.create(record)
                    except Exception as exc:
                        raise RuntimeConflictError(
                            "Runtime state could not be persisted; Agent was terminated"
                        ) from exc
                managed = ManagedRuntime(
                    status=status_model,
                    agent_process=agent,
                    logs=capture,
                    home=home,
                    runtime_spec_hash=runtime_spec.digest,
                    runtime_config_hash=runtime_config_hash,
                    resolved_spec=runtime_spec,
                    runtime_parameters=dict(runtime_parameters),
                    command=command,
                    environment=environment,
                )
                self._runtimes[runtime_id] = managed
                self._starting_processes.pop(runtime_id, None)
                managed.supervisor_task = asyncio.create_task(
                    self._supervise_runtime(
                        runtime_id,
                        generation,
                        agent,
                    )
                )
                self._agent_runtimes.setdefault(agent_id, set()).add(runtime_id)
                registered = True
                protected = {
                    runtime.status.runtime_id
                    for runtime in self._runtimes.values()
                    if runtime.agent_process is not None
                }
                self._update_runtime_metrics_locked()
            await asyncio.to_thread(
                RuntimeLogCapture.prune,
                self._runtimes_dir,
                protected,
                self._log_retention,
            )
            return status_model
        except RuntimeConflictError as exc:
            detail = await capture.stderr_summary()
            message = f"{exc}: {detail}" if detail else str(exc)
            raise type(exc)(message) from exc
        finally:
            if agent is not None and not registered:
                try:
                    await self._terminate(agent)
                    await capture.wait_closed()
                    self._starting_processes.pop(runtime_id, None)
                except BaseException as exc:
                    # Retain ownership before the caller releases its start
                    # reservation. Both sync and async failures remain stoppable.
                    owned.status.state = RuntimePhase.STOPPING
                    owned.status.last_error = f"Startup cleanup incomplete: {exc}"[:2048]
                    async with self._lock:
                        self._retain_start_cleanup(owned)
                    if isinstance(exc, TimeoutError):
                        raise RuntimeTimeoutError("Startup cleanup timed out; retry stop") from exc
                    raise

    async def stop(
        self, agent_id: str, runtime_id: str, *, expected_generation: int | None = None
    ) -> RuntimeStatus:
        try:
            result = await self._stop(agent_id, runtime_id, expected_generation=expected_generation)
        except Exception:
            self._record_lifecycle("stop", "failure", agent_id, runtime_id)
            raise
        self._record_lifecycle("stop", "success", agent_id, runtime_id)
        return result

    async def inject_process_crash(
        self, agent_id: str, runtime_id: str
    ) -> RuntimeFaultResult:
        async with self._lock:
            if not self._fault_injection_enabled:
                raise FaultInjectionDisabledError("Runtime fault injection is disabled")
            runtime = self._require(runtime_id, agent_id)
            self._refresh(runtime)
            process = runtime.agent_process
            if runtime.status.state != RuntimePhase.RUNNING:
                raise RuntimeConflictError(
                    f"Runtime must be running to inject a process crash "
                    f"(currently {runtime.status.state.value})"
                )
            if process is None or process.returncode is not None:
                raise RuntimeConflictError("Runtime Agent Process is not running")
            pid = process.pid
            triggered_at = datetime.now(UTC)
        try:
            if os.name == "nt":
                await self._taskkill(pid, force=True)
            else:
                os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError as exc:
            raise RuntimeConflictError("Runtime Agent Process already exited") from exc
        return RuntimeFaultResult(
            agent_id=agent_id,
            runtime_id=runtime_id,
            pid=pid,
            triggered_at=triggered_at,
        )

    async def _stop(
        self, agent_id: str, runtime_id: str, *, expected_generation: int | None = None
    ) -> RuntimeStatus:
        background_start: asyncio.Task[None] | None = None
        async with self._lock:
            pending = self._pending_statuses.get(runtime_id)
            if pending is not None:
                if pending.agent_id != agent_id:
                    raise RuntimeNotFoundError("Runtime not found")
                if expected_generation is not None and pending.generation != expected_generation:
                    raise RuntimeConflictError("Runtime generation has changed")
                pending.stop_requested_at = datetime.now(UTC)
                self._stop_monotonic[runtime_id] = time.monotonic()
                background_start = self._background_starts.get(runtime_id)
                if background_start is not None:
                    background_start.cancel()
        if background_start is not None:
            await asyncio.gather(background_start, return_exceptions=True)
            status = await self.get(runtime_id, agent_id)
            if status is None:
                raise RuntimeNotFoundError("Runtime not found")
            return await self._stop(agent_id, runtime_id, expected_generation=expected_generation)
        stop_task: asyncio.Task[RuntimeStatus] | None = None
        async with self._lock:
            runtime = self._require(runtime_id, agent_id)
            if expected_generation is not None and runtime.status.generation != expected_generation:
                raise RuntimeConflictError("Runtime generation has changed")
            if runtime.status.state == RuntimePhase.STOPPED and (
                runtime.agent_process is None or runtime.agent_process.returncode is not None
            ):
                return runtime.status.model_copy(deep=True)
            stop_task = self._background_stops.get(runtime_id)
            if stop_task is None:
                process = runtime.agent_process
                runtime.status.stop_requested_at = datetime.now(UTC)
                runtime.status.stopped_at = None
                runtime.status.stop_duration_ms = None
                self._stop_monotonic[runtime_id] = time.monotonic()
                if process is None:
                    return self._mark_stopped_locked(runtime)
                runtime.status.state = RuntimePhase.STOPPING
                for component in runtime.status.components.values():
                    component.state = RuntimePhase.STOPPING
                self._persist_state(runtime.status, RuntimePhase.STOPPING)
                stop_task = asyncio.create_task(
                    self._finish_stop(runtime_id, runtime.status.generation, process)
                )
                self._background_stops[runtime_id] = stop_task
        if stop_task is None:
            raise RuntimeConflictError("Runtime stop could not be scheduled")
        return await asyncio.shield(stop_task)

    async def _finish_stop(
        self,
        runtime_id: str,
        generation: int,
        process: asyncio.subprocess.Process,
    ) -> RuntimeStatus:
        try:
            await self._terminate(process)
            async with self._lock:
                runtime = self._runtimes.get(runtime_id)
                if runtime is None or runtime.status.generation != generation:
                    raise RuntimeNotFoundError("Runtime not found")
                logs = runtime.logs
            await logs.wait_closed()
            async with self._lock:
                runtime = self._runtimes.get(runtime_id)
                if runtime is None or runtime.status.generation != generation:
                    raise RuntimeNotFoundError("Runtime not found")
                return self._mark_stopped_locked(runtime)
        except TimeoutError as exc:
            raise RuntimeTimeoutError(
                "Runtime process or log cleanup timed out; retry stop"
            ) from exc
        finally:
            async with self._lock:
                current = self._background_stops.get(runtime_id)
                if current is asyncio.current_task():
                    self._background_stops.pop(runtime_id, None)

    def _mark_stopped_locked(self, runtime: ManagedRuntime) -> RuntimeStatus:
        stopped_at = datetime.now(UTC)
        stop_monotonic = self._stop_monotonic.pop(runtime.status.runtime_id, None)
        runtime.agent_process = None
        runtime.status.state = RuntimePhase.STOPPED
        runtime.status.stopped_at = stopped_at
        runtime.status.stop_duration_ms = (
            max(0.0, (time.monotonic() - stop_monotonic) * 1000)
            if stop_monotonic is not None
            else 0.0
        )
        for component in runtime.status.components.values():
            component.state = RuntimePhase.STOPPED
            component.pid = None
            component.port = None
        self._persist_state(
            runtime.status,
            RuntimePhase.STOPPED,
            stopped=True,
            last_error=runtime.status.last_error,
            clear_process=True,
        )
        self._update_runtime_metrics_locked()
        return runtime.status.model_copy(deep=True)

    async def delete(self, agent_id: str, runtime_id: str) -> RuntimeDeletionResult:
        try:
            result = await self._delete(agent_id, runtime_id)
        except Exception:
            self._record_lifecycle("delete", "failure", agent_id, runtime_id)
            raise
        self._record_lifecycle("delete", "success", agent_id, runtime_id)
        return result

    async def _delete(self, agent_id: str, runtime_id: str) -> RuntimeDeletionResult:
        async with self._lock:
            delete_task = self._background_deletes.get(runtime_id)
            if delete_task is None:
                if runtime_id in self._background_resets:
                    raise RuntimeConflictError(f"Runtime {runtime_id} reset is in progress")
                runtime = self._runtimes.get(runtime_id)
                if runtime is None or runtime.status.agent_id != agent_id:
                    now = datetime.now(UTC)
                    return RuntimeDeletionResult(
                        deleted=False,
                        delete_started_at=now,
                        deleted_at=now,
                        delete_duration_ms=0,
                    )
                delete_task = asyncio.create_task(self._finish_delete(agent_id, runtime_id))
                self._background_deletes[runtime_id] = delete_task
        return await asyncio.shield(delete_task)

    async def _finish_delete(self, agent_id: str, runtime_id: str) -> RuntimeDeletionResult:
        try:
            async with self._delete_semaphore:
                delete_started_at = datetime.now(UTC)
                delete_started_monotonic = time.monotonic()
                await self.stop(agent_id, runtime_id)
                async with self._lock:
                    runtime = self._require(runtime_id, agent_id)
                    home = runtime.home
                    logs = runtime.logs
                await logs.wait_closed()
                # Keep the stopped instance record until filesystem cleanup succeeds.
                # Direct removal is restart-safe: partial/missing directories are
                # retried using the same persisted Runtime home.
                try:
                    await asyncio.to_thread(home.remove, self._runtimes_dir)
                except (OSError, ValueError) as exc:
                    raise RuntimeConflictError(f"Runtime Home cleanup failed: {exc}") from exc
                try:
                    if self._repository is not None and not self._repository.delete(runtime_id):
                        raise KeyError(f"Runtime not found in repository: {runtime_id}")
                except Exception as exc:
                    raise RuntimeConflictError("Runtime record could not be deleted") from exc
                async with self._lock:
                    runtime = self._runtimes.pop(runtime_id, None)
                    self._pending_statuses.pop(runtime_id, None)
                    if runtime is not None:
                        agent_runtimes = self._agent_runtimes.get(runtime.status.agent_id)
                        if agent_runtimes is not None:
                            agent_runtimes.discard(runtime_id)
                            if not agent_runtimes:
                                self._agent_runtimes.pop(runtime.status.agent_id)
                    self._update_runtime_metrics_locked()
                deleted_at = datetime.now(UTC)
                return RuntimeDeletionResult(
                    deleted=True,
                    delete_started_at=delete_started_at,
                    deleted_at=deleted_at,
                    delete_duration_ms=max(
                        0.0,
                        (time.monotonic() - delete_started_monotonic) * 1000,
                    ),
                )
        finally:
            async with self._lock:
                current = self._background_deletes.get(runtime_id)
                if current is asyncio.current_task():
                    self._background_deletes.pop(runtime_id, None)

    async def reset(self, agent_id: str, runtime_id: str) -> RuntimeStatus:
        try:
            result = await self._reset(agent_id, runtime_id)
        except Exception:
            self._record_lifecycle("reset", "failure", agent_id, runtime_id)
            raise
        self._record_lifecycle("reset", "success", agent_id, runtime_id)
        return result

    async def _reset(self, agent_id: str, runtime_id: str) -> RuntimeStatus:
        async with self._lock:
            reset_task = self._background_resets.get(runtime_id)
            if reset_task is None:
                if runtime_id in self._background_deletes:
                    raise RuntimeConflictError(f"Runtime {runtime_id} deletion is in progress")
                runtime = self._require(runtime_id, agent_id)
                if runtime.status.state != RuntimePhase.STOPPED:
                    raise RuntimeConflictError(
                        f"Runtime must be stopped before reset (currently "
                        f"{runtime.status.state.value})"
                    )
                if runtime.agent_process is not None and runtime.agent_process.returncode is None:
                    raise RuntimeConflictError("Stopped Runtime still has an active process")
                reset_task = asyncio.create_task(self._finish_reset(agent_id, runtime_id))
                self._background_resets[runtime_id] = reset_task
        return await asyncio.shield(reset_task)

    async def _finish_reset(self, agent_id: str, runtime_id: str) -> RuntimeStatus:
        try:
            async with self._lock:
                runtime = self._require(runtime_id, agent_id)
                generation = runtime.status.generation
                home = runtime.home
                logs = runtime.logs
                runtime_spec = runtime.status.runtime_spec
                runtime_spec_hash = runtime.runtime_spec_hash
                runtime_config_hash = runtime.runtime_config_hash
                runtime_parameters = dict(runtime.runtime_parameters)
                resolved_spec = runtime.resolved_spec
            await logs.wait_closed()
            try:
                staged = await asyncio.to_thread(
                    home.move_aside,
                    self._runtimes_dir,
                    str(uuid4()),
                )
                new_home = await asyncio.to_thread(
                    RuntimeHome.create, self._runtimes_dir, runtime_id
                )
            except (OSError, ValueError) as exc:
                if "staged" in locals():
                    if home.root.exists():
                        await asyncio.to_thread(home.remove, self._runtimes_dir)
                    await asyncio.to_thread(home.restore, self._runtimes_dir, staged)
                raise RuntimeConflictError("Runtime Home could not be reset") from exc

            now = datetime.now(UTC)
            next_generation = generation + 1
            status = RuntimeStatus(
                runtime_id=runtime_id,
                generation=next_generation,
                agent_id=agent_id,
                runtime_spec=runtime_spec,
                version=runtime_spec,
                state=RuntimePhase.STOPPED,
                components={
                    "agent": ComponentStatus(
                        state=RuntimePhase.STOPPED,
                    )
                },
                started_at=now,
                start_requested_at=None,
                running_at=None,
                stop_requested_at=None,
                stopped_at=now,
                stop_duration_ms=0.0,
            )
            if self._repository is not None:
                try:
                    self._repository.create(
                        StoredRuntime(
                            runtime_id=runtime_id,
                            generation=next_generation,
                            agent_id=agent_id,
                            runtime_spec=runtime_spec,
                            runtime_spec_hash=runtime_spec_hash,
                            runtime_config_hash=runtime_config_hash,
                            runtime_parameters=runtime_parameters,
                            pid=None,
                            port=None,
                            state=RuntimePhase.STOPPED,
                            runtime_dir=new_home.root,
                            version=runtime_spec,
                            restart_count=0,
                            last_error=None,
                            started_at=now,
                            stopped_at=now,
                            updated_at=now,
                            capabilities={},
                        )
                    )
                except Exception as exc:
                    await asyncio.to_thread(new_home.remove, self._runtimes_dir)
                    await asyncio.to_thread(home.restore, self._runtimes_dir, staged)
                    raise RuntimeConflictError(
                        "Reset Runtime generation could not be persisted"
                    ) from exc

            async with self._lock:
                runtime = self._require(runtime_id, agent_id)
                if (
                    runtime.status.generation != generation
                    or runtime.status.state != RuntimePhase.STOPPED
                ):
                    raise RuntimeConflictError("Runtime changed while reset was in progress")
                runtime.status = status
                runtime.agent_process = None
                runtime.logs = RuntimeLogCapture(
                    new_home.logs_dir,
                    self._log_max_bytes,
                    create=False,
                )
                runtime.home = new_home
                runtime.resolved_spec = resolved_spec
                runtime.runtime_parameters = runtime_parameters
                runtime.command = ()
                runtime.environment = {}
                runtime.supervisor_task = None
                self._update_runtime_metrics_locked()
                result = status.model_copy(deep=True)
            try:
                await asyncio.to_thread(
                    RuntimeHome.discard_staged,
                    self._runtimes_dir,
                    staged,
                )
            except (OSError, ValueError):
                LOGGER.warning("Reset Runtime left a staged Home for later cleanup")
            return result
        finally:
            async with self._lock:
                current = self._background_resets.get(runtime_id)
                if current is asyncio.current_task():
                    self._background_resets.pop(runtime_id, None)

    async def pause(self, agent_id: str, runtime_id: str) -> RuntimeStatus:
        return await self._transition(
            agent_id, runtime_id, RuntimePhase.RUNNING, RuntimePhase.PAUSED, "pause"
        )

    async def resume(self, agent_id: str, runtime_id: str) -> RuntimeStatus:
        return await self._transition(
            agent_id, runtime_id, RuntimePhase.PAUSED, RuntimePhase.RUNNING, "resume"
        )

    async def shutdown(self) -> None:
        async with self._lock:
            self._manager_state = ManagerPhase.SHUTTING_DOWN
            set_manager_state(self._manager_state.value)
            background_starts = list(
                set(self._background_starts.values()) | set(self._inflight_starts.values())
            )
            background_stops = list(self._background_stops.values())
            background_deletes = list(self._background_deletes.values())
            background_resets = list(self._background_resets.values())
        for task in background_starts:
            task.cancel()
        if background_starts:
            await asyncio.gather(*background_starts, return_exceptions=True)
        if background_stops:
            await asyncio.gather(*background_stops, return_exceptions=True)
        if background_deletes:
            await asyncio.gather(*background_deletes, return_exceptions=True)
        if background_resets:
            await asyncio.gather(*background_resets, return_exceptions=True)
        async with self._lock:
            for owned in list(self._starting_processes.values()):
                self._retain_start_cleanup(owned)
            runtimes = list(self._runtimes.values())
            supervisors = [
                runtime.supervisor_task
                for runtime in runtimes
                if runtime.supervisor_task is not None
            ]
        failures = []
        try:
            for runtime in runtimes:
                runtime_id = runtime.status.runtime_id
                cleanup_done = runtime.agent_process is None
                if cleanup_done and runtime_id not in self._shutdown_persist_pending:
                    continue
                try:
                    if not cleanup_done:
                        await self._terminate(runtime.agent_process)
                        await runtime.logs.wait_closed()
                        cleanup_done = True
                    async with self._lock:
                        if runtime_id in self._shutdown_persist_pending:
                            self._persist_state(
                                runtime.status, runtime.status.state,
                                stopped=runtime.status.state == RuntimePhase.STOPPED,
                                last_error=runtime.status.last_error, clear_process=True,
                            )
                        elif runtime.status.state not in {
                            RuntimePhase.STOPPED, RuntimePhase.FAILED
                        }:
                            self._mark_stopped_locked(runtime)
                        else:
                            runtime.agent_process = None
                        self._shutdown_persist_pending.discard(runtime_id)
                except Exception as exc:
                    failures.append(runtime_id)
                    async with self._lock:
                        if cleanup_done:
                            # Process cleanup succeeded. Retry only the failed
                            # state write; never signal that old PID again.
                            runtime.agent_process = None
                            self._shutdown_persist_pending.add(runtime_id)
                            runtime.status.last_error = (
                                f"Shutdown state persistence failed: {exc}"
                            )[:2048]
                            continue
                        runtime.status.state = RuntimePhase.STOPPING
                        runtime.status.last_error = f"Shutdown cleanup incomplete: {exc}"[:2048]
                        for component in runtime.status.components.values():
                            component.state = RuntimePhase.STOPPING
                        try:
                            self._persist_state(
                                runtime.status, RuntimePhase.STOPPING,
                                last_error=runtime.status.last_error,
                            )
                        except Exception:
                            LOGGER.exception("Could not persist shutdown cleanup failure")
        finally:
            # Even failed state writes must not skip supervisor finalization.
            for task in supervisors:
                task.cancel()
            if supervisors:
                await asyncio.gather(*supervisors, return_exceptions=True)
        async with self._lock:
            if not failures:
                self._shutdown_persist_pending.clear()
                self._runtimes.clear()
                self._agent_runtimes.clear()
                self._pending_statuses.clear()
            self._background_starts.clear()
            self._inflight_starts.clear()
            for pending in self._runtime_start_reservations.values():
                pending.completed.set()
            self._runtime_start_reservations.clear()
            self._start_reservations.clear()
            self._background_stops.clear()
            self._background_deletes.clear()
            self._background_resets.clear()
            self._start_monotonic.clear()
            self._dispatch_monotonic.clear()
            self._stop_monotonic.clear()
            self._background_resets.clear()
            self._update_runtime_metrics_locked()
        if failures:
            raise RuntimeTimeoutError(
                "Shutdown cleanup failed for Runtime(s): " + ", ".join(failures)
            )

    async def _transition(
        self,
        agent_id: str,
        runtime_id: str,
        expected: RuntimePhase,
        target: RuntimePhase,
        action: str,
    ) -> RuntimeStatus:
        async with self._lock:
            runtime = self._require(runtime_id, agent_id)
            self._require_process(runtime)
            if not runtime.status.capabilities.get(action, False):
                raise RuntimeConflictError(f"Runtime does not support {action}")
            if runtime.status.state != expected:
                raise RuntimeConflictError(
                    f"Runtime must be {expected.value} (currently {runtime.status.state.value})"
                )
            port = runtime.status.components["agent"].port
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(
                        self._post_control,
                        port,
                        action,
                        self._agent_control_timeout,
                    ),
                    timeout=self._agent_control_timeout,
                )
            except TimeoutError as exc:
                raise RuntimeTimeoutError(
                    f"Agent control request timed out after {self._agent_control_timeout:g} seconds"
                ) from exc
            runtime.status.state = target
            runtime.status.components["agent"].state = target
            self._persist_state(runtime.status, target)
            return runtime.status

    async def _spawn(
        self,
        capture: RuntimeLogCapture,
        environment: dict[str, str],
        command: tuple[str, ...],
        *,
        on_spawn: Callable[[asyncio.subprocess.Process], None] | None = None,
    ) -> asyncio.subprocess.Process:
        platform_options: dict[str, object]
        if os.name == "nt":
            platform_options = {
                "creationflags": (
                    getattr(subprocess, "CREATE_NO_WINDOW", 0)
                    | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
                )
            }
        else:
            platform_options = {"start_new_session": True}
        process = await asyncio.create_subprocess_exec(
            *command,
            cwd=self._cwd,
            env=environment,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            **platform_options,
        )
        try:
            if on_spawn is not None:
                on_spawn(process)
            capture.attach(process)
            await asyncio.sleep(0.15)
        except BaseException:
            await self._terminate(process)
            await capture.wait_closed()
            raise
        if process.returncode is not None:
            await self._terminate(process)
            await capture.wait_closed()
            detail = await capture.stderr_summary()
            message = f"{command[0]} failed to start"
            if detail:
                message = f"{message}: {detail}"
            raise RuntimeConflictError(message)
        return process

    async def _supervise_runtime(
        self,
        runtime_id: str,
        generation: int,
        process: asyncio.subprocess.Process,
    ) -> None:
        current_process = process
        try:
            while True:
                # Process.wait() can itself wait for inherited stdout/stderr handles.
                # Observe the leader exit first, then terminate its remaining group.
                while current_process.returncode is None:
                    await asyncio.sleep(0.1)
                return_code = current_process.returncode
                await self._terminate(current_process)
                async with self._lock:
                    observed = self._runtimes.get(runtime_id)
                    if (
                        observed is None
                        or observed.status.generation != generation
                        or observed.agent_process is not current_process
                    ):
                        return
                    logs = observed.logs
                await logs.wait_closed()
                async with self._lock:
                    runtime = self._runtimes.get(runtime_id)
                    if (
                        runtime is None
                        or runtime.status.generation != generation
                        or runtime.agent_process is not current_process
                    ):
                        return
                    if self._manager_state != ManagerPhase.READY or runtime.status.state in {
                        RuntimePhase.STOPPING,
                        RuntimePhase.STOPPED,
                        RuntimePhase.INTERRUPTED,
                    }:
                        return
                    spec = runtime.resolved_spec
                    if spec is None:
                        return
                    policy = spec.spec.restart_policy
                    should_restart = policy == "Always" or (
                        policy == "OnFailure" and return_code != 0
                    )
                    if not should_restart:
                        self._mark_runtime_failed(
                            runtime,
                            f"Agent exited with code {return_code}",
                        )
                        return

                while True:
                    async with self._lock:
                        runtime = self._runtimes.get(runtime_id)
                        if (
                            runtime is None
                            or runtime.status.generation != generation
                            or self._manager_state != ManagerPhase.READY
                            or runtime.status.state
                            in {
                                RuntimePhase.STOPPING,
                                RuntimePhase.STOPPED,
                                RuntimePhase.INTERRUPTED,
                            }
                        ):
                            return
                        spec = runtime.resolved_spec
                        if spec is None:
                            return
                        component = runtime.status.components["agent"]
                        if component.restart_count >= spec.spec.max_restarts:
                            self._mark_runtime_failed(
                                runtime,
                                runtime.status.last_error
                                or f"Agent exited with code {return_code}",
                            )
                            return
                        component.restart_count += 1
                        runtime.status.state = RuntimePhase.RESTARTING
                        runtime.status.start_requested_at = datetime.now(UTC)
                        runtime.status.running_at = None
                        runtime.status.restart_duration_ms = None
                        restart_started_monotonic = time.monotonic()
                        component.state = RuntimePhase.RESTARTING
                        component.pid = None
                        runtime.status.last_error = (
                            f"Agent exited with code {return_code}; "
                            f"restart attempt {component.restart_count}"
                        )
                        if not self._persist_process(runtime):
                            self._mark_runtime_failed(
                                runtime,
                                "Runtime restart state could not be persisted",
                            )
                            return
                        backoff = spec.spec.restart_backoff_seconds
                    if backoff:
                        await asyncio.sleep(backoff)

                    restarted: asyncio.subprocess.Process | None = None
                    try:
                        async with self._lock:
                            runtime = self._runtimes.get(runtime_id)
                            if (
                                runtime is None
                                or runtime.status.generation != generation
                                or runtime.status.state != RuntimePhase.RESTARTING
                                or self._manager_state != ManagerPhase.READY
                            ):
                                return

                            def own_restart(
                                spawned: asyncio.subprocess.Process,
                                owned: ManagedRuntime = runtime,
                            ) -> None:
                                nonlocal restarted, current_process
                                # Publish ownership before any readiness checks or
                                # cleanup can fail, including _spawn's own checks.
                                restarted = current_process = spawned
                                owned.agent_process = spawned
                                owned.status.components["agent"].pid = spawned.pid
                                if not self._persist_process(owned):
                                    raise RuntimeConflictError(
                                        "Restarted Agent state could not be persisted"
                                    )

                            await self._spawn(
                                runtime.logs,
                                runtime.environment,
                                runtime.command,
                                on_spawn=own_restart,
                            )
                        assert restarted is not None
                        port = runtime.status.components["agent"].port
                        if port is None:
                            raise RuntimeConflictError("Runtime restart port is unavailable")
                        await self._wait_for_port(port, restarted)
                        if spec.spec.health_check is not None:
                            health = spec.spec.health_check
                            await self._wait_for_health(
                                port,
                                restarted,
                                health.path,
                                health.initial_delay_seconds,
                                health.period_seconds,
                                health.timeout_seconds,
                                health.failure_threshold,
                            )
                        identity: dict[str, object] = {}
                        if spec.spec.identity_check is not None:
                            identity = await asyncio.to_thread(
                                self._validate_identity,
                                port,
                                runtime.status.agent_id,
                                runtime.status.runtime_id,
                                runtime.home.root,
                                spec.spec.identity_check.paths,
                            )
                    except Exception as exc:
                        if restarted is not None:
                            await self._terminate(restarted)
                            await runtime.logs.wait_closed()
                        async with self._lock:
                            current = self._runtimes.get(runtime_id)
                            if current is None or current.status.generation != generation:
                                return
                            current.status.last_error = (
                                f"Restart attempt failed: {str(exc) or type(exc).__name__}"
                            )[:2048]
                        continue

                    async with self._lock:
                        current = self._runtimes.get(runtime_id)
                        if (
                            current is None
                            or current.status.generation != generation
                            or current.status.state != RuntimePhase.RESTARTING
                            or self._manager_state != ManagerPhase.READY
                        ):
                            await self._terminate(restarted)
                            await runtime.logs.wait_closed()
                            return
                        current.agent_process = restarted
                        current.status.state = RuntimePhase.RUNNING
                        current.status.running_at = datetime.now(UTC)
                        current.status.restart_duration_ms = max(
                            0.0,
                            (time.monotonic() - restart_started_monotonic) * 1000,
                        )
                        current.status.last_error = None
                        component = current.status.components["agent"]
                        component.pid = restarted.pid
                        component.state = RuntimePhase.RUNNING
                        current.status.capabilities = self._capabilities(identity)
                        if not self._persist_process(current):
                            await self._terminate(restarted)
                            await current.logs.wait_closed()
                            self._mark_runtime_failed(
                                current,
                                "Restarted Agent state could not be persisted",
                            )
                            return
                        current_process = restarted
                    break
        except Exception as exc:
            # Unexpected leader exit can hit the same cleanup timeout as stop.
            # Do not let a later refresh turn it into FAILED and free the slot.
            async with self._lock:
                runtime = self._runtimes.get(runtime_id)
                if (
                    runtime is not None
                    and runtime.status.generation == generation
                    and runtime.agent_process is current_process
                ):
                    runtime.status.state = RuntimePhase.STOPPING
                    runtime.status.last_error = (
                        f"Runtime cleanup incomplete ({type(exc).__name__}); retry stop"
                    )
                    for component in runtime.status.components.values():
                        component.state = RuntimePhase.STOPPING
                    self._persist_state(
                        runtime.status, RuntimePhase.STOPPING,
                        last_error=runtime.status.last_error,
                    )
                    self._update_runtime_metrics_locked()
                    LOGGER.warning("Runtime cleanup incomplete: %s", runtime_id)
        finally:
            async with self._lock:
                runtime = self._runtimes.get(runtime_id)
                if (
                    runtime is not None
                    and runtime.status.generation == generation
                    and runtime.supervisor_task is asyncio.current_task()
                ):
                    runtime.supervisor_task = None

    def _persist_process(self, runtime: ManagedRuntime) -> bool:
        if self._repository is None:
            return True
        component = runtime.status.components["agent"]
        try:
            self._repository.update_process(
                runtime.status.runtime_id,
                runtime.status.generation,
                pid=component.pid,
                port=component.port,
                state=runtime.status.state,
                restart_count=component.restart_count,
                last_error=runtime.status.last_error,
                updated_at=datetime.now(UTC),
            )
        except Exception:
            return False
        return True

    def _mark_runtime_failed(
        self,
        runtime: ManagedRuntime,
        last_error: str,
    ) -> None:
        # All callers have completed process/log cleanup before reaching here.
        runtime.agent_process = None
        runtime.status.state = RuntimePhase.FAILED
        runtime.status.last_error = last_error[:2048]
        for component in runtime.status.components.values():
            component.state = RuntimePhase.FAILED
            component.pid = None
            component.port = None
        self._persist_process(runtime)
        self._update_runtime_metrics_locked()

    @staticmethod
    def _build_environment(
        context: RuntimeLaunchContext,
        custom_environment: dict[str, str],
    ) -> dict[str, str]:
        environment = {
            key: os.environ[key] for key in CHILD_ENVIRONMENT_ALLOWLIST if key in os.environ
        }
        values = context.values()
        environment.update({name: values[key] for name, key in RUNTIME_ENVIRONMENT.items()})
        environment.update(custom_environment)
        return environment

    @staticmethod
    def _validate_identity(
        port: int,
        agent_id: str,
        runtime_id: str,
        runtime_dir: Path,
        paths: list[str],
    ) -> dict[str, object]:
        payload = None
        try:
            for index, path in enumerate(paths):
                try:
                    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=2) as response:
                        payload = json.load(response)
                    break
                except HTTPError as exc:
                    if exc.code != 404 or index == len(paths) - 1:
                        raise
        except (OSError, ValueError) as exc:
            raise RuntimeConflictError("Agent status could not be validated") from exc
        identity_matches = (
            isinstance(payload, dict)
            and payload.get("agent_id") == agent_id
            and payload.get("runtime_id") == runtime_id
            and Path(str(payload.get("runtime_dir", ""))).resolve() == runtime_dir
        )
        if not identity_matches:
            raise RuntimeConflictError("Agent identity did not match the requested Runtime")
        return payload

    @staticmethod
    async def _wait_for_port(port: int, process: asyncio.subprocess.Process) -> None:
        while True:
            if process.returncode is not None:
                break
            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.close()
                await writer.wait_closed()
                return
            except OSError:
                await asyncio.sleep(0.1)
        raise RuntimeConflictError(f"Process did not listen on port {port}")

    @classmethod
    async def _wait_for_health(
        cls,
        port: int,
        process: asyncio.subprocess.Process,
        path: str,
        initial_delay_seconds: float,
        period_seconds: float,
        timeout_seconds: float,
        failure_threshold: int,
    ) -> None:
        if initial_delay_seconds:
            await asyncio.sleep(initial_delay_seconds)
        failures = 0
        while process.returncode is None:
            try:
                await asyncio.to_thread(
                    cls._probe_http,
                    port,
                    path,
                    timeout_seconds,
                )
                return
            except OSError:
                failures += 1
                if failures >= failure_threshold:
                    break
                await asyncio.sleep(period_seconds)
        if process.returncode is not None:
            raise RuntimeConflictError(
                f"Agent exited with code {process.returncode} before becoming healthy"
            )
        raise RuntimeConflictError(f"Agent health check failed: {path}")

    @staticmethod
    def _probe_http(port: int, path: str, timeout_seconds: float) -> None:
        with urlopen(
            f"http://127.0.0.1:{port}{path}",
            timeout=timeout_seconds,
        ):
            return

    @classmethod
    async def _terminate(cls, process: asyncio.subprocess.Process) -> None:
        if getattr(process, "_mbox_cleanup_complete", False) is True:
            return
        if os.name != "nt":
            await cls._terminate_process_group(process)
            return
        if process.returncode is not None:
            process._mbox_cleanup_complete = True
            return
        await cls._taskkill(process.pid, force=False)
        try:
            await asyncio.wait_for(process.wait(), timeout=PROCESS_STOP_TIMEOUT)
        except TimeoutError:
            await cls._taskkill(process.pid, force=True)
            await asyncio.wait_for(process.wait(), timeout=PROCESS_STOP_TIMEOUT)
        process._mbox_cleanup_complete = True

    @classmethod
    async def _terminate_process_group(cls, process: asyncio.subprocess.Process) -> None:
        if getattr(process, "_mbox_cleanup_complete", False) is True:
            return
        # _spawn uses start_new_session, so the group remains ours even if its
        # leader has exited. Do not skip descendants based on leader.returncode.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        try:
            await cls._wait_process_group_exit(process.pid)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            # Sending a signal is not confirmation of cleanup. Keep the slot
            # reserved if non-zombie children survive (e.g. uninterruptible I/O).
            await cls._wait_process_group_exit(process.pid)
        await asyncio.wait_for(process.wait(), timeout=PROCESS_STOP_TIMEOUT)
        process._mbox_cleanup_complete = True

    @classmethod
    async def _wait_process_group_exit(cls, pgid: int) -> None:
        deadline = time.monotonic() + PROCESS_STOP_TIMEOUT
        while cls._process_group_has_live_members(pgid):
            if time.monotonic() >= deadline:
                raise TimeoutError("Runtime process group still has live members")
            await asyncio.sleep(0.05)

    @staticmethod
    def _process_group_has_live_members(pgid: int) -> bool:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return False
        if sys.platform != "linux":
            # Without /proc, require the group to disappear completely.
            return True
        try:
            for entry in Path("/proc").iterdir():
                if not entry.name.isdecimal():
                    continue
                try:
                    # comm can contain spaces and parentheses; fields after its
                    # last ')' start with state, ppid and pgrp.
                    fields = (entry / "stat").read_text().rpartition(")")[2].split()
                except (FileNotFoundError, ProcessLookupError):
                    continue
                if len(fields) < 3:
                    raise ValueError("incomplete process status")
                if int(fields[2]) == pgid and fields[0] not in {"Z", "X"}:
                    return True
        except (OSError, ValueError) as exc:
            raise TimeoutError("Cannot confirm Runtime process group cleanup") from exc
        return False

    @staticmethod
    async def _taskkill(pid: int, *, force: bool) -> None:
        command = ["taskkill", "/PID", str(pid), "/T"]
        if force:
            command.append("/F")
        killer = await asyncio.create_subprocess_exec(
            *command,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        await killer.wait()

    def _require(self, runtime_id: str, agent_id: str | None = None) -> ManagedRuntime:
        runtime = self._runtimes.get(runtime_id)
        if runtime is None or (agent_id is not None and runtime.status.agent_id != agent_id):
            raise RuntimeNotFoundError("Runtime not found")
        self._refresh(runtime)
        return runtime

    def _refresh(self, runtime: ManagedRuntime) -> None:
        if runtime.status.state in {
            RuntimePhase.STOPPING, RuntimePhase.STOPPED, RuntimePhase.FAILED
        }:
            # Leader exit does not prove descendant/log cleanup succeeded.
            # Only _mark_stopped_locked may release a stopping Runtime's slot.
            return
        if runtime.agent_process is None:
            return
        if runtime.supervisor_task is not None and not runtime.supervisor_task.done():
            return
        if runtime.agent_process.returncode is not None:
            runtime.status.state = RuntimePhase.FAILED
            runtime.status.last_error = f"Agent exited with code {runtime.agent_process.returncode}"
            for component in runtime.status.components.values():
                component.state = RuntimePhase.FAILED
                component.pid = None
                component.port = None
            self._persist_state(
                runtime.status,
                RuntimePhase.FAILED,
                last_error=runtime.status.last_error,
                clear_process=True,
            )
            self._update_runtime_metrics_locked()

    def _persist_state(
        self,
        status: RuntimeStatus,
        state: RuntimePhase,
        *,
        stopped: bool = False,
        last_error: str | None = None,
        clear_process: bool = False,
    ) -> None:
        if self._repository is None:
            return
        now = datetime.now(UTC)
        self._repository.update_state(
            status.runtime_id,
            state,
            now,
            generation=status.generation,
            stopped_at=now if stopped else None,
            last_error=last_error,
            clear_process=clear_process,
        )

    @staticmethod
    def _require_process(runtime: ManagedRuntime) -> asyncio.subprocess.Process:
        if runtime.agent_process is None:
            raise RuntimeConflictError(
                f"Runtime is historical ({runtime.status.state.value}) and cannot be controlled"
            )
        return runtime.agent_process

    def _load_persisted_runtimes(self) -> None:
        if self._repository is None:
            return
        nonterminal = {
            RuntimePhase.STARTING,
            RuntimePhase.RESTARTING,
            RuntimePhase.RUNNING,
            RuntimePhase.PAUSED,
            RuntimePhase.STOPPING,
        }
        for stored in self._repository.list():
            resolved_spec = self._runtime_specs.resolve(stored.runtime_spec)
            state = stored.state
            last_error = stored.last_error
            clear_process = False
            if state in nonterminal:
                state = RuntimePhase.INTERRUPTED
                last_error = (
                    "MagicBox Manager restarted; Runtime recovery requires an upper "
                    "control-plane decision"
                )
                clear_process = True
                self._repository.update_state(
                    stored.runtime_id,
                    state,
                    datetime.now(UTC),
                    generation=stored.generation,
                    last_error=last_error,
                    clear_process=True,
                )
            elif state in {RuntimePhase.STOPPED, RuntimePhase.FAILED, RuntimePhase.INTERRUPTED}:
                clear_process = True
                if stored.pid is not None or stored.port is not None:
                    self._repository.update_state(
                        stored.runtime_id,
                        state,
                        datetime.now(UTC),
                        generation=stored.generation,
                        stopped_at=stored.stopped_at,
                        last_error=last_error,
                        clear_process=True,
                    )
            home = RuntimeHome.from_root(stored.runtime_dir)
            status = RuntimeStatus(
                runtime_id=stored.runtime_id,
                generation=stored.generation,
                agent_id=stored.agent_id,
                runtime_spec=stored.runtime_spec,
                version=stored.version,
                state=state,
                components={
                    "agent": ComponentStatus(
                        pid=None if clear_process else stored.pid,
                        port=None if clear_process else stored.port,
                        state=state,
                        restart_count=stored.restart_count,
                    )
                },
                started_at=stored.started_at,
                start_requested_at=stored.started_at,
                running_at=(
                    stored.started_at
                    if state in {RuntimePhase.RUNNING, RuntimePhase.PAUSED}
                    else None
                ),
                stopped_at=stored.stopped_at,
                last_error=last_error,
                capabilities=stored.capabilities,
            )
            self._runtimes[stored.runtime_id] = ManagedRuntime(
                status=status,
                agent_process=None,
                logs=RuntimeLogCapture(home.logs_dir, self._log_max_bytes, create=False),
                home=home,
                runtime_spec_hash=stored.runtime_spec_hash,
                runtime_config_hash=stored.runtime_config_hash,
                resolved_spec=(
                    resolved_spec
                    if resolved_spec is not None
                    and resolved_spec.digest == stored.runtime_spec_hash
                    else None
                ),
                runtime_parameters=dict(stored.runtime_parameters),
            )
            self._agent_runtimes.setdefault(stored.agent_id, set()).add(stored.runtime_id)

    @staticmethod
    def _select_port(requested: int | None) -> int:
        try:
            with socket.socket() as listener:
                if os.name != "nt":
                    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind(("127.0.0.1", requested or 0))
                return int(listener.getsockname()[1])
        except OSError as exc:
            raise RuntimeConflictError(f"Port {requested} is unavailable") from exc

    @staticmethod
    def _post_control(port: int | None, action: str, timeout: float) -> None:
        for path in (f"/internal/{action}", f"/{action}"):
            request = Request(f"http://127.0.0.1:{port}{path}", method="POST")
            try:
                with urlopen(request, timeout=timeout):
                    return
            except HTTPError as exc:
                if exc.code != 404 or path == f"/{action}":
                    raise

    @staticmethod
    def _capabilities(identity: dict[str, object]) -> dict[str, bool]:
        value = identity.get("capabilities", {})
        if not isinstance(value, dict):
            return {}
        return {str(name): enabled for name, enabled in value.items() if isinstance(enabled, bool)}

    def _active_count(self) -> int:
        return sum(self._is_active(runtime.status.state) for runtime in self._runtimes.values())

    def _update_runtime_metrics_locked(self) -> None:
        statuses = {runtime_id: runtime.status for runtime_id, runtime in self._runtimes.items()}
        statuses.update(
            {
                runtime_id: status
                for runtime_id, status in self._pending_statuses.items()
                if runtime_id not in statuses
            }
        )
        active_processes = sum(
            runtime.agent_process is not None and runtime.agent_process.returncode is None
            for runtime in self._runtimes.values()
        )
        LOCAL_RUNTIMES.set(self._active_count())
        RUNTIME_RECORDS.set(len(statuses))
        RUNTIME_ACTIVE_PROCESSES.set(active_processes)
        RUNTIME_STOPPED_RECORDS.set(
            sum(status.state == RuntimePhase.STOPPED for status in statuses.values())
        )

    @staticmethod
    def _record_lifecycle(
        action: str,
        outcome: str,
        agent_id: str,
        runtime_id: str,
    ) -> None:
        RUNTIME_LIFECYCLE_OPERATIONS.labels(action=action, outcome=outcome).inc()
        safe_agent_id = RuntimeManager._safe_log_id(agent_id)
        safe_runtime_id = RuntimeManager._safe_log_id(runtime_id)
        log = LOGGER.info if outcome == "success" else LOGGER.warning
        log(
            "Runtime lifecycle action=%s outcome=%s agent_id=%s runtime_id=%s",
            action,
            outcome,
            safe_agent_id,
            safe_runtime_id,
        )

    @staticmethod
    def _safe_log_id(value: str) -> str:
        return "".join(
            character if character.isalnum() or character in "._-" else "?"
            for character in value[:128]
        )

    @staticmethod
    def _is_active(state: RuntimePhase) -> bool:
        return state in {
            RuntimePhase.STARTING,
            RuntimePhase.RESTARTING,
            RuntimePhase.RUNNING,
            RuntimePhase.PAUSED,
            RuntimePhase.STOPPING,
        }
