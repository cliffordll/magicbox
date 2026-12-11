from __future__ import annotations

import asyncio
import json
import math
import sqlite3
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime, timezone

import httpx

from mboxmonitor.models import (
    ClusterSnapshot,
    LoadTestRequest,
    LoadTestSnapshot,
    LoadTestSummary,
    RecoveryEvent,
    RequestSample,
    RouteResult,
    RunState,
    VerificationCheck,
    VerificationState,
)
from mboxmonitor.platform import PlatformLifecycleClient
from mboxmonitor.storage import SQLiteStore

ROUTE_HEADER = "X-Mbox-Route-ID"
REQUEST_ID_HEADER = "X-Mbox-Request-ID"
RUNTIME_HEADERS = ("X-Mbox-Test-Runtime-ID", "X-Mbox-Runtime-ID")
RESPONSE_PREVIEW_LIMIT = 8192


class LoadTestManager:
    def __init__(
        self,
        client_factory: Callable[[float], httpx.AsyncClient] | None = None,
        cluster_snapshot_provider: Callable[[str], Awaitable[ClusterSnapshot]] | None = None,
        store: SQLiteStore | None = None,
        platform_client: PlatformLifecycleClient | None = None,
    ) -> None:
        self._runs: dict[str, LoadTestSnapshot] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._client_factory = client_factory or self._default_client
        self._cluster_snapshot_provider = cluster_snapshot_provider
        self._store = store
        self._platform = platform_client

    @staticmethod
    def _default_client(timeout: float) -> httpx.AsyncClient:
        return httpx.AsyncClient(timeout=httpx.Timeout(timeout), follow_redirects=False)

    def start(self, config: LoadTestRequest) -> LoadTestSnapshot:
        run_id = uuid.uuid4().hex
        snapshot = LoadTestSnapshot(
            id=run_id,
            state=RunState.RUNNING,
            config=config,
            created_at=datetime.now(timezone.utc),
            routes=[
                RouteResult(
                    index=index + 1,
                    route_id=config.route_ids[index] if config.route_ids else None,
                    runtime_id=config.runtime_ids[index] if config.runtime_ids else None,
                )
                for index in range(config.route_count)
            ],
        )
        self._runs[run_id] = snapshot
        self._persist(snapshot)
        self._tasks[run_id] = asyncio.create_task(self._run(snapshot))
        return snapshot.model_copy(deep=True)

    def get(self, run_id: str) -> LoadTestSnapshot | None:
        snapshot = self._runs.get(run_id)
        if snapshot is None:
            return None
        self._refresh_summary(snapshot)
        return snapshot.model_copy(deep=True)

    def list(self) -> list[LoadTestSnapshot]:
        snapshots: list[LoadTestSnapshot] = []
        for run_id in reversed(self._runs):
            snapshot = self.get(run_id)
            if snapshot is not None:
                snapshots.append(snapshot)
        return snapshots

    def summaries(self) -> list[LoadTestSummary]:
        summaries: list[LoadTestSummary] = []
        for run_id in reversed(self._runs):
            snapshot = self._runs[run_id]
            self._refresh_summary(snapshot)
            completed_routes = sum(
                1 for route in snapshot.routes if _route_completed(route, snapshot.config)
            )
            summaries.append(
                LoadTestSummary(
                    id=snapshot.id,
                    state=snapshot.state,
                    config=snapshot.config,
                    created_at=snapshot.created_at,
                    finished_at=snapshot.finished_at,
                    duration_ms=snapshot.duration_ms,
                    throughput_rps=snapshot.throughput_rps,
                    total_requests=snapshot.total_requests,
                    successful_requests=snapshot.successful_requests,
                    failed_requests=snapshot.failed_requests,
                    completed_routes=completed_routes,
                    verification_state=snapshot.verification_state,
                    error=snapshot.error,
                )
            )
        return summaries

    def known_route_ids(self, limit: int = 200) -> list[str]:
        result: list[str] = []
        seen: set[str] = set()
        for snapshot in reversed(self._runs.values()):
            for route in snapshot.routes:
                if route.route_id and route.route_id not in seen:
                    seen.add(route.route_id)
                    result.append(route.route_id)
                    if len(result) >= limit:
                        return result
        return result

    async def stop(self, run_id: str) -> LoadTestSnapshot | None:
        snapshot = self._runs.get(run_id)
        if snapshot is None:
            return None
        task = self._tasks.get(run_id)
        if task and not task.done():
            snapshot.state = RunState.STOPPING
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            if snapshot.state == RunState.STOPPING:
                snapshot.state = RunState.STOPPED
                snapshot.finished_at = datetime.now(timezone.utc)
                self._refresh_summary(snapshot)
                self._persist(snapshot)
        self._refresh_summary(snapshot)
        return snapshot.model_copy(deep=True)

    async def delete(self, run_id: str) -> bool:
        snapshot = self._runs.get(run_id)
        if snapshot is None:
            return False
        if snapshot.state in {RunState.RUNNING, RunState.STOPPING}:
            raise ValueError("running load test must be stopped before deletion")
        task = self._tasks.get(run_id)
        if task is not None and not task.done():
            raise ValueError("running load test must be stopped before deletion")
        if self._store is not None:
            removed = await asyncio.to_thread(self._store.delete_run, run_id)
            if not removed:
                raise ValueError("persisted load test record was not found")
        self._tasks.pop(run_id, None)
        self._runs.pop(run_id, None)
        return True

    async def delete_finished(self) -> tuple[int, int]:
        finished_ids = [
            run_id
            for run_id, snapshot in self._runs.items()
            if snapshot.state not in {RunState.RUNNING, RunState.STOPPING}
        ]
        active_count = len(self._runs) - len(finished_ids)
        deleted_count = 0
        for run_id in finished_ids:
            if await self.delete(run_id):
                deleted_count += 1
        return deleted_count, active_count

    async def shutdown(self) -> None:
        active = [task for task in self._tasks.values() if not task.done()]
        for task in active:
            task.cancel()
        if active:
            await asyncio.wait(active, timeout=5)

    def restore(self) -> None:
        if self._store is None or self._runs:
            return
        for snapshot in reversed(self._store.load_runs()):
            if snapshot.state in {RunState.RUNNING, RunState.STOPPING}:
                snapshot.state = RunState.FAILED
                snapshot.finished_at = datetime.now(timezone.utc)
                snapshot.error = "UI restarted before this load test completed"
            self._runs[snapshot.id] = snapshot

    async def _run(self, snapshot: LoadTestSnapshot) -> None:
        config = snapshot.config
        semaphore = asyncio.Semaphore(config.concurrency)
        rate_limiter = _RateLimiter(config.target_rps)
        deadline = (
            time.monotonic() + config.duration_seconds
            if config.duration_seconds is not None
            else None
        )
        try:
            async with (
                self._client_factory(config.request_timeout_seconds) as client,
                asyncio.TaskGroup() as group,
            ):
                for route in snapshot.routes:
                    group.create_task(
                        self._run_route(client, semaphore, rate_limiter, deadline, config, route)
                    )
            if self._cluster_snapshot_provider is not None:
                snapshot.cluster = await self._cluster_snapshot_provider(config.worker_namespace)
            snapshot.state = RunState.COMPLETED
        except asyncio.CancelledError:
            snapshot.state = RunState.STOPPED
            for route in snapshot.routes:
                if route.error is None and len(route.requests) < config.requests_per_route:
                    route.error = "stopped"
            raise
        except Exception as exc:  # pragma: no cover - final containment boundary
            snapshot.state = RunState.FAILED
            snapshot.error = f"{type(exc).__name__}: {exc}"
        finally:
            snapshot.finished_at = datetime.now(timezone.utc)
            self._refresh_summary(snapshot)
            self._persist(snapshot)
            if self._store is not None:
                try:
                    self._store.cleanup()
                except (OSError, ValueError, sqlite3.Error) as exc:
                    snapshot.persistence_warning = f"{type(exc).__name__}: {exc}"

    def _persist(self, snapshot: LoadTestSnapshot) -> None:
        if self._store is None:
            return
        try:
            self._store.save_run(snapshot)
        except (OSError, ValueError, sqlite3.Error) as exc:
            snapshot.persistence_warning = f"{type(exc).__name__}: {exc}"

    async def _run_route(
        self,
        client: httpx.AsyncClient,
        semaphore: asyncio.Semaphore,
        rate_limiter: _RateLimiter,
        deadline: float | None,
        config: LoadTestRequest,
        route: RouteResult,
    ) -> None:
        if config.route_mode == "direct":
            await self._run_direct_runtime(
                client, semaphore, rate_limiter, deadline, config, route
            )
            return
        route_id = route.route_id
        route_was_existing = route_id is not None
        sequence = 1
        ready_retries = 0
        request_id = uuid.uuid4().hex
        wake_started: float | None = None
        if config.route_mode in {"create", "shared"}:
            route.route_create_requested_at = datetime.now(timezone.utc)
        while (
            time.monotonic() < deadline
            if deadline is not None
            else sequence <= config.requests_per_route
        ):
            if not await rate_limiter.wait(deadline):
                return
            async with semaphore:
                sample, response_route, runtime_id, error = await self._request_once(
                    client, config, sequence, route_id, request_id, None
                )
            route.requests.append(sample)
            observed_at = datetime.now(timezone.utc)
            if sample.status_code == 503 and route.first_503_at is None:
                route.first_503_at = observed_at
            if response_route:
                if route_id and route_id != response_route:
                    route.error = "Gateway/Platform changed X-Mbox-Route-ID"
                    return
                route_id = response_route
                route.route_id = response_route
            if runtime_id:
                if route.runtime_id is None and route.runtime_assigned_at is None:
                    route.runtime_assigned_at = observed_at
                if route.runtime_id and route.runtime_id != runtime_id:
                    if route.recovery_state != "Recovering":
                        route.error = "same route reached different runtime IDs without recovery"
                        return
                    route.previous_runtime_ids.append(route.runtime_id)
                    route.recovery_state = "Bound"
                    route.recovery_events.append(
                        RecoveryEvent(
                            timestamp=datetime.now(timezone.utc),
                            state="Bound",
                            detail=f"Route rebound to replacement Runtime {runtime_id}",
                            runtime_id=runtime_id,
                        )
                    )
                route.runtime_id = runtime_id
            if (
                runtime_id
                and sample.status_code < 400
                and route.runtime_ready_at is None
            ):
                route.runtime_ready_at = observed_at
                if route.route_create_requested_at is not None:
                    route.client_wait_duration_ms = round(
                        (
                            route.runtime_ready_at
                            - route.route_create_requested_at
                        ).total_seconds()
                        * 1000,
                        2,
                    )
                if route.waiting_for_user_start:
                    route.waiting_for_user_start = False
                    route.lifecycle_state = "Active"
            if sample.error_code == "route_recovering":
                if route.recovery_state != "Recovering":
                    route.recovery_state = "Recovering"
                    route.recovery_events.append(
                        RecoveryEvent(
                            timestamp=datetime.now(timezone.utc),
                            state="Recovering",
                            detail="Platform is replacing the Route Runtime",
                            runtime_id=route.runtime_id,
                        )
                    )
            elif sample.error_code == "route_waking":
                if route.lifecycle_state != "Waking":
                    wake_started = time.monotonic()
                    route.lifecycle_state = "Waking"
            elif sample.error_code == "route_runtime_lost":
                route.recovery_state = "Lost"
                route.recovery_events.append(
                    RecoveryEvent(
                        timestamp=datetime.now(timezone.utc),
                        state="Lost",
                        detail="Route Runtime recovery was exhausted",
                        runtime_id=route.runtime_id,
                    )
                )
            elif sample.error_code == "route_expired":
                route.recovery_state = "Expired"
                route.recovery_events.append(
                    RecoveryEvent(
                        timestamp=datetime.now(timezone.utc),
                        state="Expired",
                        detail="Route binding expired",
                        runtime_id=route.runtime_id,
                    )
                )
            elif sample.error_code == "route_released":
                route.lifecycle_state = "Released"
            if sample.status_code == 503 and config.route_mode == "existing" and route_was_existing:
                route.waiting_for_user_start = True
                route.lifecycle_state = "WaitingForUserStart"
            if (
                sample.status_code == 503
                and (route_id or config.route_mode == "shared")
                and ready_retries < config.ready_retry_limit
            ):
                ready_retries += 1
                route.ready_retries = ready_retries
                await asyncio.sleep(
                    min(_retry_after_seconds(sample.retry_after), config.max_retry_after_seconds)
                )
                continue
            if error:
                route.error = error
                return
            if not route_id and config.route_mode != "shared":
                route.error = "response did not include X-Mbox-Route-ID"
                return
            sequence += 1
            request_id = uuid.uuid4().hex
            if route.lifecycle_state == "Waking" and wake_started is not None:
                ready_at = time.monotonic()
                route.lifecycle_state = "Active"
                route.restart_duration_ms = round((ready_at - wake_started) * 1000, 2)
                route.client_wait_duration_ms = route.restart_duration_ms

    async def _run_direct_runtime(
        self,
        client: httpx.AsyncClient,
        semaphore: asyncio.Semaphore,
        rate_limiter: _RateLimiter,
        deadline: float | None,
        config: LoadTestRequest,
        route: RouteResult,
    ) -> None:
        runtime_id = route.runtime_id
        if not runtime_id:
            route.error = "direct Runtime load test is missing runtime_id"
            return
        sequence = 1
        while (
            time.monotonic() < deadline
            if deadline is not None
            else sequence <= config.requests_per_route
        ):
            if not await rate_limiter.wait(deadline):
                return
            request_id = uuid.uuid4().hex
            async with semaphore:
                sample, _, observed_runtime_id, error = await self._request_once(
                    client, config, sequence, None, request_id, runtime_id
                )
            route.requests.append(sample)
            if observed_runtime_id and observed_runtime_id != runtime_id:
                route.error = (
                    f"direct request targeted {runtime_id} but reached {observed_runtime_id}"
                )
                return
            if error:
                route.error = error
                return
            sequence += 1

    async def _request_once(
        self,
        client: httpx.AsyncClient,
        config: LoadTestRequest,
        sequence: int,
        route_id: str | None,
        request_id: str,
        direct_runtime_id: str | None,
    ) -> tuple[RequestSample, str | None, str | None, str | None]:
        agent_identifier = config.agent_slug or config.agent_id
        base_url = f"{str(config.gateway_url).rstrip('/')}/agents/{agent_identifier}"
        url = (
            f"{base_url}/runtimes/{direct_runtime_id}{config.business_path}"
            if direct_runtime_id
            else f"{base_url}{config.business_path}"
        )
        headers = {"Accept": "text/event-stream", REQUEST_ID_HEADER: request_id}
        if route_id:
            headers[ROUTE_HEADER] = route_id
        if config.api_key is not None:
            headers["Authorization"] = f"Bearer {config.api_key.get_secret_value()}"
        started = time.perf_counter()
        first_byte: float | None = None
        try:
            async with client.stream(
                "POST",
                url,
                headers=headers,
                json={"message": f"{config.message} route request {sequence}"},
            ) as response:
                body = bytearray()
                body_bytes = 0
                async for chunk in response.aiter_bytes():
                    if chunk and first_byte is None:
                        first_byte = (time.perf_counter() - started) * 1000
                    body_bytes += len(chunk)
                    if len(body) < RESPONSE_PREVIEW_LIMIT:
                        body.extend(chunk[: RESPONSE_PREVIEW_LIMIT - len(body)])
                latency = (time.perf_counter() - started) * 1000
                runtime_id = next(
                    (
                        response.headers.get(name)
                        for name in RUNTIME_HEADERS
                        if response.headers.get(name)
                    ),
                    None,
                )
                error_code = _response_error_code(body)
                sample = RequestSample(
                    sequence=sequence,
                    request_id=request_id,
                    status_code=response.status_code,
                    latency_ms=round(latency, 2),
                    first_byte_ms=round(first_byte, 2) if first_byte is not None else None,
                    retry_after=response.headers.get("Retry-After"),
                    error_code=error_code,
                    response_preview=body.decode("utf-8", errors="replace") or None,
                    response_truncated=body_bytes > RESPONSE_PREVIEW_LIMIT,
                )
                error = None
                if response.status_code >= 400 and response.status_code != 503:
                    error = f"HTTP {response.status_code}{f' {error_code}' if error_code else ''}"
                return sample, response.headers.get(ROUTE_HEADER), runtime_id, error
        except (httpx.HTTPError, TimeoutError) as exc:
            latency = (time.perf_counter() - started) * 1000
            return (
                RequestSample(
                    sequence=sequence,
                    request_id=request_id,
                    status_code=0,
                    latency_ms=round(latency, 2),
                ),
                route_id,
                None,
                f"{type(exc).__name__}: {exc}",
            )

    @staticmethod
    def _refresh_summary(snapshot: LoadTestSnapshot) -> None:
        samples = [sample for route in snapshot.routes for sample in route.requests]
        successful = [sample for sample in samples if 200 <= sample.status_code < 400]
        ended_at = snapshot.finished_at or datetime.now(timezone.utc)
        duration_seconds = max(0, (ended_at - snapshot.created_at).total_seconds())
        snapshot.duration_ms = round(duration_seconds * 1000, 2)
        measured_seconds = duration_seconds if duration_seconds > 0 else 0.001
        snapshot.throughput_rps = round(len(samples) / measured_seconds, 2) if samples else 0
        snapshot.total_requests = len(samples)
        snapshot.successful_requests = len(successful)
        snapshot.failed_requests = len(samples) - len(successful)
        snapshot.status_counts = dict(
            sorted(Counter(sample.status_code for sample in samples).items())
        )
        snapshot.unique_routes = len(
            {route.route_id for route in snapshot.routes if route.route_id}
        )
        runtime_routes: dict[str, int] = {}
        violations = 0
        for route in snapshot.routes:
            if route.runtime_id:
                runtime_routes[route.runtime_id] = runtime_routes.get(route.runtime_id, 0) + 1
            if route.error and "runtime" in route.error.lower():
                violations += 1
        violations += sum(count - 1 for count in runtime_routes.values() if count > 1)
        snapshot.observed_runtimes = len(runtime_routes)
        snapshot.one_to_one_violations = violations
        latencies = sorted(sample.latency_ms for sample in successful)
        snapshot.latency_p50_ms = _percentile(latencies, 0.50)
        snapshot.latency_p95_ms = _percentile(latencies, 0.95)
        snapshot.latency_p99_ms = _percentile(latencies, 0.99)
        snapshot.checks = _verification_checks(snapshot)
        if snapshot.state in {RunState.RUNNING, RunState.STOPPING}:
            snapshot.verification_state = VerificationState.PENDING
        elif any(check.state == VerificationState.FAILED for check in snapshot.checks):
            snapshot.verification_state = VerificationState.FAILED
        elif any(check.state == VerificationState.UNVERIFIABLE for check in snapshot.checks):
            snapshot.verification_state = VerificationState.UNVERIFIABLE
        else:
            snapshot.verification_state = VerificationState.PASSED


def _response_error_code(body: bytes | bytearray) -> str | None:
    if not body:
        return None
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    value = payload.get("error") or payload.get("code")
    return value if isinstance(value, str) else None


def _route_completed(route: RouteResult, config: LoadTestRequest) -> bool:
    if route.error is not None or not route.requests:
        return False
    if config.release_after_lifecycle:
        return route.released_verified
    return 200 <= route.requests[-1].status_code < 400


def _verification_checks(snapshot: LoadTestSnapshot) -> list[VerificationCheck]:
    if snapshot.state in {RunState.RUNNING, RunState.STOPPING}:
        return [
            VerificationCheck(
                key="running",
                name="验收执行",
                state=VerificationState.PENDING,
                detail="等待全部目标请求和集群快照完成",
            )
        ]

    config = snapshot.config
    route_ids = [route.route_id for route in snapshot.routes if route.route_id]
    runtime_ids = [route.runtime_id for route in snapshot.routes if route.runtime_id]
    completed_routes = [route for route in snapshot.routes if _route_completed(route, config)]
    target_name = (
        "Runtime" if config.route_mode == "direct"
        else "并发组" if config.route_mode == "shared"
        else "Route"
    )
    checks = [
        _check(
            "requests",
            "业务请求完成",
            len(completed_routes) == config.route_count,
            f"完成 {len(completed_routes)}/{config.route_count} 个 {target_name}",
        ),
    ]

    if config.route_mode == "direct":
        checks.append(
            _check(
                "runtime-targets",
                "指定 Runtime",
                len(runtime_ids) == config.route_count
                and len(set(runtime_ids)) == config.route_count,
                f"目标 {config.route_count}，实际 {len(set(runtime_ids))}",
            )
        )
        return checks

    if config.route_mode == "shared":
        checks.append(
            _check(
                "shared-without-route",
                "无状态共享",
                len(route_ids) == 0,
                f"服务端返回 {len(route_ids)} 个 Route ID，shared 模式应为 0",
            )
        )
        return checks

    checks.append(
        _check(
            "route-unique",
            "Route ID 唯一",
            len(route_ids) == config.route_count and len(set(route_ids)) == config.route_count,
            f"预期 {config.route_count}，实际返回 {len(route_ids)}，唯一 {len(set(route_ids))}",
        )
    )

    runtime_complete = len(runtime_ids) == config.route_count
    duplicate_runtime_count = len(runtime_ids) - len(set(runtime_ids))
    if runtime_complete:
        checks.extend(
            [
                _check(
                    "runtime-exclusive",
                    "Runtime 独占",
                    duplicate_runtime_count == 0,
                    (
                        f"观察到 {len(set(runtime_ids))} 个 Runtime，"
                        f"重复绑定 {duplicate_runtime_count}"
                    ),
                ),
                _check(
                    "runtime-sticky",
                    "同 Route Runtime 粘性",
                    not any(
                        route.error and "different runtime" in route.error.lower()
                        for route in snapshot.routes
                    ),
                    "同一 route 的后续请求未切换 Runtime",
                ),
            ]
        )
    else:
        detail = (
            f"只获得 {len(runtime_ids)}/{config.route_count} 个 Runtime ID；"
            "真实 Agent 未返回测试 Runtime Header 时无法验证"
        )
        checks.extend(
            [
                _unverifiable("runtime-exclusive", "Runtime 独占", detail),
                _unverifiable("runtime-sticky", "同 Route Runtime 粘性", detail),
            ]
        )
    return checks



def _check(key: str, name: str, passed: bool, detail: str) -> VerificationCheck:
    return VerificationCheck(
        key=key,
        name=name,
        state=VerificationState.PASSED if passed else VerificationState.FAILED,
        detail=detail,
    )


def _unverifiable(key: str, name: str, detail: str) -> VerificationCheck:
    return VerificationCheck(
        key=key,
        name=name,
        state=VerificationState.UNVERIFIABLE,
        detail=detail,
    )


def _retry_after_seconds(value: str | None) -> float:
    if value is None:
        return 1.0
    try:
        return max(0.1, float(value))
    except ValueError:
        return 1.0


class _RateLimiter:
    def __init__(self, requests_per_second: float | None) -> None:
        self._interval = 1 / requests_per_second if requests_per_second else 0
        self._next_slot = 0.0
        self._lock = asyncio.Lock()

    async def wait(self, deadline: float | None) -> bool:
        if self._interval == 0:
            return deadline is None or time.monotonic() < deadline
        async with self._lock:
            now = time.monotonic()
            slot = max(now, self._next_slot)
            if deadline is not None and slot >= deadline:
                return False
            self._next_slot = slot + self._interval
        delay = slot - now
        if delay > 0:
            await asyncio.sleep(delay)
        return deadline is None or time.monotonic() < deadline


def _percentile(values: list[float], quantile: float) -> float | None:
    if not values:
        return None
    index = max(0, math.ceil(len(values) * quantile) - 1)
    return round(values[index], 2)
