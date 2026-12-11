import asyncio
import time
from datetime import datetime, timezone

import httpx

from mboxmonitor.loadtest import LoadTestManager, _RateLimiter
from mboxmonitor.models import (
    ClusterSnapshot,
    LoadTestRequest,
    RunState,
    RuntimeView,
    VerificationState,
    WorkerView,
)
from mboxmonitor.storage import SQLiteStore


async def wait_for_completion(manager: LoadTestManager, run_id: str) -> None:
    for _ in range(100):
        snapshot = manager.get(run_id)
        if snapshot and snapshot.state != RunState.RUNNING:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("load test did not complete")


async def test_rate_limiter_does_not_wait_past_deadline() -> None:
    limiter = _RateLimiter(0.1)
    deadline = time.monotonic() + 0.05

    assert await limiter.wait(deadline)
    assert not await limiter.wait(deadline)


def test_business_path_rejects_internal_and_traversal_paths() -> None:
    for path in ("/internal/status", "/api/../internal", "/api/%2e%2e/internal"):
        try:
            LoadTestRequest(
                gateway_url="http://gateway.test",
                agent_id="ag-test",
                business_path=path,
            )
        except ValueError:
            continue
        raise AssertionError(f"unsafe business path was accepted: {path}")


async def test_direct_runtime_load_test_does_not_require_route_and_forwards_api_key() -> None:
    observed: list[tuple[str, str | None, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        runtime_id = request.url.path.split("/runtimes/", 1)[1].split("/", 1)[0]
        observed.append(
            (
                request.url.path,
                request.headers.get("X-Mbox-Route-ID"),
                request.headers.get("Authorization"),
            )
        )
        return httpx.Response(
            200,
            headers={"X-Mbox-Runtime-ID": runtime_id},
            content=b'data: {"answer":"hello"}\n\n',
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            agent_slug="customer-service",
            business_path="/api/apps/chat-messages",
            route_mode="direct",
            runtime_ids=["rt-one", "rt-two"],
            requests_per_route=1,
            concurrency=2,
            api_key="secret-key",
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    assert result.state == RunState.COMPLETED
    assert {route.runtime_id for route in result.routes} == {"rt-one", "rt-two"}
    assert all(route.route_id is None for route in result.routes)
    assert all(route.requests[0].response_preview for route in result.routes)
    assert result.verification_state == VerificationState.PASSED
    assert {path for path, _, _ in observed} == {
        "/agents/customer-service/runtimes/rt-one/api/apps/chat-messages",
        "/agents/customer-service/runtimes/rt-two/api/apps/chat-messages",
    }
    assert all(route_header is None for _, route_header, _ in observed)
    assert all(auth == "Bearer secret-key" for _, _, auth in observed)
    assert "api_key" not in result.model_dump(mode="json")["config"]


async def test_shared_load_test_succeeds_without_route_header() -> None:
    observed_routes: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        observed_routes.append(request.headers.get("X-Mbox-Route-ID"))
        return httpx.Response(200, content=b"shared response")

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            route_mode="shared",
            route_count=2,
            requests_per_route=2,
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    assert result.verification_state == VerificationState.PASSED
    assert all(route.route_id is None and route.error is None for route in result.routes)
    assert observed_routes == [None, None, None, None]


async def test_load_test_uses_configured_business_path() -> None:
    observed_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        observed_paths.append(request.url.path)
        return httpx.Response(
            200,
            headers={"X-Mbox-Route-ID": "route-1"},
            content=b"ok",
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    run = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            agent_slug="customer-service",
            business_path="/api/apps/chat-messages",
            route_count=1,
            requests_per_route=1,
        )
    )
    await wait_for_completion(manager, run.id)
    assert observed_paths == ["/agents/customer-service/api/apps/chat-messages"]


async def test_running_load_test_must_stop_before_deletion(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    manager = LoadTestManager(store=store)
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            route_count=1,
            requests_per_route=1,
        )
    )

    try:
        await manager.delete(started.id)
    except ValueError as exc:
        assert "must be stopped" in str(exc)
    else:
        raise AssertionError("running load test deletion should fail")

    stopped = await manager.stop(started.id)
    assert stopped is not None
    assert stopped.state == RunState.STOPPED
    assert await manager.delete(started.id) is True
    assert manager.get(started.id) is None
    assert store.load_runs() == []


async def test_distinct_routes_reuse_their_runtime() -> None:
    next_route = 0
    route_runtimes: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_route
        route_id = request.headers.get("X-Mbox-Route-ID")
        if route_id is None:
            next_route += 1
            route_id = f"route-{next_route}"
            route_runtimes[route_id] = f"runtime-{next_route}"
        return httpx.Response(
            200,
            headers={
                "X-Mbox-Route-ID": route_id,
                "X-Mbox-Test-Runtime-ID": route_runtimes[route_id],
            },
            content=b"stream body",
        )

    transport = httpx.MockTransport(handler)

    async def cluster_snapshot(namespace: str) -> ClusterSnapshot:
        runtimes = [
            RuntimeView(
                runtime_id=f"runtime-{index}",
                worker_pod="worker-a" if index <= 5 else "worker-b",
            )
            for index in range(1, 7)
        ]
        return ClusterSnapshot(
            collected_at=datetime.now(timezone.utc),
            context="kind-mbox",
            namespace=namespace,
            runtimes=runtimes,
            workers=[
                WorkerView(name="worker-a", ready="2/2", runtime_count=5),
                WorkerView(name="worker-b", ready="2/2", runtime_count=1),
            ],
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(transport=transport, timeout=timeout),
        cluster_snapshot_provider=cluster_snapshot,
    )
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            route_count=6,
            requests_per_route=2,
            concurrency=6,
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    assert result.state == RunState.COMPLETED
    assert result.unique_routes == 6
    assert result.observed_runtimes == 6
    assert result.one_to_one_violations == 0
    assert result.verification_state == VerificationState.PASSED
    assert all(check.state == VerificationState.PASSED for check in result.checks)
    assert result.status_counts == {200: 12}
    assert result.latency_p99_ms is not None
    assert result.throughput_rps > 0
    assert result.successful_requests == 12
    assert all(len(route.requests) == 2 for route in result.routes)


async def test_503_retries_with_the_returned_route_id() -> None:
    attempts = 0
    request_ids: list[str] = []
    route_headers: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        request_ids.append(request.headers["X-Mbox-Request-ID"])
        route_headers.append(request.headers.get("X-Mbox-Route-ID"))
        route_id = request.headers.get("X-Mbox-Route-ID") or "route-waiting"
        if attempts == 1:
            return httpx.Response(
                503,
                headers={"X-Mbox-Route-ID": route_id, "Retry-After": "0.01"},
            )
        assert request.headers["X-Mbox-Route-ID"] == route_id
        return httpx.Response(
            200,
            headers={
                "X-Mbox-Route-ID": route_id,
                "X-Mbox-Test-Runtime-ID": "runtime-ready",
            },
            content=b"ready",
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            route_mode="create",
            route_count=1,
            requests_per_route=1,
            concurrency=1,
            max_retry_after_seconds=0.1,
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    assert result.state == RunState.COMPLETED
    assert result.routes[0].ready_retries == 1
    assert result.routes[0].route_id == "route-waiting"
    assert result.successful_requests == 1
    assert result.failed_requests == 1
    assert len(set(request_ids)) == 1
    assert route_headers == [None, "route-waiting"]
    route = result.routes[0]
    assert route.route_create_requested_at is not None
    assert route.first_503_at is not None
    assert route.runtime_assigned_at is not None
    assert route.runtime_ready_at is not None
    assert route.client_wait_duration_ms is not None


async def test_existing_stopped_runtime_waits_for_explicit_start() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Mbox-Route-ID"] == "route-stopped"
        return httpx.Response(
            503,
            headers={"X-Mbox-Route-ID": "route-stopped", "Retry-After": "1"},
            json={"error": "runtime_stopped"},
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            route_mode="existing",
            route_ids=["route-stopped"],
            requests_per_route=1,
            ready_retry_limit=0,
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    route = result.routes[0]
    assert route.error is None
    assert route.waiting_for_user_start
    assert route.lifecycle_state == "WaitingForUserStart"
    assert route.first_503_at is not None
    assert route.runtime_ready_at is None


async def test_route_recovery_reuses_request_id_and_accepts_replacement_runtime() -> None:
    attempts = 0
    request_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        request_ids.append(request.headers["X-Mbox-Request-ID"])
        route_id = request.headers.get("X-Mbox-Route-ID") or "route-recovery"
        if attempts == 1:
            return httpx.Response(
                200,
                headers={
                    "X-Mbox-Route-ID": route_id,
                    "X-Mbox-Test-Runtime-ID": "runtime-old",
                },
                content=b"ready",
            )
        if attempts == 2:
            return httpx.Response(
                503,
                headers={"X-Mbox-Route-ID": route_id, "Retry-After": "0.01"},
                json={"error": "route_recovering"},
            )
        return httpx.Response(
            200,
            headers={
                "X-Mbox-Route-ID": route_id,
                "X-Mbox-Test-Runtime-ID": "runtime-new",
            },
            content=b"recovered",
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            route_count=1,
            requests_per_route=2,
            max_retry_after_seconds=0.1,
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    route = result.routes[0]
    assert route.error is None
    assert route.runtime_id == "runtime-new"
    assert route.previous_runtime_ids == ["runtime-old"]
    assert route.recovery_state == "Bound"
    assert [event.state for event in route.recovery_events] == ["Recovering", "Bound"]
    assert request_ids[0] != request_ids[1]
    assert request_ids[1] == request_ids[2]


async def test_terminal_route_recovery_errors_do_not_create_a_new_route() -> None:
    for error_code, expected_state in [
        ("route_runtime_lost", "Lost"),
        ("route_expired", "Expired"),
    ]:
        seen_routes: list[str | None] = []

        def handler(
            request: httpx.Request,
            seen: list[str | None] = seen_routes,
            terminal_error: str = error_code,
        ) -> httpx.Response:
            seen.append(request.headers.get("X-Mbox-Route-ID"))
            route_id = request.headers.get("X-Mbox-Route-ID") or "route-terminal"
            if len(seen) == 1:
                return httpx.Response(
                    200,
                    headers={
                        "X-Mbox-Route-ID": route_id,
                        "X-Mbox-Test-Runtime-ID": "runtime-old",
                    },
                    content=b"ready",
                )
            return httpx.Response(
                410,
                headers={"X-Mbox-Route-ID": route_id},
                json={"error": terminal_error},
            )

        manager = LoadTestManager(
            client_factory=lambda timeout: httpx.AsyncClient(
                transport=httpx.MockTransport(handler), timeout=timeout
            )
        )
        started = manager.start(
            LoadTestRequest(
                gateway_url="http://gateway.test",
                agent_id="ag-test",
                route_count=1,
                requests_per_route=2,
            )
        )
        await wait_for_completion(manager, started.id)

        result = manager.get(started.id)
        assert result is not None
        route = result.routes[0]
        assert route.route_id == "route-terminal"
        assert route.recovery_state == expected_state
        assert route.error == f"HTTP 410 {error_code}"
        assert seen_routes == [None, "route-terminal"]


async def test_existing_route_is_sent_on_every_request_without_lifecycle_writes() -> None:
    class FakePlatform:
        def __init__(self) -> None:
            self.actions: list[tuple[str, str]] = []

        async def route_action(self, route_id: str, action: str) -> dict[str, str]:
            self.actions.append((route_id, action))
            return {
                "operation_id": f"op-{action}",
                "target_id": route_id,
                "target_state": "Dormant" if action == "dormant" else "Released",
                "phase": "Accepted",
            }

        async def statistics(self, **_: str) -> dict[str, object]:
            return {"record": {"state": "Dormant"}}

    attempts = 0
    observed_route_headers: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        route_id = request.headers.get("X-Mbox-Route-ID")
        observed_route_headers.append(route_id)
        if attempts <= 2:
            return httpx.Response(
                200,
                headers={
                    "X-Mbox-Route-ID": "route-lifecycle",
                    "X-Mbox-Test-Runtime-ID": "runtime-original",
                },
                content=b"active",
            )
        return httpx.Response(410, json={"error": "route_released"})

    platform = FakePlatform()
    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        ),
        platform_client=platform,
    )
    started = manager.start(
            LoadTestRequest(
                gateway_url="http://gateway.test",
                agent_id="ag-test",
                route_ids=["route-lifecycle"],
                requests_per_route=2,
                max_retry_after_seconds=0.1,
        )
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    route = result.routes[0]
    assert route.runtime_id == "runtime-original"
    assert route.lifecycle_state is None
    assert route.released_verified is False
    assert route.error is None
    assert platform.actions == []
    assert observed_route_headers == ["route-lifecycle", "route-lifecycle"]
    requests_check = next(check for check in result.checks if check.key == "requests")
    assert requests_check.state == VerificationState.PASSED


async def test_missing_runtime_header_is_unverifiable_not_passed() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"X-Mbox-Route-ID": "route-1"}, content=b"ok")

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(gateway_url="http://gateway.test", agent_id="ag-test", route_count=1)
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    assert result.one_to_one_violations == 0
    assert result.verification_state == VerificationState.UNVERIFIABLE
    runtime_check = next(check for check in result.checks if check.key == "runtime-exclusive")
    assert runtime_check.state == VerificationState.UNVERIFIABLE


async def test_shared_runtime_fails_exclusive_check() -> None:
    next_route = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal next_route
        route_id = request.headers.get("X-Mbox-Route-ID")
        if route_id is None:
            next_route += 1
            route_id = f"route-{next_route}"
        return httpx.Response(
            200,
            headers={
                "X-Mbox-Route-ID": route_id,
                "X-Mbox-Test-Runtime-ID": "shared-runtime",
            },
            content=b"ok",
        )

    manager = LoadTestManager(
        client_factory=lambda timeout: httpx.AsyncClient(
            transport=httpx.MockTransport(handler), timeout=timeout
        )
    )
    started = manager.start(
        LoadTestRequest(gateway_url="http://gateway.test", agent_id="ag-test", route_count=2)
    )
    await wait_for_completion(manager, started.id)

    result = manager.get(started.id)
    assert result is not None
    assert result.one_to_one_violations == 1
    assert result.verification_state == VerificationState.FAILED
    runtime_check = next(check for check in result.checks if check.key == "runtime-exclusive")
    assert runtime_check.state == VerificationState.FAILED
