import httpx

from mboxmonitor.platform import PlatformAPIError, PlatformLifecycleClient


def client_for(handler) -> PlatformLifecycleClient:
    transport = httpx.MockTransport(handler)
    return PlatformLifecycleClient(
        "http://platform.test:8091",
        "secret-token",
        actor="mboxmonitor-test",
        client_factory=lambda: httpx.AsyncClient(transport=transport),
    )


async def test_runtime_and_route_actions_use_authenticated_platform_contract() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            202,
            json={
                "operation_id": "op-1",
                "target_id": "target",
                "target_state": "Stopped",
                "phase": "Accepted",
            },
        )

    client = client_for(handler)
    await client.runtime_action("rt/unsafe", "stop")
    await client.route_action("route/unsafe", "release")
    await client.agent_serving_action("ag/unsafe", "offline")

    assert requests[0].url.raw_path == b"/internal/runtimes/rt%2Funsafe/stop"
    assert requests[0].headers["Authorization"] == "Bearer secret-token"
    assert requests[0].headers["X-Mbox-Actor"] == "mboxmonitor-test"
    assert requests[1].method == "DELETE"
    assert requests[1].url.raw_path == b"/internal/routes/route%2Funsafe"
    assert requests[2].url.raw_path == b"/internal/agents/ag%2Funsafe/offline"


async def test_publish_agent_uses_platform_publish_contract() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            201,
            json={
                "agent_id": "a" * 32,
                "worker_pool_id": "wp-agent-runtime",
                "serving_state": "Offline",
                "runtime_state": "Running",
            },
        )

    client = client_for(handler)
    result = await client.publish_agent(
        "a" * 32,
        "wp-agent-runtime",
        agent_name="客服智能体",
        agent_slug="customer-service",
    )

    assert result["serving_state"] == "Offline"
    assert seen[0].method == "POST"
    assert seen[0].url.raw_path == b"/v1/agents/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/publish"
    assert seen[0].content.decode() == (
        '{"worker_pool_id":"wp-agent-runtime","agent_slug":"customer-service","agent_name":"客服智能体",'
        '"runtime_allocation_mode":"shared","runtime_replicas":0}'
    )
    await client.agent_by_slug("customer-service")
    assert seen[1].url.raw_path == b"/v1/agents/slugs/customer-service"


async def test_publish_version_and_revision_traffic_use_platform_contract() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"updated": True})

    client = client_for(handler)
    agent_id = "a" * 32
    await client.publish_agent(
        agent_id,
        "wp-agent-runtime",
        version="V2",
        image="agent-demo:v2",
        runtime_spec="agent-demo-v2",
        runtime_replicas=3,
        agent_slug="customer-service",
    )
    await client.update_revision_traffic(
        agent_id,
        [
            {"version": "V1", "traffic_weight": 30},
            {"version": "V2", "traffic_weight": 70},
        ],
    )

    assert seen[0].method == "POST"
    assert b'"version":"V2"' in seen[0].content
    assert b'"revision_id"' not in seen[0].content
    assert b'"runtime_spec":"agent-demo-v2"' in seen[0].content
    assert b'"runtime_replicas":3' in seen[0].content
    assert seen[1].method == "PUT"
    assert seen[1].url.raw_path.endswith(b"/revisions/traffic")
    assert b'"revision_id"' not in seen[1].content
    assert b'"traffic_weight":70' in seen[1].content


async def test_statistics_requires_one_target_and_passes_run_id() -> None:
    seen_query = ""

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal seen_query
        seen_query = request.url.query.decode()
        return httpx.Response(200, json={"schema_version": "v1", "record": {}})

    client = client_for(handler)
    result = await client.statistics(route_id="route-1", run_id="run-1")

    assert result["schema_version"] == "v1"
    assert "route_id=route-1" in seen_query
    assert "run_id=run-1" in seen_query

    try:
        await client.statistics(route_id="route-1", runtime_id="rt-1")
    except ValueError as exc:
        assert "exactly one" in str(exc)
    else:
        raise AssertionError("expected statistics target validation")


async def test_platform_error_code_is_preserved_without_response_body_leak() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(409, json={"error": "route_dormant", "secret": "do-not-leak"})

    client = client_for(handler)
    try:
        await client.route_action("route-1", "wake")
    except PlatformAPIError as exc:
        assert exc.status_code == 409
        assert exc.code == "route_dormant"
        assert "do-not-leak" not in str(exc)
    else:
        raise AssertionError("expected PlatformAPIError")


async def test_batch_runtime_deletion_contract_uses_idempotency_header() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(202, json={"operation_id": "op-delete", "phase": "Pending"})

    client = client_for(handler)
    await client.preview_runtime_deletion("ag/test")
    await client.create_runtime_deletion(
        "ag/test",
        {
            "confirm_agent_id": "ag/test",
            "confirm_runtime_count": 2,
            "mode": "permanent",
            "release_routes": True,
            "idempotency_key": "idem-123456",
        },
        "idem-123456",
    )
    await client.runtime_deletion("ag/test")
    await client.retry_runtime_deletion("ag/test")

    assert requests[0].url.raw_path == b"/v1/agents/ag%2Ftest/runtimes/deletions/preview"
    assert requests[1].headers["Idempotency-Key"] == "idem-123456"
    assert requests[1].url.raw_path == b"/v1/agents/ag%2Ftest/runtimes/deletions"
    assert requests[2].url.raw_path == b"/v1/agents/ag%2Ftest/runtimes/deletions"
    assert requests[3].url.raw_path == (
        b"/v1/agents/ag%2Ftest/runtimes/deletions:retry"
    )


async def test_complete_agent_deletion_contract_uses_agent_state() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            202,
            json={"operation_id": "op-agent-delete", "phase": "Pending"},
        )

    client = client_for(handler)
    await client.create_agent_deletion(
        "ag/test",
        {
            "confirm_agent_id": "ag/test",
            "release_routes": True,
        },
    )
    await client.agent_deletion("ag/test")
    await client.retry_agent_deletion("ag/test")

    assert requests[0].method == "DELETE"
    assert "Idempotency-Key" not in requests[0].headers
    assert requests[0].url.raw_path == b"/v1/agents/ag%2Ftest"
    assert requests[1].url.raw_path == b"/v1/agents/ag%2Ftest/deletions"
    assert requests[2].url.raw_path == b"/v1/agents/ag%2Ftest/deletions"
    assert requests[3].url.raw_path == b"/v1/agents/ag%2Ftest/deletions:retry?expected_retry_generation=0"


async def test_agent_offline_restore_contract_has_explicit_policy_and_operation_query() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(202 if request.method == "POST" else 200, json={
            "operation_id": "op-lifecycle", "phase": "Pending"
        })

    client = client_for(handler)
    await client.agent_status("ag/test")
    await client.preview_agent_offline("ag/test")
    await client.create_agent_offline(
        "ag/test",
        {"mode": "force", "runtime_action": "stop"},
    )
    await client.create_agent_restore(
        "ag/test", {}
    )
    await client.agent_operation("ag/test")

    assert [request.url.raw_path for request in requests] == [
        b"/v1/agents/ag%2Ftest",
        b"/v1/agents/ag%2Ftest/offline/preview",
        b"/v1/agents/ag%2Ftest/offline",
        b"/v1/agents/ag%2Ftest/restore",
        b"/v1/agents/ag%2Ftest/operations",
    ]
    assert "Idempotency-Key" not in requests[2].headers
    assert b'"mode":"force"' in requests[2].content
    assert b'"runtime_action":"stop"' in requests[2].content
    assert "Idempotency-Key" not in requests[3].headers


async def test_gateway_client_omits_authorization_without_token() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            202,
            json={
                "operation_id": "op-agent",
                "target_id": "ag-test",
                "target_state": "Online",
                "phase": "Accepted",
            },
        )

    client = PlatformLifecycleClient(
        "http://gateway.test",
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    await client.agent_serving_action("ag-test", "online")

    assert "Authorization" not in seen[0].headers
    assert seen[0].url.raw_path == b"/internal/agents/ag-test/online"
