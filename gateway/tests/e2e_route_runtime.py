#!/usr/bin/env python3
"""Acceptance checks for Gateway backed by a real MagicBox Platform deployment."""

from __future__ import annotations

import hashlib
import http.client
import json
import math
import os
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable
from urllib.parse import SplitResult, urlsplit


GATEWAY = urlsplit(os.environ.get("GATEWAY_URL", "http://127.0.0.1:19080"))
AGENT_ID = os.environ.get("AGENT_ID", "ag-mock-acceptance")
ROUTE_COUNT_OVERRIDE = os.environ.get("ROUTE_COUNT")
ROUTE_DEADLINE_SECONDS = float(os.environ.get("ROUTE_DEADLINE_SECONDS", "120"))
REQUEST_TIMEOUT_SECONDS = float(os.environ.get("REQUEST_TIMEOUT_SECONDS", "40"))
EXPECTED_WORKER_PODS_OVERRIDE = os.environ.get("EXPECTED_WORKER_PODS")
GATEWAY_NAMESPACE = os.environ.get("GATEWAY_NAMESPACE", "mboxgateway-system")
WORKER_NAMESPACE = os.environ.get("WORKER_NAMESPACE", "mbox-acceptance")
WORKER_POOL = os.environ.get("WORKER_POOL", "wp-mock-acceptance")
AGENT_REVISION = os.environ.get("AGENT_REVISION", "rev-agent-mock-acceptance-v1")
PLATFORM_NAMESPACE = os.environ.get("PLATFORM_NAMESPACE", "mboxplatform-system")
KUBECTL = os.environ.get("KUBECTL", "kubectl")


def enabled(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.lower() in {"1", "true", "yes", "on"}


def digest_id(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


REQUIRE_PROVISIONING_503 = enabled("REQUIRE_PROVISIONING_503", False)
VERIFY_KUBERNETES = enabled("VERIFY_KUBERNETES", True)
VERIFY_DORMANT_ROUTE = enabled("VERIFY_DORMANT_ROUTE", False)
VERIFY_RUNTIME_CONTROL = enabled("VERIFY_RUNTIME_CONTROL", VERIFY_DORMANT_ROUTE)
VERIFY_RELEASED_ROUTE = enabled("VERIFY_RELEASED_ROUTE", False)
DORMANT_WAIT_SECONDS = float(os.environ.get("DORMANT_WAIT_SECONDS", "0"))
ROUTE_RELEASE_COMMAND_JSON = os.environ.get("ROUTE_RELEASE_COMMAND_JSON", "")
RUNTIME_STOP_COMMAND_JSON = os.environ.get("RUNTIME_STOP_COMMAND_JSON", "")
RUNTIME_START_COMMAND_JSON = os.environ.get("RUNTIME_START_COMMAND_JSON", "")
RELEASED_ERROR_CODE = os.environ.get("RELEASED_ERROR_CODE", "route_released")
RUN_ID = os.environ.get("RUN_ID", uuid.uuid4().hex)
RUN_STARTED_AT = datetime.now(timezone.utc)
REQUEST_RESULTS: list[dict[str, object]] = []


@dataclass(frozen=True)
class RouteResult:
    route_id: str
    runtime_id: str
    saw_provisioning: bool
    retry_count: int = 0


@dataclass(frozen=True)
class CapacityPlan:
    route_count: int
    expected_worker_pods: int
    max_runtimes_per_pod: int
    baseline_runtimes: int
    max_replicas: int


class RouteTracker:
    def __init__(self) -> None:
        self.route_ids: list[str] = []
        self.runtime_ids: set[str] = set()
        self.route_runtimes: dict[str, str] = {}
        self.route_retry_counts: dict[str, int] = {}
        self.lifecycle_results: list[dict[str, object]] = []

    def record_route(self, route_id: str) -> None:
        if route_id not in self.route_ids:
            self.route_ids.append(route_id)

    def record_result(self, result: RouteResult) -> None:
        self.record_route(result.route_id)
        self.runtime_ids.add(result.runtime_id)
        self.route_runtimes[result.route_id] = result.runtime_id
        self.route_retry_counts[result.route_id] = max(
            result.retry_count,
            self.route_retry_counts.get(result.route_id, 0),
        )

    def runtime_for(self, route_id: str) -> str:
        runtime_id = self.route_runtimes.get(route_id)
        if not runtime_id:
            raise AssertionError(f"no Runtime was observed for Route {route_id}")
        return runtime_id

    def record_lifecycle(self, result: dict[str, object]) -> None:
        self.lifecycle_results.append(result)


def connection(target: SplitResult) -> http.client.HTTPConnection:
    if target.scheme != "http":
        raise AssertionError("GATEWAY_URL must use http for this isolated acceptance test")
    return http.client.HTTPConnection(
        target.hostname,
        target.port or 80,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )


def request(
    route_id: str | None = None,
    *,
    retry_count: int = 0,
    scenario: str = "route-runtime",
) -> tuple[int, dict[str, str], bytes]:
    client = connection(GATEWAY)
    path = f"/agents/{AGENT_ID}/api/stream"
    headers = {
        "Accept": "text/event-stream",
        "Authorization": "Bearer route-runtime-acceptance",
        "Content-Type": "application/json",
    }
    if route_id:
        headers["X-Mbox-Route-ID"] = route_id
    requested_at = datetime.now(timezone.utc)
    started = time.perf_counter()
    client.request(
        "POST",
        path,
        body=json.dumps({"message": "route runtime acceptance"}).encode(),
        headers=headers,
    )
    response = client.getresponse()
    first_chunk = response.read(1)
    first_byte_at = time.perf_counter()
    response_body = first_chunk + response.read()
    completed_at = time.perf_counter()
    result = (
        response.status,
        {name.lower(): value for name, value in response.getheaders()},
        response_body,
    )
    REQUEST_RESULTS.append(
        {
            "run_id": RUN_ID,
            "scenario": scenario,
            "requested_at": requested_at.isoformat(),
            "status_code": response.status,
            "first_byte_ms": round((first_byte_at - started) * 1000, 3),
            "response_duration_ms": round((completed_at - started) * 1000, 3),
            "retry_count": retry_count,
        }
    )
    client.close()
    return result


def decode_error(body: bytes) -> str:
    try:
        value = json.loads(body)
    except json.JSONDecodeError as error:
        raise AssertionError(f"response is not JSON: {body!r}") from error
    if not isinstance(value, dict) or not isinstance(value.get("error"), str):
        raise AssertionError(f"response has no error code: {value!r}")
    return value["error"]


def resolve_route(
    existing_route: str | None = None,
    on_route: Callable[[str], None] | None = None,
    scenario: str = "route-runtime",
) -> RouteResult:
    route_id = existing_route
    saw_provisioning = False
    retry_count = 0
    deadline = time.monotonic() + ROUTE_DEADLINE_SECONDS
    while time.monotonic() < deadline:
        status, headers, body = request(
            route_id,
            retry_count=retry_count,
            scenario=scenario,
        )
        response_route = headers.get("x-mbox-route-id")
        if not response_route:
            raise AssertionError(f"status {status} did not include X-Mbox-Route-ID")
        if route_id and response_route != route_id:
            raise AssertionError(f"route changed from {route_id!r} to {response_route!r}")
        route_id = response_route
        if on_route is not None:
            on_route(route_id)
        if status == 503:
            saw_provisioning = True
            wait_error = decode_error(body)
            if wait_error not in {
                "runtime_provisioning",
                "runtime_stopped",
                "route_recovering",
            }:
                raise AssertionError(f"unexpected waiting response: {body!r}")
            retry_after = headers.get("retry-after")
            if not retry_after or float(retry_after) <= 0:
                raise AssertionError(f"invalid Retry-After: {retry_after!r}")
            retry_count += 1
            time.sleep(min(float(retry_after), 2.0))
            continue
        if status != 200:
            raise AssertionError(f"route request returned {status}: {body!r}")
        runtime_id = headers.get("x-mbox-test-runtime-id")
        if not runtime_id:
            raise AssertionError("MagicBox Manager Agent Mock did not return X-Mbox-Test-Runtime-ID")
        if b"route runtime acceptance" not in body:
            raise AssertionError(f"unexpected Agent Mock response: {body!r}")
        return RouteResult(route_id, runtime_id, saw_provisioning, retry_count)
    raise AssertionError(f"route {route_id!r} was not ready before the acceptance deadline")


def kubectl(*arguments: str) -> str:
    result = subprocess.run(
        [KUBECTL, *arguments],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def kubectl_json(*arguments: str) -> dict:
    output = kubectl(*arguments, "--output", "json")
    try:
        value = json.loads(output)
    except json.JSONDecodeError as error:
        raise AssertionError(f"kubectl returned invalid JSON for {' '.join(arguments)}") from error
    if not isinstance(value, dict):
        raise AssertionError(f"kubectl returned non-object JSON for {' '.join(arguments)}")
    return value


def ready_condition(resource: dict) -> bool:
    return any(
        condition.get("type") == "Ready" and condition.get("status") == "True"
        for condition in resource.get("status", {}).get("conditions", [])
    )


def derive_capacity_plan(worker_pool: dict, agent: dict) -> CapacityPlan:
    spec = worker_pool.get("spec", {})
    capacity = spec.get("capacity", {})
    max_per_pod = int(capacity.get("maxRuntimesPerPod", 0))
    min_replicas = int(spec.get("minReplicas", 0))
    max_replicas = int(spec.get("maxReplicas", 0))
    baseline = sum(
        int(target.get("replicas", 0))
        for target in agent.get("spec", {}).get("revisions", [])
    )
    if max_per_pod <= 0 or min_replicas <= 0 or max_replicas < min_replicas:
        raise AssertionError(
            f"WorkerPool {WORKER_POOL} has invalid capacity/replica settings"
        )
    available = max_replicas * max_per_pod - baseline
    if available < 1:
        raise AssertionError(
            f"WorkerPool {WORKER_POOL} has no capacity for an exclusive Route Runtime: "
            f"max={max_replicas * max_per_pod}, baseline={baseline}"
        )
    route_count = int(ROUTE_COUNT_OVERRIDE) if ROUTE_COUNT_OVERRIDE else min(3, available)
    if route_count < 1 or route_count > available:
        raise AssertionError(
            f"ROUTE_COUNT={route_count} exceeds available exclusive capacity {available}"
        )
    expected = min(
        max_replicas,
        max(min_replicas, math.ceil((baseline + route_count) / max_per_pod)),
    )
    if EXPECTED_WORKER_PODS_OVERRIDE:
        expected = int(EXPECTED_WORKER_PODS_OVERRIDE)
        if expected < min_replicas or expected > max_replicas:
            raise AssertionError(
                f"EXPECTED_WORKER_PODS={expected} is outside {min_replicas}..{max_replicas}"
            )
    return CapacityPlan(route_count, expected, max_per_pod, baseline, max_replicas)


def preflight() -> tuple[str, CapacityPlan, set[str]]:
    if not ROUTE_RELEASE_COMMAND_JSON:
        raise AssertionError(
            "ROUTE_RELEASE_COMMAND_JSON is required so every test Route is explicitly released"
        )
    release_command("preflight-route", "preflight-runtime")
    if VERIFY_RUNTIME_CONTROL:
        runtime_control_command("stop", "preflight-runtime", "preflight-route")
        runtime_control_command("start", "preflight-runtime", "preflight-route")
        if DORMANT_WAIT_SECONDS <= 0:
            raise AssertionError(
                "DORMANT_WAIT_SECONDS is required when VERIFY_RUNTIME_CONTROL is enabled"
            )
    context = kubectl("config", "current-context")
    if not context:
        raise AssertionError("kubectl has no current context")
    for namespace in (GATEWAY_NAMESPACE, PLATFORM_NAMESPACE, WORKER_NAMESPACE):
        kubectl("get", "namespace", namespace)
    for crd in (
        "workerpools.platform.mbox.local",
        "agentrevisions.platform.mbox.local",
        "agents.platform.mbox.local",
        "agentruntimes.platform.mbox.local",
    ):
        kubectl("get", "crd", crd)
    worker_pool = kubectl_json("get", "workerpool", WORKER_POOL)
    revision = kubectl_json("get", "agentrevision", AGENT_REVISION)
    agent = kubectl_json("get", "agent", AGENT_ID)
    agent_spec = agent.get("spec", {})
    revision_names = {
        target.get("revisionRef") for target in agent_spec.get("revisions", [])
    }
    if agent_spec.get("workerPoolRef") != WORKER_POOL:
        raise AssertionError(
            f"Agent {AGENT_ID} references {agent_spec.get('workerPoolRef')!r}, "
            f"expected {WORKER_POOL!r}"
        )
    if AGENT_REVISION not in revision_names:
        raise AssertionError(f"Agent {AGENT_ID} does not reference {AGENT_REVISION}")
    if revision.get("spec", {}).get("agentRef") != AGENT_ID:
        raise AssertionError(f"AgentRevision {AGENT_REVISION} does not belong to {AGENT_ID}")
    endpoints = revision.get("spec", {}).get("businessEndpoints", [])
    expected_path = f"/agents/{AGENT_ID}/api/stream"
    if not any(
        endpoint.get("platformPath") == expected_path
        and "POST" in endpoint.get("methods", [])
        for endpoint in endpoints
    ):
        raise AssertionError(
            f"AgentRevision {AGENT_REVISION} does not expose POST {expected_path}"
        )
    if not ready_condition(agent):
        reason = next(
            (
                condition.get("reason", "unknown")
                for condition in agent.get("status", {}).get("conditions", [])
                if condition.get("type") == "Ready"
            ),
            "missing Ready condition",
        )
        raise AssertionError(f"Agent {AGENT_ID} is not Ready: {reason}")
    all_runtimes = kubectl_json(
        "get",
        "agentruntimes",
        "--selector",
        f"platform.mbox.local/agent={AGENT_ID}",
    ).get("items", [])
    baseline_routes = {
        item.get("metadata", {}).get("name", "")
        for item in all_runtimes
        if item.get("spec", {}).get("allocationMode") == "Route"
    }
    plan = derive_capacity_plan(worker_pool, agent)
    pool_runtimes = [
        item
        for item in all_runtimes
        if item.get("spec", {}).get("allocationMode") in (None, "", "Pool")
    ]
    unhealthy = [
        item.get("metadata", {}).get("name", "?")
        for item in pool_runtimes
        if item.get("status", {}).get("phase") != "Running"
    ]
    if len(pool_runtimes) != plan.baseline_runtimes or unhealthy:
        raise AssertionError(
            f"Agent {AGENT_ID} baseline Runtimes are not healthy: "
            f"count={len(pool_runtimes)}, expected={plan.baseline_runtimes}, "
            f"unhealthy={unhealthy}"
        )
    return context, plan, baseline_routes


def running_worker_count() -> int:
    output = kubectl(
        "--namespace",
        WORKER_NAMESPACE,
        "get",
        "pods",
        "--selector",
        f"platform.mbox.local/worker-pool={WORKER_POOL}",
        "--output",
        "json",
    )
    value = json.loads(output)
    return sum(
        item.get("metadata", {}).get("deletionTimestamp") is None
        and item.get("status", {}).get("phase") == "Running"
        for item in value.get("items", [])
    )


def wait_for_workers(expected_worker_pods: int) -> None:
    deadline = time.monotonic() + ROUTE_DEADLINE_SECONDS
    while time.monotonic() < deadline:
        count = running_worker_count()
        if count >= expected_worker_pods:
            return
        time.sleep(1)
    raise AssertionError(
        f"WorkerPool {WORKER_POOL} did not reach {expected_worker_pods} running Pods"
    )


def command_from_json(
    value: str,
    variable: str,
    *,
    route_id: str = "",
    runtime_id: str = "",
) -> list[str]:
    if not value:
        raise AssertionError(f"{variable} is required")
    try:
        command = json.loads(value)
    except json.JSONDecodeError as error:
        raise AssertionError(f"{variable} is not valid JSON") from error
    if not isinstance(command, list) or not command or not all(
        isinstance(argument, str) and argument for argument in command
    ):
        raise AssertionError(f"{variable} must be a non-empty string array")
    return [
        argument.replace("{route_id}", route_id).replace("{runtime_id}", runtime_id)
        for argument in command
    ]


def release_command(route_id: str, runtime_id: str = "") -> list[str]:
    return command_from_json(
        ROUTE_RELEASE_COMMAND_JSON,
        "ROUTE_RELEASE_COMMAND_JSON",
        route_id=route_id,
        runtime_id=runtime_id,
    )


def release_route(route_id: str, runtime_id: str = "") -> None:
    subprocess.run(
        release_command(route_id, runtime_id),
        check=True,
        capture_output=True,
        text=True,
    )


def runtime_control_command(
    action: str,
    runtime_id: str,
    route_id: str = "",
) -> list[str]:
    if action == "stop":
        value, variable = RUNTIME_STOP_COMMAND_JSON, "RUNTIME_STOP_COMMAND_JSON"
    elif action == "start":
        value, variable = RUNTIME_START_COMMAND_JSON, "RUNTIME_START_COMMAND_JSON"
    else:
        raise AssertionError(f"unsupported Runtime action {action!r}")
    return command_from_json(
        value,
        variable,
        route_id=route_id,
        runtime_id=runtime_id,
    )


def control_runtime(action: str, runtime_id: str, route_id: str = "") -> None:
    subprocess.run(
        runtime_control_command(action, runtime_id, route_id),
        check=True,
        capture_output=True,
        text=True,
    )


def runtime_state(runtime_id: str) -> tuple[str, str]:
    resource = kubectl_json("get", "agentruntime", runtime_id)
    desired_state = resource.get("spec", {}).get("desiredState")
    phase = resource.get("status", {}).get("phase")
    if not isinstance(desired_state, str) or not isinstance(phase, str):
        raise AssertionError(f"AgentRuntime {runtime_id} has incomplete lifecycle state")
    return desired_state, phase


def wait_for_runtime_state(
    runtime_id: str,
    desired_state: str,
    phase: str,
) -> tuple[str, str]:
    deadline = time.monotonic() + ROUTE_DEADLINE_SECONDS
    observed = runtime_state(runtime_id)
    while time.monotonic() < deadline:
        if observed == (desired_state, phase):
            return observed
        time.sleep(1)
        observed = runtime_state(runtime_id)
    raise AssertionError(
        f"AgentRuntime {runtime_id} did not reach {desired_state}/{phase}; "
        f"last observed {observed[0]}/{observed[1]}"
    )


def verify_user_controlled_resume(
    original: RouteResult,
    tracker: RouteTracker,
) -> None:
    if DORMANT_WAIT_SECONDS <= 0:
        raise AssertionError(
            "DORMANT_WAIT_SECONDS must cover Platform's configured idle transition"
        )
    time.sleep(DORMANT_WAIT_SECONDS)
    desired_before, phase_before = runtime_state(original.runtime_id)
    if (desired_before, phase_before) != ("Running", "Running"):
        raise AssertionError(
            f"AgentRuntime was not Running before control check: "
            f"{desired_before}/{phase_before}"
        )
    resumed_while_running = resolve_route(
        original.route_id,
        tracker.record_route,
        scenario="dormant-running-resume",
    )
    tracker.record_result(resumed_while_running)
    if resumed_while_running.runtime_id != original.runtime_id:
        raise AssertionError("Dormant Route changed Runtime while it was Running")

    control_runtime("stop", original.runtime_id, original.route_id)
    try:
        desired_stopped, phase_stopped = wait_for_runtime_state(
            original.runtime_id,
            "Stopped",
            "Stopped",
        )
        first_wait_at = time.perf_counter()
        for retry_count in range(2):
            status, headers, body = request(
                original.route_id,
                retry_count=retry_count,
                scenario="user-stopped-runtime",
            )
            if status != 503:
                raise AssertionError(f"Stopped Runtime Route returned {status}: {body!r}")
            if headers.get("x-mbox-route-id") != original.route_id:
                raise AssertionError("Stopped Runtime request changed X-Mbox-Route-ID")
            retry_after = headers.get("retry-after")
            if not retry_after or float(retry_after) <= 0:
                raise AssertionError(
                    "Stopped Runtime response did not include Retry-After"
                )
            if runtime_state(original.runtime_id) != ("Stopped", "Stopped"):
                raise AssertionError("Gateway request changed the stopped Runtime state")
        desired_after_requests, phase_after_requests = runtime_state(
            original.runtime_id
        )
    finally:
        control_runtime("start", original.runtime_id, original.route_id)
    desired_started, phase_started = wait_for_runtime_state(
        original.runtime_id,
        "Running",
        "Running",
    )
    resumed = resolve_route(
        original.route_id,
        tracker.record_route,
        scenario="user-started-runtime",
    )
    client_wait_duration_ms = round((time.perf_counter() - first_wait_at) * 1000, 3)
    tracker.record_result(resumed)
    if resumed.runtime_id != original.runtime_id:
        raise AssertionError(
            f"Route moved from {original.runtime_id!r} to {resumed.runtime_id!r}"
        )
    tracker.record_lifecycle(
        {
            "run_id": RUN_ID,
            "scenario": "user-controlled-runtime-resume",
            "route_id_sha256": digest_id(original.route_id),
            "runtime_id_sha256": digest_id(original.runtime_id),
            "runtime_id_before_stop_sha256": digest_id(original.runtime_id),
            "runtime_id_after_start_sha256": digest_id(resumed.runtime_id),
            "desired_state_before_stop": desired_before,
            "phase_before_stop": phase_before,
            "desired_state_after_stop": desired_stopped,
            "phase_after_stop": phase_stopped,
            "desired_state_after_gateway_requests": desired_after_requests,
            "phase_after_gateway_requests": phase_after_requests,
            "desired_state_after_start": desired_started,
            "phase_after_start": phase_started,
            "client_wait_duration_ms": client_wait_duration_ms,
            "retry_count": resumed.retry_count + 2,
        }
    )


def verify_released_route(original: RouteResult, tracker: RouteTracker) -> RouteResult:
    release_route(original.route_id, original.runtime_id)
    for _ in range(2):
        status, headers, body = request(
            original.route_id,
            scenario="released-route",
        )
        if status != 410 or decode_error(body) != RELEASED_ERROR_CODE:
            raise AssertionError(f"Released Route returned {status}: {body!r}")
        if headers.get("x-mbox-route-id") not in (None, original.route_id):
            raise AssertionError("Released Route response changed X-Mbox-Route-ID")
    fresh = resolve_route(on_route=tracker.record_route, scenario="post-release-new-route")
    tracker.record_result(fresh)
    if fresh.route_id == original.route_id:
        raise AssertionError("request without Route ID reused a Released Route")
    return fresh


def verify_runtimes_retained(runtime_ids: set[str]) -> None:
    missing = {
        runtime_id
        for runtime_id in runtime_ids
        if runtime_id
        and not kubectl(
            "get", "agentruntime", runtime_id, "--ignore-not-found", "--output", "name"
        )
    }
    if missing:
        raise AssertionError(f"persistent AgentRuntimes were deleted: {sorted(missing)}")


def cleanup_routes(tracker: RouteTracker) -> None:
    errors: list[str] = []
    for route_id in tracker.route_ids:
        runtime_id = tracker.route_runtimes.get(route_id, "")
        try:
            release_route(route_id, runtime_id)
        except Exception as error:
            errors.append(f"Route {route_id}: {error}")
    if errors:
        raise AssertionError("Route release cleanup failed: " + "; ".join(errors))


def build_report(
    tracker: RouteTracker,
    *,
    outcome: str,
    error: BaseException | None = None,
) -> dict[str, object]:
    status_counts: dict[str, int] = {}
    for result in REQUEST_RESULTS:
        status = str(result["status_code"])
        status_counts[status] = status_counts.get(status, 0) + 1
    return {
        "schema_version": "mbox.gateway.e2e/v1",
        "source": "gateway",
        "run_id": RUN_ID,
        "started_at": RUN_STARTED_AT.isoformat(),
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "outcome": outcome,
        "error_type": type(error).__name__ if error is not None else None,
        "request_results": REQUEST_RESULTS,
        "route_results": [
            {
                "route_id_sha256": digest_id(route_id),
                "runtime_id_sha256": digest_id(runtime_id),
                "retry_count": tracker.route_retry_counts.get(route_id, 0),
            }
            for route_id, runtime_id in sorted(tracker.route_runtimes.items())
        ],
        "lifecycle_results": tracker.lifecycle_results,
        "summary": {
            "request_count": len(REQUEST_RESULTS),
            "status_counts": status_counts,
            "retry_count": sum(
                int(result["retry_count"])
                for result in REQUEST_RESULTS
                if result["status_code"] == 200
            ),
        },
    }


def emit_report(
    tracker: RouteTracker,
    *,
    outcome: str,
    error: BaseException | None = None,
) -> None:
    report = build_report(tracker, outcome=outcome, error=error)
    summary = report["summary"]
    print(
        f"route runtime e2e {outcome}: run_id={report['run_id']} "
        f"requests={summary['request_count']} "
        f"statuses={json.dumps(summary['status_counts'], sort_keys=True)} "
        f"retries={summary['retry_count']} routes={len(report['route_results'])}"
    )


def save_diagnostics(baseline_routes: set[str], tracker: RouteTracker) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    directory = Path(
        os.environ.get("E2E_ARTIFACT_DIR", f"tests/artifacts/route-runtime-{stamp}")
    )
    directory.mkdir(parents=True, exist_ok=True)
    commands = {
        "context.txt": ("config", "current-context"),
        "agent.yaml": ("get", "agent", AGENT_ID, "--output", "yaml"),
        "workerpool.yaml": ("get", "workerpool", WORKER_POOL, "--output", "yaml"),
        "runtimes.yaml": (
            "get", "agentruntimes", "--selector",
            f"platform.mbox.local/agent={AGENT_ID}", "--output", "yaml",
        ),
        "workers.yaml": (
            "--namespace", WORKER_NAMESPACE, "get", "pods", "--selector",
            f"platform.mbox.local/worker-pool={WORKER_POOL}", "--output", "yaml",
        ),
        "events.txt": (
            "--namespace", PLATFORM_NAMESPACE, "get", "events",
            "--sort-by=.lastTimestamp",
        ),
        "controller.log": (
            "--namespace", PLATFORM_NAMESPACE, "logs",
            "deployment/mboxplatform-controller-manager", "--tail=300",
        ),
        "dispatcher.log": (
            "--namespace", PLATFORM_NAMESPACE, "logs",
            "deployment/mboxplatform-dispatcher", "--tail=300",
        ),
    }
    for filename, arguments in commands.items():
        result = subprocess.run(
            [KUBECTL, *arguments], capture_output=True, text=True, check=False
        )
        content = result.stdout
        if result.stderr:
            content += f"\nSTDERR:\n{result.stderr}"
        (directory / filename).write_text(content, encoding="utf-8")
    metadata = {
        "agent": AGENT_ID,
        "worker_pool": WORKER_POOL,
        "baseline_route_runtimes": sorted(baseline_routes),
        "created_routes": tracker.route_ids,
        "observed_route_runtimes": sorted(tracker.runtime_ids),
    }
    (directory / "run.json").write_text(
        json.dumps(metadata, indent=2, sort_keys=True), encoding="utf-8"
    )
    return directory


def install_signal_handlers() -> None:
    def interrupt(signum: int, _frame: object) -> None:
        raise KeyboardInterrupt(f"received signal {signum}")

    signal.signal(signal.SIGINT, interrupt)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, interrupt)


def run_checks(plan: CapacityPlan, tracker: RouteTracker) -> None:
    routes: list[RouteResult] = []
    for _ in range(plan.route_count):
        result = resolve_route(on_route=tracker.record_route)
        tracker.record_result(result)
        routes.append(result)
    route_ids = {route.route_id for route in routes}
    runtime_ids = {route.runtime_id for route in routes}
    if len(route_ids) != plan.route_count:
        raise AssertionError(f"new requests reused Route IDs: {routes!r}")
    if len(runtime_ids) != plan.route_count:
        raise AssertionError(f"Route IDs shared AgentRuntimes: {routes!r}")
    repeated = resolve_route(routes[0].route_id, tracker.record_route)
    tracker.record_result(repeated)
    if repeated.runtime_id != routes[0].runtime_id:
        raise AssertionError(
            f"route moved from {routes[0].runtime_id!r} to {repeated.runtime_id!r}"
        )
    saw_provisioning = any(route.saw_provisioning for route in routes)
    if REQUIRE_PROVISIONING_503 and not saw_provisioning:
        raise AssertionError("no real Platform runtime_provisioning response was observed")
    if VERIFY_KUBERNETES:
        wait_for_workers(plan.expected_worker_pods)
    if VERIFY_RUNTIME_CONTROL:
        verify_user_controlled_resume(routes[0], tracker)
    if VERIFY_RELEASED_ROUTE:
        verify_released_route(routes[-1], tracker)
    if VERIFY_KUBERNETES:
        verify_runtimes_retained(tracker.runtime_ids)
    print(
        "route runtime checks complete; cleanup pending: "
        f"{plan.route_count} exclusive routes, sticky reuse, "
        f"provisioning_503={saw_provisioning}, "
        f"worker_check={VERIFY_KUBERNETES}, "
        f"runtime_control_check={VERIFY_RUNTIME_CONTROL}, "
        f"released_check={VERIFY_RELEASED_ROUTE} passed",
        file=sys.stderr,
    )


def main() -> None:
    install_signal_handlers()
    tracker = RouteTracker()
    baseline_routes: set[str] = set()
    try:
        context, plan, baseline_routes = preflight()
    except BaseException as error:
        directory = save_diagnostics(baseline_routes, tracker)
        print(f"preflight failed; diagnostics saved to {directory}", file=sys.stderr)
        emit_report(tracker, outcome="failed", error=error)
        raise
    print(
        "route runtime e2e preflight: "
        f"context={context}, agent={AGENT_ID}, worker_pool={WORKER_POOL}, "
        f"capacity={plan.max_runtimes_per_pod}/pod, "
        f"baseline={plan.baseline_runtimes}, routes={plan.route_count}, "
        f"expected_workers={plan.expected_worker_pods}, max_workers={plan.max_replicas}",
        file=sys.stderr,
    )
    failure: BaseException | None = None
    try:
        run_checks(plan, tracker)
    except BaseException as error:
        failure = error
    cleanup_error: Exception | None = None
    try:
        cleanup_routes(tracker)
        if VERIFY_KUBERNETES:
            verify_runtimes_retained(tracker.runtime_ids)
    except Exception as error:
        cleanup_error = error
    if failure is not None or cleanup_error is not None:
        directory = save_diagnostics(baseline_routes, tracker)
        print(f"route runtime e2e failed; diagnostics saved to {directory}", file=sys.stderr)
        emit_report(
            tracker,
            outcome="failed",
            error=failure or cleanup_error,
        )
    if cleanup_error is not None:
        if failure is not None:
            raise AssertionError(
                f"acceptance failed ({failure}); cleanup also failed ({cleanup_error})"
            ) from failure
        raise cleanup_error
    if failure is not None:
        raise failure
    print(
        "route runtime e2e passed: Routes released when configured; Runtimes retained",
        file=sys.stderr,
    )
    emit_report(tracker, outcome="passed")


if __name__ == "__main__":
    main()
