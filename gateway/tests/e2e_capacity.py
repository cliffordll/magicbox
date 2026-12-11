#!/usr/bin/env python3
"""Dependency-free functional capacity baseline for one Gateway pod."""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import http.client
import json
import math
import os
import re
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone


GATEWAY_HOST = "mboxgw-gateway.mboxgateway-system.svc.cluster.local"
METRICS_HOST = "mboxgw-prometheus-metrics.mboxgateway-system.svc.cluster.local"
ACTIVE_CONNECTIONS = re.compile(
    rb'^mboxgw_nginx_http_current_connections\{state="active"\}\s+([0-9.]+)$',
    re.MULTILINE,
)


def percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(len(ordered) * quantile) - 1)
    return round(ordered[index] * 1000, 3)


def digest_id(value: str | None) -> str | None:
    return hashlib.sha256(value.encode()).hexdigest() if value else None


def classify_error(
    status: int,
    headers: dict[str, str],
    error_code: str | None,
    complete: bool,
) -> str | None:
    if status == 200 and complete:
        return None
    if status == 429:
        if any("ratelimit" in name or "quota" in name for name in headers):
            return "gateway_rate_limit"
        return "manager_429"
    if status == 503:
        if error_code and (
            "capacity" in error_code or error_code == "manager_too_many_requests"
        ):
            return "manager_429"
        return "platform_unavailable"
    if status in {502, 504} or (status >= 500 and not complete):
        return "process_failure"
    if not complete:
        return "process_failure"
    return "business_error"


class MetricsSampler:
    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.samples: list[float] = []
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                client = http.client.HTTPConnection(METRICS_HOST, 9091, timeout=2)
                client.request("GET", "/apisix/prometheus/metrics")
                response = client.getresponse()
                body = response.read()
                client.close()
                match = ACTIVE_CONNECTIONS.search(body)
                if response.status == 200 and match:
                    self.samples.append(float(match.group(1)))
            except OSError:
                pass
            self.stop_event.wait(0.05)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> dict[str, float | int]:
        self.stop_event.set()
        self.thread.join(timeout=3)
        assert self.samples, "Prometheus connection sampler collected no values"
        return {
            "samples": len(self.samples),
            "peak_active_connections": max(self.samples),
        }


def request_once(
    agent: str,
    chunks: int,
    delay_ms: int,
    start_barrier: threading.Barrier | None,
    *,
    run_id: str,
    scenario: str,
    route_id: str | None = None,
    retry_count: int = 0,
) -> dict[str, object]:
    if start_barrier is not None:
        start_barrier.wait(timeout=10)
    started = time.perf_counter()
    timeout = max(30, math.ceil(chunks * delay_ms / 1000) + 15)
    client = http.client.HTTPConnection(GATEWAY_HOST, 80, timeout=timeout)
    requested_at = datetime.now(timezone.utc).isoformat()
    try:
        request_headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
        }
        if route_id:
            request_headers["X-Mbox-Route-ID"] = route_id
        client.request(
            "POST",
            f"/agents/{agent}/api/stream?chunks={chunks}&delay_ms={delay_ms}",
            body=b"{}",
            headers=request_headers,
        )
        response = client.getresponse()
        response_headers = {
            name.lower(): value for name, value in response.getheaders()
        }
        headers_at = time.perf_counter()
        first_event_at = None
        saw_done = False
        response_body = bytearray()
        while True:
            line = response.readline()
            if not line:
                break
            if response.status != 200 and len(response_body) < 4096:
                response_body.extend(line[: 4096 - len(response_body)])
            if first_event_at is None and line.startswith(b"data: "):
                first_event_at = time.perf_counter()
            if line.strip() == b"event: done":
                saw_done = True
        completed = time.perf_counter()
        error_code = None
        if response.status != 200:
            try:
                error_value = json.loads(response_body)
                if isinstance(error_value, dict) and isinstance(
                    error_value.get("error"), str
                ):
                    error_code = error_value["error"]
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
        error_class = classify_error(
            response.status,
            response_headers,
            error_code,
            saw_done,
        )
        return {
            "run_id": run_id,
            "scenario": scenario,
            "requested_at": requested_at,
            "status": response.status,
            "headers_seconds": headers_at - started,
            "first_event_seconds": (first_event_at or completed) - started,
            "total_seconds": completed - started,
            "complete": saw_done,
            "retry_count": retry_count,
            "error_class": error_class,
            "_route_id": response_headers.get("x-mbox-route-id") or route_id,
            "_runtime_id": response_headers.get("x-mbox-test-runtime-id"),
            "request_exception": None,
        }
    except Exception as error:  # noqa: BLE001 - emit safe failure evidence
        completed = time.perf_counter()
        return {
            "run_id": run_id,
            "scenario": scenario,
            "requested_at": requested_at,
            "status": 0,
            "headers_seconds": completed - started,
            "first_event_seconds": completed - started,
            "total_seconds": completed - started,
            "complete": False,
            "retry_count": retry_count,
            "error_class": "process_failure",
            "_route_id": route_id,
            "_runtime_id": None,
            "request_exception": type(error).__name__,
        }
    finally:
        client.close()


def summarize(
    *,
    results: list[dict[str, object]],
    errors: list[str],
    duration: float,
    concurrency: int,
    metrics: dict[str, float | int],
) -> dict[str, object]:
    statuses = Counter(str(result["status"]) for result in results)
    error_classes = Counter(
        str(result["error_class"])
        for result in results
        if result.get("error_class") is not None
    )
    successful = [
        result
        for result in results
        if result["status"] == 200 and result["complete"] is True
    ]
    headers = [float(result["headers_seconds"]) for result in successful]
    first_events = [float(result["first_event_seconds"]) for result in successful]
    totals = [float(result["total_seconds"]) for result in successful]
    runtime_counts = Counter(
        digest_id(str(result["_runtime_id"]))
        for result in results
        if result.get("_runtime_id")
    )
    request_results = [
        {
            "run_id": result["run_id"],
            "scenario": result["scenario"],
            "requested_at": result["requested_at"],
            "status_code": result["status"],
            "first_byte_ms": round(float(result["first_event_seconds"]) * 1000, 3),
            "response_duration_ms": round(float(result["total_seconds"]) * 1000, 3),
            "retry_count": result["retry_count"],
            "complete": result["complete"],
            "error_class": result["error_class"],
            "request_exception": result.get("request_exception"),
            "route_id_sha256": digest_id(result.get("_route_id")),
            "runtime_id_sha256": digest_id(result.get("_runtime_id")),
        }
        for result in results
    ]
    exception_counts = Counter(errors)
    exception_counts.update(
        str(result["request_exception"])
        for result in results
        if result.get("request_exception")
    )
    attempted = len(results) + len(errors)
    return {
        "total": attempted,
        "successful": len(successful),
        "success_rate": round(len(successful) / attempted, 6) if attempted else 0,
        "concurrency": concurrency,
        "duration_seconds": round(duration, 3),
        "completed_per_second": (
            round(len(successful) / duration, 3) if duration > 0 else 0
        ),
        "status_counts": dict(statuses),
        "error_class_counts": dict(error_classes),
        "client_disconnects": error_classes.get("client_disconnect", 0),
        "request_exception_counts": dict(exception_counts),
        "runtime_request_counts": {
            runtime_id: count for runtime_id, count in runtime_counts.items() if runtime_id
        },
        "request_results": request_results,
        "headers_ms": {
            "p50": percentile(headers, 0.5),
            "p95": percentile(headers, 0.95),
            "p99": percentile(headers, 0.99),
        },
        "first_event_ms": {
            "p50": percentile(first_events, 0.5),
            "p95": percentile(first_events, 0.95),
            "p99": percentile(first_events, 0.99),
        },
        "total_ms": {
            "p50": percentile(totals, 0.5),
            "p95": percentile(totals, 0.95),
            "p99": percentile(totals, 0.99),
        },
        "prometheus": metrics,
    }


def run_scenario(
    *,
    name: str,
    total: int,
    concurrency: int,
    chunks: int,
    delay_ms: int,
    run_id: str,
    agent: str,
    routes: list[str],
) -> dict[str, object]:
    sampler = MetricsSampler()
    sampler.start()
    started = time.perf_counter()
    results: list[dict[str, object]] = []
    errors: list[str] = []
    start_barrier = threading.Barrier(concurrency) if total == concurrency else None
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [
            executor.submit(
                request_once,
                agent,
                chunks,
                delay_ms,
                start_barrier,
                run_id=run_id,
                scenario=name,
                route_id=routes[index % len(routes)],
            )
            for index in range(total)
        ]
        for future in concurrent.futures.as_completed(futures):
            try:
                results.append(future.result())
            except Exception as error:  # noqa: BLE001 - failures belong in the report
                errors.append(type(error).__name__)
    duration = time.perf_counter() - started
    return summarize(
        results=results,
        errors=errors,
        duration=duration,
        concurrency=concurrency,
        metrics=sampler.stop(),
    )


def run_steady_requests(
    *,
    concurrency: int,
    duration_seconds: int,
    requests_per_second: float,
    run_id: str,
    agent: str,
    routes: list[str],
) -> dict[str, object]:
    sampler = MetricsSampler()
    sampler.start()
    barrier = threading.Barrier(concurrency)
    deadline = time.perf_counter() + duration_seconds
    schedule_lock = threading.Lock()
    next_start = [time.perf_counter()]

    def wait_for_slot() -> bool:
        if requests_per_second <= 0:
            return time.perf_counter() < deadline
        with schedule_lock:
            scheduled = next_start[0]
            next_start[0] += 1 / requests_per_second
        if scheduled >= deadline:
            return False
        delay = scheduled - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        return True

    def worker(worker_index: int) -> tuple[list[dict[str, object]], list[str]]:
        worker_results: list[dict[str, object]] = []
        worker_errors: list[str] = []
        barrier.wait(timeout=10)
        while wait_for_slot():
            try:
                worker_results.append(
                    request_once(
                        agent,
                        1,
                        0,
                        None,
                        run_id=run_id,
                        scenario="sustained_requests",
                        route_id=routes[worker_index % len(routes)],
                    )
                )
            except Exception as error:  # noqa: BLE001 - failures belong in report
                worker_errors.append(type(error).__name__)
        return worker_results, worker_errors

    started = time.perf_counter()
    results: list[dict[str, object]] = []
    errors: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        for worker_results, worker_errors in executor.map(worker, range(concurrency)):
            results.extend(worker_results)
            errors.extend(worker_errors)
    duration = time.perf_counter() - started
    report = summarize(
        results=results,
        errors=errors,
        duration=duration,
        concurrency=concurrency,
        metrics=sampler.stop(),
    )
    report["target_duration_seconds"] = duration_seconds
    report["target_requests_per_second"] = requests_per_second
    return report


def provision_routes(
    *, run_id: str, agent: str, runtime_count: int
) -> tuple[list[str], dict[str, object]]:
    routes: list[str] = []
    results: list[dict[str, object]] = []
    started = time.perf_counter()
    for _ in range(runtime_count):
        route_id = None
        retry_count = 0
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            result = request_once(
                agent,
                1,
                0,
                None,
                run_id=run_id,
                scenario="provision_runtime",
                route_id=route_id,
                retry_count=retry_count,
            )
            results.append(result)
            route_id = str(result.get("_route_id") or "") or None
            if result["status"] == 503 and route_id:
                retry_count += 1
                time.sleep(0.25)
                continue
            if result["status"] == 200 and result["complete"] and route_id:
                routes.append(route_id)
                break
            raise AssertionError(
                f"Runtime route provisioning failed with status {result['status']}"
            )
        else:
            raise AssertionError("Runtime route provisioning exceeded 120 seconds")
    runtime_ids = {
        str(result["_runtime_id"])
        for result in results
        if result.get("_runtime_id") and result["status"] == 200
    }
    if len(routes) != runtime_count or len(runtime_ids) != runtime_count:
        raise AssertionError(
            f"expected {runtime_count} exclusive Routes/Runtimes, got "
            f"routes={len(routes)}, runtimes={len(runtime_ids)}"
        )
    return routes, summarize(
        results=results,
        errors=[],
        duration=time.perf_counter() - started,
        concurrency=1,
        metrics={},
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", default=os.environ.get("RUN_ID") or uuid.uuid4().hex)
    parser.add_argument("--resource-profile", default="unspecified")
    parser.add_argument("--agent", default="capacity-runtime")
    parser.add_argument("--route-ids-json", default="")
    parser.add_argument("--runtime-count", type=int, default=1)
    parser.add_argument("--idle-seconds", type=float, default=1)
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--request-concurrency", type=int, default=20)
    parser.add_argument("--request-duration-seconds", type=int, default=0)
    parser.add_argument("--request-rate", type=float, default=0)
    parser.add_argument("--sse-concurrency", type=int, default=30)
    parser.add_argument("--target-concurrency-per-runtime", type=int, default=0)
    parser.add_argument("--sse-chunks", type=int, default=5)
    parser.add_argument("--sse-delay-ms", type=int, default=200)
    args = parser.parse_args()
    if (
        args.runtime_count < 1
        or args.idle_seconds < 0
        or args.requests < 1
        or args.request_concurrency < 1
        or args.sse_concurrency < 1
        or args.sse_chunks < 1
        or args.sse_delay_ms < 0
    ):
        parser.error("counts must be positive and durations/delays cannot be negative")

    started_at = datetime.now(timezone.utc)
    if args.route_ids_json:
        try:
            routes = json.loads(args.route_ids_json)
        except json.JSONDecodeError as error:
            parser.error(f"route-ids-json is invalid JSON: {error}")
        if not isinstance(routes, list) or not routes or not all(
            isinstance(route_id, str) and route_id for route_id in routes
        ):
            parser.error("route-ids-json must be a non-empty JSON string array")
        args.runtime_count = len(routes)
        provision_report = summarize(
            results=[],
            errors=[],
            duration=0,
            concurrency=0,
            metrics={},
        )
    else:
        routes, provision_report = provision_routes(
            run_id=args.run_id,
            agent=args.agent,
            runtime_count=args.runtime_count,
        )
    idle_started = time.perf_counter()
    time.sleep(args.idle_seconds)
    idle_report = {
        "runtime_count": len(routes),
        "duration_seconds": round(time.perf_counter() - idle_started, 3),
        "request_results": [],
    }
    single_sse_report = run_scenario(
        name="single_sse_per_runtime",
        total=len(routes),
        concurrency=len(routes),
        chunks=args.sse_chunks,
        delay_ms=args.sse_delay_ms,
        run_id=args.run_id,
        agent=args.agent,
        routes=routes,
    )
    if len(single_sse_report["runtime_request_counts"]) != len(routes):
        raise AssertionError(
            "single SSE evidence did not identify one distinct Runtime per Route"
        )
    target_total = (
        args.runtime_count * args.target_concurrency_per_runtime
        if args.target_concurrency_per_runtime > 0
        else args.sse_concurrency
    )
    target_sse_report = run_scenario(
        name="target_concurrency",
        total=target_total,
        concurrency=target_total,
        chunks=args.sse_chunks,
        delay_ms=args.sse_delay_ms,
        run_id=args.run_id,
        agent=args.agent,
        routes=routes,
    )
    request_report = (
        run_steady_requests(
            concurrency=args.request_concurrency,
            duration_seconds=args.request_duration_seconds,
            requests_per_second=args.request_rate,
            run_id=args.run_id,
            agent=args.agent,
            routes=routes,
        )
        if args.request_duration_seconds > 0
        else run_scenario(
            name="sustained_requests",
            total=args.requests,
            concurrency=args.request_concurrency,
            chunks=1,
            delay_ms=0,
            run_id=args.run_id,
            agent=args.agent,
            routes=routes,
        )
    )
    report = {
        "schema_version": "mbox.gateway.capacity/v1",
        "source": "gateway",
        "run_id": args.run_id,
        "started_at": started_at.isoformat(),
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "resource_profile": args.resource_profile,
        "runtime_count": len(routes),
        "profile": (
            "kind-steady-single-pod"
            if args.request_duration_seconds > 0
            else "kind-functional-single-pod"
        ),
        "runtime_ids_sha256": sorted(
            set(provision_report["runtime_request_counts"])
            | set(single_sse_report["runtime_request_counts"])
        ),
        "scenarios": {
            "provision_runtime": provision_report,
            "idle": idle_report,
            "single_sse_per_runtime": single_sse_report,
            "target_concurrency": target_sse_report,
            "sustained_requests": request_report,
        },
        "requests": request_report,
        "sse": target_sse_report,
    }
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
