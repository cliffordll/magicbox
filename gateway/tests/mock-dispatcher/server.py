#!/usr/bin/env python3
"""Dependency-free Dispatcher double used by gateway integration tests."""

from __future__ import annotations

import hashlib
import json
import os
import re
import socket
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

ROUTE = re.compile(r"^/agents/[^/]+(?:/runtimes/[^/]+)?/(?!internal(?:/|$)).+$")
RUNTIME_CONTROL = re.compile(r"^/_test/runtimes/([^/]+)/state$")
COUNTERS = {"started": 0, "completed": 0, "cancelled": 0, "interrupted": 0}
CASE_ATTEMPTS: dict[str, int] = {}
LAST_REQUESTS: dict[str, dict[str, object]] = {}
RUNTIME_STATES: dict[str, dict[str, str]] = {}
COUNTERS_LOCK = threading.Lock()
EXPECTED_GATEWAY_TOKEN = os.environ.get("MBOX_GATEWAY_TOKEN", "")


class Server(ThreadingHTTPServer):
    request_queue_size = 1024
    daemon_threads = True


def increment(name: str) -> None:
    with COUNTERS_LOCK:
        COUNTERS[name] += 1


def increment_case(name: str) -> int:
    with COUNTERS_LOCK:
        CASE_ATTEMPTS[name] = CASE_ATTEMPTS.get(name, 0) + 1
        return CASE_ATTEMPTS[name]


def record_case(name: str, request: dict[str, object]) -> None:
    with COUNTERS_LOCK:
        LAST_REQUESTS[name] = request


def runtime_state(name: str, runtime_id: str) -> dict[str, str]:
    with COUNTERS_LOCK:
        return dict(
            RUNTIME_STATES.get(
                name,
                {"desired_state": "Running", "runtime_id": runtime_id},
            )
        )


def set_runtime_state(name: str, desired_state: str, runtime_id: str) -> dict[str, str]:
    with COUNTERS_LOCK:
        value = {"desired_state": desired_state, "runtime_id": runtime_id}
        RUNTIME_STATES[name] = value
        return dict(value)


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == "/healthz":
            self._json(200, {"status": "ok"})
        elif path == "/stats":
            with COUNTERS_LOCK:
                stats = dict(COUNTERS)
                stats["attempts_by_case"] = dict(CASE_ATTEMPTS)
                stats["last_request_by_case"] = dict(LAST_REQUESTS)
                stats["runtime_states"] = dict(RUNTIME_STATES)
            self._json(200, stats)
        elif ROUTE.fullmatch(path):
            self._business()
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        self._business(allow_control=True)

    def do_PUT(self) -> None:  # noqa: N802
        self._business()

    def do_PATCH(self) -> None:  # noqa: N802
        self._business()

    def do_DELETE(self) -> None:  # noqa: N802
        self._business()

    def _business(self, *, allow_control: bool = False) -> None:
        target = urlsplit(self.path)
        control = RUNTIME_CONTROL.fullmatch(target.path)
        if control and allow_control:
            params = parse_qs(target.query)
            desired_state = params.get("desired_state", [""])[0]
            runtime_id = params.get("runtime_id", [""])[0]
            if desired_state not in {"Running", "Stopped"} or not runtime_id:
                self._json(400, {"error": "invalid runtime state"})
                return
            value = set_runtime_state(control.group(1), desired_state, runtime_id)
            self._json(200, value)
            return
        if not ROUTE.fullmatch(target.path):
            self._json(404, {"error": "not found"})
            return
        params = parse_qs(target.query)
        status_text = self.headers.get("X-Mock-Status") or params.get("status", ["200"])[0]
        try:
            status = int(status_text)
        except ValueError:
            self._json(400, {"error": "invalid mock status"})
            return
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        gateway_token = self.headers.get("X-Mbox-Gateway-Token", "")
        if EXPECTED_GATEWAY_TOKEN and gateway_token != EXPECTED_GATEWAY_TOKEN:
            self._json(401, {"error": "invalid gateway identity"})
            return
        case = params.get("case", ["default"])[0][:128]
        case_attempt = increment_case(case)
        requested_route_id = self.headers.get("X-Mbox-Route-ID", "")
        route_id = requested_route_id or f"route-{uuid.uuid4().hex}"
        runtime_id = params.get(
            "runtime_id", [f"runtime-{digest(route_id.encode())[:16]}"]
        )[0]
        runtime_state_key = params.get("runtime_state_key", [""])[0]
        observed_runtime_state = (
            runtime_state(runtime_state_key, runtime_id)
            if runtime_state_key
            else {"desired_state": "Running", "runtime_id": runtime_id}
        )
        request = {
            "method": self.command,
            "path": target.path,
            "query": target.query,
            "body_sha256": digest(body),
            "authorization_sha256": digest(
                self.headers.get("Authorization", "").encode()
            ),
            "cookie_sha256": digest(self.headers.get("Cookie", "").encode()),
            "internal_identity_sha256": digest(gateway_token.encode()),
            "untrusted_internal_headers_present": any(
                self.headers.get(name)
                for name in (
                    "X-Mbox-Internal-Identity",
                    "X-Mbox-Tenant-ID",
                    "X-Mbox-User-ID",
                )
            ),
            "accept": self.headers.get("Accept"),
            "content_type": self.headers.get("Content-Type"),
            "request_id": self.headers.get("X-Request-ID"),
            "traceparent": self.headers.get("traceparent"),
            "route_id_sha256": digest(requested_route_id.encode()),
            "runtime_desired_state": observed_runtime_state["desired_state"],
        }
        record_case(case, request)
        if params.get("disconnect_before_headers", ["0"])[0] == "1":
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.connection.close()
            return
        if observed_runtime_state["desired_state"] == "Stopped":
            self._json(
                503,
                {"error": "runtime_stopped"},
                headers=self._response_headers(
                    route_id,
                    {"Retry-After": params.get("retry_after", ["2"])[0]},
                ),
            )
            return
        if status != 200:
            response_headers = {"X-Mbox-Route-ID": route_id}
            if status == 503:
                response_headers["Retry-After"] = params.get(
                    "retry_after", ["2"]
                )[0]
                payload = {"error": params.get("error", ["runtime_provisioning"])[0]}
            elif status == 410:
                payload = {"error": params.get("error", ["route_expired"])[0]}
            else:
                payload = {"mock_status": status}
            self._json(
                status,
                payload,
                headers=self._response_headers(route_id, response_headers),
            )
            return
        chunks = min(max(int(params.get("chunks", ["3"])[0]), 1), 100)
        delay = min(max(int(params.get("delay_ms", ["150"])[0]), 0), 2000) / 1000
        increment("started")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("X-Mbox-Route-ID", route_id)
        self.send_header("X-Mbox-Test-Runtime-ID", runtime_id)
        for name, value in self._correlation_headers().items():
            self.send_header(name, value)
        response_header_bytes = min(
            max(int(params.get("response_header_bytes", ["0"])[0]), 0), 65536
        )
        if response_header_bytes:
            self.send_header("X-Mock-Padding", "a" * response_header_bytes)
        self.end_headers()
        try:
            self._event("request", request)
            for index in range(chunks):
                if delay:
                    time.sleep(delay)
                self._event("chunk", {"index": index})
                if (
                    params.get("disconnect_first", ["0"])[0] == "1"
                    and case_attempt == 1
                    and index + 1 >= int(params.get("disconnect_after_chunks", ["1"])[0])
                ):
                    increment("interrupted")
                    self._disconnect()
                    return
            self._event("done", {})
            increment("completed")
            self.close_connection = True
        except (BrokenPipeError, ConnectionResetError):
            increment("cancelled")
            self.close_connection = True

    def _disconnect(self) -> None:
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.connection.close()

    def _event(self, name: str, data: object) -> None:
        payload = json.dumps(data, separators=(",", ":")).encode()
        self.wfile.write(b"event: " + name.encode() + b"\n")
        self.wfile.write(b"data: " + payload + b"\n\n")
        self.wfile.flush()

    def _json(
        self,
        status: int,
        value: object,
        *,
        headers: dict[str, str] | None = None,
    ) -> None:
        payload = json.dumps(value, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        for name, header_value in (headers or {}).items():
            self.send_header(name, header_value)
        self.end_headers()
        self.wfile.write(payload)

    def _correlation_headers(self) -> dict[str, str]:
        return {
            name: value
            for name, value in (
                ("X-Request-ID", self.headers.get("X-Request-ID")),
                ("traceparent", self.headers.get("traceparent")),
            )
            if value
        }

    def _response_headers(
        self,
        route_id: str,
        headers: dict[str, str] | None = None,
    ) -> dict[str, str]:
        result = {"X-Mbox-Route-ID": route_id, **self._correlation_headers()}
        result.update(headers or {})
        return result

    def log_message(self, fmt: str, *args: object) -> None:
        # BaseHTTPRequestHandler's default request line contains the raw query.
        # Log only the normalized path and never headers or bodies.
        print(
            "mock-dispatcher:",
            self.command,
            urlsplit(self.path).path,
            flush=True,
        )


if __name__ == "__main__":
    Server(("0.0.0.0", 8080), Handler).serve_forever()
