#!/usr/bin/env python3
"""Runtime assertions for a port-forwarded mboxgw and test double."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import time
from urllib.parse import SplitResult, urlencode, urlsplit

GATEWAY = urlsplit(os.environ.get("GATEWAY_URL", "http://127.0.0.1:19080"))
MOCK = urlsplit(os.environ.get("MOCK_URL", "http://127.0.0.1:18080"))


def connection(target: SplitResult) -> http.client.HTTPConnection:
    return http.client.HTTPConnection(target.hostname, target.port, timeout=10)


def request(method: str, path: str, body: bytes = b"", headers: dict[str, str] | None = None):
    client = connection(GATEWAY)
    client.request(method, path, body=body, headers=headers or {})
    response = client.getresponse()
    result = response.status, dict(response.getheaders()), response.read()
    client.close()
    return result


def response_header(headers: dict[str, str], name: str) -> str | None:
    expected = name.lower()
    return next((value for key, value in headers.items() if key.lower() == expected), None)


def stats() -> dict[str, object]:
    client = connection(MOCK)
    client.request("GET", "/stats")
    response = client.getresponse()
    value = json.loads(response.read())
    client.close()
    return value


def set_runtime_state(name: str, desired_state: str, runtime_id: str) -> dict[str, str]:
    client = connection(MOCK)
    query = urlencode({"desired_state": desired_state, "runtime_id": runtime_id})
    client.request("POST", f"/_test/runtimes/{name}/state?{query}")
    response = client.getresponse()
    value = json.loads(response.read())
    client.close()
    assert response.status == 200, (response.status, value)
    assert value == {"desired_state": desired_state, "runtime_id": runtime_id}
    return value


def attempts(case: str) -> int:
    attempts_by_case = stats().get("attempts_by_case", {})
    assert isinstance(attempts_by_case, dict), attempts_by_case
    return int(attempts_by_case.get(case, 0))


def last_request(case: str) -> dict[str, object]:
    requests = stats().get("last_request_by_case", {})
    assert isinstance(requests, dict), requests
    request_value = requests.get(case)
    assert isinstance(request_value, dict), request_value
    return request_value


def assert_request_integrity(
    observed: dict[str, object],
    path: str,
    request_body: bytes,
    request_headers: dict[str, str],
) -> None:
    target = urlsplit(path)
    assert observed["method"] == "POST"
    assert observed["path"] == target.path
    assert observed["query"] == target.query
    assert observed["body_sha256"] == hashlib.sha256(request_body).hexdigest()
    assert observed["authorization_sha256"] == hashlib.sha256(
        request_headers.get("Authorization", "").encode()
    ).hexdigest()
    assert observed["cookie_sha256"] == hashlib.sha256(
        request_headers.get("Cookie", "").encode()
    ).hexdigest()
    assert observed["request_id"] == request_headers.get("X-Request-ID")
    assert observed["route_id_sha256"] == hashlib.sha256(
        request_headers.get("X-Mbox-Route-ID", "").encode()
    ).hexdigest()


def direct_dispatcher_status(headers: dict[str, str] | None = None) -> int:
    client = connection(MOCK)
    client.request(
        "POST",
        "/agents/direct/api/stream",
        body=b"{}",
        headers=headers or {"Content-Type": "application/json"},
    )
    response = client.getresponse()
    status = response.status
    response.read()
    client.close()
    return status


def next_event(response: http.client.HTTPResponse) -> tuple[str, object]:
    event = "message"
    while True:
        line = response.readline()
        if not line:
            raise AssertionError("SSE response ended before the done event")
        if line.startswith(b"event: "):
            event = line[7:].strip().decode()
        elif line.startswith(b"data: "):
            return event, json.loads(line[6:])


body = b'{"message":"gateway-log-body-sentinel-7f43"}'
authorization = "Bearer gateway-log-auth-sentinel-7f43"
cookie = "session=gateway-log-cookie-sentinel-7f43"
request_id = "gateway-e2e-request-01"
traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
route_id = "gateway-log-route-sentinel-7f43"
traceparent_pattern = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")
headers = {
    "Authorization": authorization,
    "Cookie": cookie,
    "Accept": "text/event-stream",
    "Content-Type": "application/json",
    "X-Request-ID": request_id,
    "X-Mbox-Internal-Identity": "gateway-log-internal-sentinel-7f43",
    "X-Mbox-Tenant-ID": "untrusted-tenant",
    "X-Mbox-User-ID": "untrusted-user",
    "X-Mbox-Gateway-Token": "forged-gateway-token",
    "X-Mbox-Route-ID": route_id,
    "traceparent": traceparent,
}

client = connection(GATEWAY)
started = time.monotonic()
transparent_path = (
    "/agents/test-agent/api/stream?case=transparent&"
    "secret_query=gateway-log-query-sentinel-7f43&chunks=3&delay_ms=250"
)
client.request(
    "POST",
    transparent_path,
    body,
    headers,
)
response = client.getresponse()
assert response.status == 200, response.status
assert response.getheader("Content-Type").startswith("text/event-stream")
assert response.getheader("X-Request-ID") == request_id
assert response.getheader("X-Mbox-Route-ID") == route_id
event, echo = next_event(response)
first_event = time.monotonic() - started
assert event == "request"
assert first_event < 1.5, f"first SSE event took {first_event:.3f}s"
assert_request_integrity(echo, transparent_path, body, headers)
assert echo["body_sha256"] == hashlib.sha256(body).hexdigest()
assert echo["authorization_sha256"] == hashlib.sha256(authorization.encode()).hexdigest()
assert echo["cookie_sha256"] == hashlib.sha256(cookie.encode()).hexdigest()
assert echo["internal_identity_sha256"] == hashlib.sha256(
    b"dev-only-mboxgw-dispatcher-token"
).hexdigest()
assert echo["untrusted_internal_headers_present"] is False
assert echo["accept"] == "text/event-stream"
assert echo["content_type"] == "application/json"
assert echo["request_id"] == request_id
assert echo["route_id_sha256"] == hashlib.sha256(route_id.encode()).hexdigest()
assert traceparent_pattern.fullmatch(echo["traceparent"]), echo["traceparent"]
assert echo["traceparent"].split("-")[1] == traceparent.split("-")[1]
while event != "done":
    event, _ = next_event(response)
client.close()
elapsed = time.monotonic() - started
assert elapsed - first_event > 0.5, "SSE chunks appear to have been buffered"
assert direct_dispatcher_status() == 401
assert direct_dispatcher_status({"X-Mbox-Gateway-Token": "forged"}) == 401

contract_run = str(time.time_ns())
new_route_case = f"route-new-{contract_run}"
status, new_route_headers, new_route_body = request(
    "POST",
    f"/agents/route-contract/api/stream?case={new_route_case}&chunks=1&delay_ms=0",
    b"{}",
    {"Content-Type": "application/json"},
)
assert status == 200, status
new_route_id = response_header(new_route_headers, "X-Mbox-Route-ID")
assert new_route_id and new_route_id.startswith("route-"), new_route_id
empty_route_digest = hashlib.sha256(b"").hexdigest().encode()
assert b'"route_id_sha256":"' + empty_route_digest + b'"' in new_route_body

status, second_route_headers, _ = request(
    "POST",
    f"/agents/route-contract/api/stream?case=route-new-second-{contract_run}&chunks=1&delay_ms=0",
    b"{}",
    {"Content-Type": "application/json"},
)
assert status == 200, status
second_route_id = response_header(second_route_headers, "X-Mbox-Route-ID")
assert second_route_id and second_route_id != new_route_id

waiting_route_id = f"route-waiting-{contract_run}"
waiting_case = f"route-waiting-{contract_run}"
waiting_attempts_before = attempts(waiting_case)
status, waiting_headers, waiting_body = request(
    "POST",
    f"/agents/route-contract/api/stream?case={waiting_case}&status=503",
    b"{}",
    {
        "Content-Type": "application/json",
        "X-Mbox-Route-ID": waiting_route_id,
    },
)
assert status == 503, status
assert response_header(waiting_headers, "X-Mbox-Route-ID") == waiting_route_id
assert response_header(waiting_headers, "Retry-After") == "2"
assert json.loads(waiting_body) == {"error": "runtime_provisioning"}
assert attempts(waiting_case) == waiting_attempts_before + 1

provisioning_case = f"route-provisioning-{contract_run}"
provisioning_path = (
    f"/agents/route-contract/api/stream?case={provisioning_case}&"
    "status=503&retry_after=4"
)
provisioning_attempts_before = attempts(provisioning_case)
status, provisioning_headers, provisioning_body = request(
    "POST",
    provisioning_path,
    b"{}",
    {"Content-Type": "application/json"},
)
assert status == 503, status
provisioning_route_id = response_header(provisioning_headers, "X-Mbox-Route-ID")
assert provisioning_route_id and provisioning_route_id.startswith("route-")
assert response_header(provisioning_headers, "Retry-After") == "4"
assert provisioning_body == b'{"error":"runtime_provisioning"}'
assert attempts(provisioning_case) == provisioning_attempts_before + 1
assert last_request(provisioning_case)["route_id_sha256"] == hashlib.sha256(
    b""
).hexdigest()

provisioning_retry_path = (
    f"/agents/route-contract/api/stream?case={provisioning_case}&chunks=1&delay_ms=0"
)
status, provisioning_retry_headers, _ = request(
    "POST",
    provisioning_retry_path,
    b"{}",
    {
        "Content-Type": "application/json",
        "X-Mbox-Route-ID": provisioning_route_id,
    },
)
assert status == 200, status
assert (
    response_header(provisioning_retry_headers, "X-Mbox-Route-ID")
    == provisioning_route_id
)
assert attempts(provisioning_case) == provisioning_attempts_before + 2
assert last_request(provisioning_case)["route_id_sha256"] == hashlib.sha256(
    provisioning_route_id.encode()
).hexdigest()

recovering_case = f"route-recovering-{contract_run}"
recovering_route_id = f"route-recovering-id-{contract_run}"
recovering_request_id = f"request-recovering-{contract_run}"
recovering_path = (
    f"/agents/route-contract/api/stream?case={recovering_case}&status=503&"
    "error=route_recovering&retry_after=7&"
    "business_query=gateway-log-query-sentinel-7f43"
)
recovering_headers = {
    **headers,
    "X-Mbox-Route-ID": recovering_route_id,
    "X-Request-ID": recovering_request_id,
}
recovering_attempts_before = attempts(recovering_case)
status, recovering_response_headers, recovering_body = request(
    "POST", recovering_path, body, recovering_headers
)
assert status == 503, status
assert (
    response_header(recovering_response_headers, "X-Mbox-Route-ID")
    == recovering_route_id
)
assert response_header(recovering_response_headers, "Retry-After") == "7"
assert (
    response_header(recovering_response_headers, "X-Request-ID")
    == recovering_request_id
)
recovering_response_trace = response_header(recovering_response_headers, "traceparent")
assert traceparent_pattern.fullmatch(recovering_response_trace), recovering_response_trace
assert recovering_response_trace.split("-")[1] == traceparent.split("-")[1]
assert recovering_body == b'{"error":"route_recovering"}', recovering_body
assert attempts(recovering_case) == recovering_attempts_before + 1
assert_request_integrity(
    last_request(recovering_case), recovering_path, body, recovering_headers
)

dormant_case = f"route-dormant-{contract_run}"
dormant_route_id = f"route-dormant-id-{contract_run}"
dormant_runtime_id = "gateway-log-runtime-sentinel-7f43"
dormant_path = (
    f"/agents/route-contract/api/stream?case={dormant_case}&"
    f"runtime_state_key={dormant_case}&"
    f"runtime_id={dormant_runtime_id}&retry_after=5&chunks=2&delay_ms=0"
)
dormant_headers = {
    **headers,
    "X-Mbox-Route-ID": dormant_route_id,
    "X-Request-ID": f"request-dormant-{contract_run}",
}
dormant_attempts_before = attempts(dormant_case)
set_runtime_state(dormant_case, "Stopped", dormant_runtime_id)
for expected_increment in (1, 2):
    status, dormant_response_headers, dormant_body = request(
        "POST", dormant_path, body, dormant_headers
    )
    assert status == 503, status
    assert (
        response_header(dormant_response_headers, "X-Mbox-Route-ID")
        == dormant_route_id
    )
    assert response_header(dormant_response_headers, "Retry-After") == "5"
    assert (
        response_header(dormant_response_headers, "X-Request-ID")
        == dormant_headers["X-Request-ID"]
    )
    dormant_response_trace = response_header(dormant_response_headers, "traceparent")
    assert traceparent_pattern.fullmatch(dormant_response_trace), dormant_response_trace
    assert dormant_response_trace.split("-")[1] == traceparent.split("-")[1]
    assert dormant_body == b'{"error":"runtime_stopped"}', dormant_body
    assert attempts(dormant_case) == dormant_attempts_before + expected_increment
    assert last_request(dormant_case)["runtime_desired_state"] == "Stopped"
    assert stats()["runtime_states"][dormant_case] == {
        "desired_state": "Stopped",
        "runtime_id": dormant_runtime_id,
    }

# Runtime lifecycle control is direct test setup, never a Gateway business request.
status, _, _ = request(
    "POST",
    f"/_test/runtimes/{dormant_case}/state?desired_state=Running&"
    f"runtime_id={dormant_runtime_id}",
)
assert status == 404, status
assert stats()["runtime_states"][dormant_case]["desired_state"] == "Stopped"
set_runtime_state(dormant_case, "Running", dormant_runtime_id)

# Recovery is a client-owned request after the user's explicit start.
client = connection(GATEWAY)
client.request("POST", dormant_path, body, dormant_headers)
response = client.getresponse()
assert response.status == 200, response.status
assert response.getheader("X-Mbox-Route-ID") == dormant_route_id
assert response.getheader("X-Mbox-Test-Runtime-ID") == dormant_runtime_id
assert response.getheader("X-Request-ID") == dormant_headers["X-Request-ID"]
dormant_ready_trace = response.getheader("traceparent")
assert traceparent_pattern.fullmatch(dormant_ready_trace), dormant_ready_trace
assert dormant_ready_trace.split("-")[1] == traceparent.split("-")[1]
event, dormant_echo = next_event(response)
assert event == "request"
assert_request_integrity(dormant_echo, dormant_path, body, dormant_headers)
while event != "done":
    event, _ = next_event(response)
client.close()
assert attempts(dormant_case) == dormant_attempts_before + 3
assert last_request(dormant_case)["runtime_desired_state"] == "Running"
assert stats()["runtime_states"][dormant_case] == {
    "desired_state": "Running",
    "runtime_id": dormant_runtime_id,
}

lost_case = f"route-lost-{contract_run}"
lost_route_id = f"route-lost-id-{contract_run}"
lost_request_id = f"request-lost-{contract_run}"
lost_path = (
    f"/agents/route-contract/api/stream?case={lost_case}&status=410&"
    "error=route_runtime_lost&business_query=gateway-log-query-sentinel-7f43"
)
lost_headers = {
    **headers,
    "X-Mbox-Route-ID": lost_route_id,
    "X-Request-ID": lost_request_id,
}
lost_attempts_before = attempts(lost_case)
status, lost_response_headers, lost_body = request(
    "POST", lost_path, body, lost_headers
)
assert status == 410, status
assert response_header(lost_response_headers, "X-Mbox-Route-ID") == lost_route_id
assert response_header(lost_response_headers, "X-Request-ID") == lost_request_id
assert response_header(lost_response_headers, "Retry-After") is None
assert lost_body == b'{"error":"route_runtime_lost"}', lost_body
assert attempts(lost_case) == lost_attempts_before + 1
assert_request_integrity(last_request(lost_case), lost_path, body, lost_headers)

expired_route_id = f"route-expired-{contract_run}"
status, expired_headers, expired_body = request(
    "POST",
    f"/agents/route-contract/api/stream?case=route-expired-{contract_run}&status=410",
    b"{}",
    {
        "Content-Type": "application/json",
        "X-Mbox-Route-ID": expired_route_id,
    },
)
assert status == 410, status
assert response_header(expired_headers, "X-Mbox-Route-ID") == expired_route_id
assert expired_body == b'{"error":"route_expired"}', expired_body
assert expired_body != lost_body

released_route_id = f"route-released-{contract_run}"
released_case = f"route-released-{contract_run}"
released_attempts_before = attempts(released_case)
for expected_increment in (1, 2):
    status, released_headers, released_body = request(
        "POST",
        f"/agents/route-contract/api/stream?case={released_case}&status=410&error=route_released",
        b"{}",
        {
            "Content-Type": "application/json",
            "X-Mbox-Route-ID": released_route_id,
        },
    )
    assert status == 410, status
    assert response_header(released_headers, "X-Mbox-Route-ID") == released_route_id
    assert released_body == b'{"error":"route_released"}', released_body
    assert attempts(released_case) == released_attempts_before + expected_increment

status, fresh_headers, _ = request(
    "POST",
    f"/agents/route-contract/api/stream?"
    f"case=route-after-release-{contract_run}&chunks=1&delay_ms=0",
    b"{}",
    {"Content-Type": "application/json"},
)
assert status == 200, status
fresh_route_id = response_header(fresh_headers, "X-Mbox-Route-ID")
assert fresh_route_id and fresh_route_id != released_route_id

deletion_case = f"runtime-deletion-pending-{contract_run}"
deletion_route_id = f"route-deletion-pending-{contract_run}"
deletion_attempts_before = attempts(deletion_case)
status, deletion_headers, deletion_body = request(
    "POST",
    f"/agents/route-contract/api/stream?case={deletion_case}&status=503&"
    "error=runtime_deletion_in_progress&retry_after=3",
    b"{}",
    {
        "Content-Type": "application/json",
        "X-Mbox-Route-ID": deletion_route_id,
    },
)
assert status == 503, status
assert response_header(deletion_headers, "X-Mbox-Route-ID") == deletion_route_id
assert response_header(deletion_headers, "Retry-After") == "3"
assert deletion_body == b'{"error":"runtime_deletion_in_progress"}'
assert attempts(deletion_case) == deletion_attempts_before + 1

disconnect_case = f"route-disconnect-{contract_run}"
attempts_before = attempts(disconnect_case)
status, _, _ = request(
    "POST",
    f"/agents/route-contract/api/stream?case={disconnect_case}&disconnect_before_headers=1",
    b"{}",
    {"Content-Type": "application/json"},
)
assert status == 502, status
assert attempts(disconnect_case) == attempts_before + 1

stream_case = f"route-stream-interrupt-{contract_run}"
stream_route_id = f"route-stream-id-{contract_run}"
stream_request_id = f"request-stream-id-{contract_run}"
stream_path = (
    f"/agents/route-contract/api/stream?case={stream_case}&chunks=3&delay_ms=0&"
    "disconnect_first=1&disconnect_after_chunks=1&"
    "business_query=gateway-log-query-sentinel-7f43"
)
stream_headers = {
    **headers,
    "X-Mbox-Route-ID": stream_route_id,
    "X-Request-ID": stream_request_id,
}
stream_attempts_before = attempts(stream_case)
client = connection(GATEWAY)
client.request("POST", stream_path, body, stream_headers)
response = client.getresponse()
assert response.status == 200, response.status
assert response.getheader("X-Mbox-Route-ID") == stream_route_id
assert response.getheader("X-Request-ID") == stream_request_id
event, stream_echo = next_event(response)
assert event == "request"
assert_request_integrity(stream_echo, stream_path, body, stream_headers)
event, chunk = next_event(response)
assert event == "chunk" and chunk == {"index": 0}, (event, chunk)
try:
    next_event(response)
except AssertionError as error:
    assert "ended before the done event" in str(error), error
else:
    raise AssertionError("interrupted SSE unexpectedly reached another event")
client.close()
assert attempts(stream_case) == stream_attempts_before + 1

# Client policy owns the retry. Reuse the exact URL, Route ID, request ID and body.
client = connection(GATEWAY)
client.request("POST", stream_path, body, stream_headers)
response = client.getresponse()
assert response.status == 200, response.status
assert response.getheader("X-Mbox-Route-ID") == stream_route_id
assert response.getheader("X-Request-ID") == stream_request_id
event, retry_echo = next_event(response)
assert event == "request"
assert_request_integrity(retry_echo, stream_path, body, stream_headers)
while event != "done":
    event, _ = next_event(response)
client.close()
assert attempts(stream_case) == stream_attempts_before + 2

invalid_trace_headers = {
    "Content-Type": "application/json",
    "traceparent": "invalid-traceparent",
}
client = connection(GATEWAY)
client.request(
    "POST",
    "/agents/trace-test/api/stream?chunks=1&delay_ms=0",
    b"{}",
    invalid_trace_headers,
)
response = client.getresponse()
assert response.status == 200, response.status
event, invalid_trace_echo = next_event(response)
assert event == "request"
assert traceparent_pattern.fullmatch(invalid_trace_echo["traceparent"])
assert invalid_trace_echo["traceparent"] != "invalid-traceparent"
while event != "done":
    event, _ = next_event(response)
client.close()

status, response_headers, _ = request(
    "POST",
    "/agents/test-agent/api/stream?status=403",
    b"{}",
    {"Content-Type": "application/json"},
)
assert status == 403, status
assert response_headers.get("X-Request-ID"), "gateway did not create X-Request-ID"
assert request("GET", "/agents/test-agent/api/stream")[0] == 200
assert request("GET", "/agents/test-agent/runtimes/rt-test/document/example")[0] == 200
assert request("POST", "/internal/status")[0] == 404
assert request("POST", "/v1/agents/test-agent/publish")[0] != 404
assert request("POST", "/v1/agents/test-agent/offline/preview")[0] != 404
assert request("POST", "/v1/agents/test-agent/offline")[0] != 404
assert request("POST", "/v1/agents/test-agent/restore")[0] != 404
assert request("GET", "/v1/agents/test-agent/operations/operation-one")[0] == 404
assert request("POST", "/v1/agents/test-agent/runtimes/deletions/preview")[0] != 404
assert request("POST", "/v1/agents/test-agent/runtimes/deletions")[0] != 404
assert request("GET", "/v1/agents/test-agent/runtimes/deletions/operation-one")[0] == 404
assert request("POST", "/v1/agents/test-agent/runtimes/deletions/operation-one/retry")[0] == 404

oversized_body = request(
    "POST",
    "/agents/test-agent/api/stream",
    b"x" * 16384,
    {"Content-Type": "application/octet-stream"},
)
assert oversized_body[0] == 413, oversized_body[0]
oversized_header = request(
    "POST",
    "/agents/test-agent/api/stream",
    b"{}",
    {"Content-Type": "application/json", "X-Oversized": "x" * 20000},
)
assert oversized_header[0] in (400, 431), oversized_header[0]
oversized_uri = request("POST", "/agents/test-agent/api/stream?padding=" + "x" * 20000)
assert oversized_uri[0] in (400, 414), oversized_uri[0]
oversized_upstream_header = request(
    "POST",
    "/agents/test-agent/api/stream?response_header_bytes=20000",
    b"{}",
    {"Content-Type": "application/json"},
)
assert oversized_upstream_header[0] == 502, oversized_upstream_header[0]

before = stats()["cancelled"]
client = connection(GATEWAY)
client.request(
    "POST",
    "/agents/test-agent/api/stream?chunks=100&delay_ms=100",
    b"{}",
    headers,
)
response = client.getresponse()
next_event(response)
client.close()
deadline = time.monotonic() + 8
while time.monotonic() < deadline and stats()["cancelled"] <= before:
    time.sleep(0.2)
assert stats()["cancelled"] > before, "client cancellation did not reach Dispatcher"

print(
    "gateway e2e: credentials, IDs, trace context, failover errors, "
    "new route provisioning retry contract, no replay, SSE retry contract, "
    "runtime-deletion isolation and cancellation passed"
)
