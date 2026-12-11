#!/usr/bin/env python3
"""Exercise runtime rate and connection limits through a port-forward."""

from __future__ import annotations

import argparse
import http.client
import os
from urllib.parse import SplitResult, urlsplit


GATEWAY = urlsplit(os.environ.get("GATEWAY_URL", "http://127.0.0.1:19080"))


def connection(target: SplitResult = GATEWAY) -> http.client.HTTPConnection:
    return http.client.HTTPConnection(target.hostname, target.port, timeout=10)


def post(agent: str, client_ip: str) -> tuple[int, dict[str, str], bytes]:
    client = connection()
    client.request(
        "POST",
        f"/agents/{agent}/api/stream?chunks=1&delay_ms=0",
        body=b"{}",
        headers={"Content-Type": "application/json", "X-Real-IP": client_ip},
    )
    response = client.getresponse()
    result = response.status, dict(response.getheaders()), response.read()
    client.close()
    return result


def open_stream(agent: str, client_ip: str) -> http.client.HTTPConnection:
    client = connection()
    client.request(
        "POST",
        f"/agents/{agent}/api/stream?chunks=100&delay_ms=100",
        body=b"{}",
        headers={"Content-Type": "application/json", "X-Real-IP": client_ip},
    )
    response = client.getresponse()
    if response.status != 200:
        payload = response.read()
        client.close()
        raise AssertionError(f"could not open stream: {response.status} {payload!r}")
    while True:
        line = response.readline()
        if line.startswith(b"data: "):
            break
        if not line:
            client.close()
            raise AssertionError("stream ended before first data event")
    return client


def assert_rejected(result: tuple[int, dict[str, str], bytes], expected: bytes) -> None:
    status, _, body = result
    assert status == 429, (status, body)
    assert expected in body, body


def rate_source() -> None:
    first = post("rate-source-a", "10.10.0.1")
    assert first[0] == 200, first
    assert_rejected(post("rate-source-b", "10.10.0.1"), b"request rate limit exceeded")


def rate_agent() -> None:
    results = [post("rate-agent", f"10.20.0.{index}") for index in range(1, 5)]
    assert [result[0] for result in results[:3]] == [200, 200, 200]
    assert results[0][1].get("X-Agent-RateLimit-Limit") == "3"
    assert_rejected(results[3], b"request quota exceeded")


def rate_gateway() -> None:
    results = [post(f"rate-global-{index}", f"10.30.0.{index}") for index in range(1, 7)]
    assert [result[0] for result in results[:5]] == [200] * 5
    assert results[0][1].get("X-Gateway-RateLimit-Limit") == "5"
    assert_rejected(results[5], b"request quota exceeded")


def connection_source() -> None:
    held = open_stream("conn-source-a", "10.40.0.1")
    try:
        assert_rejected(post("conn-source-b", "10.40.0.1"), b"connection limit exceeded")
    finally:
        held.close()


def connection_agent() -> None:
    held = open_stream("conn-agent", "10.50.0.1")
    try:
        assert_rejected(post("conn-agent", "10.50.0.2"), b"connection limit exceeded")
    finally:
        held.close()


def connection_gateway() -> None:
    held = [
        open_stream(f"conn-global-{index}", f"10.60.0.{index}")
        for index in range(1, 5)
    ]
    try:
        assert_rejected(post("conn-global-5", "10.60.0.5"), b"connection limit exceeded")
    finally:
        for client in held:
            client.close()


CASES = {
    "rate-source": rate_source,
    "rate-agent": rate_agent,
    "rate-gateway": rate_gateway,
    "connection-source": connection_source,
    "connection-agent": connection_agent,
    "connection-gateway": connection_gateway,
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("case", choices=CASES)
    args = parser.parse_args()
    CASES[args.case]()
    print(f"gateway traffic e2e: {args.case} passed")


if __name__ == "__main__":
    main()
