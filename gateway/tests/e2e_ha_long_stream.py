#!/usr/bin/env python3
"""Keep an SSE request open against one APISIX pod during its termination."""

from __future__ import annotations

import http.client
import os


target = os.environ["TARGET_HOST"]
client = http.client.HTTPConnection(target, 9080, timeout=120)
client.request(
    "POST",
    "/agents/ha-drain/api/stream?chunks=50&delay_ms=1500",
    body=b"{}",
    headers={"Content-Type": "application/json", "Accept": "text/event-stream"},
)
response = client.getresponse()
assert response.status == 200, response.status

first_event = bytearray()
while b"\n\n" not in first_event:
    line = response.readline()
    assert line, "SSE response ended before its first event"
    first_event.extend(line)
print("started", flush=True)

remainder = response.read()
client.close()
assert b"event: done" in remainder, remainder[-1024:]
print("completed", flush=True)
