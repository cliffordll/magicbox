#!/usr/bin/env python3
"""Validate structured access logs read from stdin."""

from __future__ import annotations

import json
import re
import sys


EXPECTED_KEYS = {
    "time",
    "client_ip",
    "request_id",
    "trace_id",
    "method",
    "route_id",
    "uri",
    "status",
    "bytes_sent",
    "request_time",
    "upstream_status",
    "upstream_response_time",
    "response_completion",
}
TRACE_ID = re.compile(r"^[0-9a-f]{32}$")
entries = []
for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line.startswith("{"):
        continue
    try:
        entry = json.loads(line)
    except json.JSONDecodeError:
        continue
    if entry.get("route_id") == "mbox-agent-business":
        entries.append(entry)

assert entries, "no structured gateway route logs found"
assert all(set(entry) == EXPECTED_KEYS for entry in entries)
assert all("?" not in entry["uri"] for entry in entries)
assert any(entry["request_id"] == "gateway-e2e-request-01" for entry in entries)
assert any(TRACE_ID.fullmatch(entry["trace_id"]) for entry in entries)
assert any(entry["response_completion"] == "OK" for entry in entries)
assert any(entry["response_completion"] == "" for entry in entries)
print("gateway log e2e: structured fields, correlation and interruption passed")
