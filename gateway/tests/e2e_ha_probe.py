#!/usr/bin/env python3
"""Issue one in-cluster request used while the Gateway rolls."""

from __future__ import annotations

import http.client


client = http.client.HTTPConnection(
    "mboxgw-gateway.mboxgateway-system.svc.cluster.local", 80, timeout=5
)
client.request(
    "POST",
    "/agents/ha-probe/api/stream?chunks=1&delay_ms=10",
    body=b"{}",
    headers={"Content-Type": "application/json", "Accept": "text/event-stream"},
)
response = client.getresponse()
body = response.read()
client.close()
assert response.status == 200, response.status
assert b"event: done" in body, body
