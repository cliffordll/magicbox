#!/usr/bin/env python3
"""Validate the metrics contract and public observability boundary."""

from __future__ import annotations

import http.client
import os
import re
import time
import urllib.request
from urllib.parse import urlsplit


GATEWAY = urlsplit(os.environ.get("GATEWAY_URL", "http://127.0.0.1:19080"))
METRICS_URL = os.environ.get(
    "METRICS_URL", "http://127.0.0.1:19291/apisix/prometheus/metrics"
)
SENTINELS = (
    "gateway-log-auth-sentinel-7f43",
    "gateway-log-cookie-sentinel-7f43",
    "gateway-log-body-sentinel-7f43",
    "gateway-log-query-sentinel-7f43",
    "gateway-log-internal-sentinel-7f43",
    "gateway-log-route-sentinel-7f43",
    "gateway-log-runtime-sentinel-7f43",
    "dev-only-mboxgw-admin-key",
    "dev-only-mboxgw-dispatcher-token",
)


def public_status(path: str) -> int:
    client = http.client.HTTPConnection(GATEWAY.hostname, GATEWAY.port, timeout=10)
    client.request("GET", path)
    response = client.getresponse()
    response.read()
    client.close()
    return response.status


def labels(line: str) -> dict[str, str]:
    return {
        key: value
        for key, value in re.findall(r'(\w+)="((?:\\.|[^"])*)"', line)
    }


deadline = time.monotonic() + 15
metrics = ""
status_series: list[dict[str, str]] = []
while time.monotonic() < deadline:
    metrics = urllib.request.urlopen(METRICS_URL, timeout=10).read().decode()
    status_series = [
        labels(line)
        for line in metrics.splitlines()
        if line.startswith("mboxgw_http_status{")
    ]
    if {item.get("code") for item in status_series} >= {"200", "429", "502"}:
        break
    time.sleep(0.5)

for sentinel in SENTINELS:
    assert sentinel not in metrics, "sensitive value found in metrics"
assert any(
    item.get("code") == "200" and item.get("response_source") == "upstream"
    for item in status_series
), status_series
assert any(
    item.get("code") == "429" and item.get("response_source") == "apisix"
    for item in status_series
), status_series
assert any(
    item.get("code") == "502" and item.get("response_source") == "nginx"
    for item in status_series
), status_series
assert all("completion" in item for item in status_series), status_series
assert any(item.get("completion") == "" for item in status_series), status_series

assert "mboxgw_http_latency_bucket{" in metrics
assert "mboxgw_nginx_http_current_connections{state=\"active\"}" in metrics
assert public_status("/apisix/prometheus/metrics") == 404
assert public_status("/apisix/admin/routes") == 404

print("gateway observability e2e: metrics classification and public boundary passed")
