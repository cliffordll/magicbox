"""Read MagicBox Gateway metrics from a configured Prometheus server."""

import asyncio
import json
import math

import httpx

from mboxmonitor.config import Settings


async def gateway_metrics(settings: Settings) -> dict | None:
    if not settings.prometheus_url:
        return None

    job = f"job={json.dumps(settings.gateway_metrics_job, ensure_ascii=False)}"
    requests = f"sum by (route) (rate(apisix_http_status{{{job}}}[5m]))"
    errors = f'sum by (route) (rate(apisix_http_status{{{job},code=~"5.."}}[5m]))'
    latency = (
        "histogram_quantile(0.95, sum by (le, route) "
        f'(rate(apisix_http_latency_bucket{{{job},type="request"}}[5m])))'
    )
    url = f"{str(settings.prometheus_url).rstrip('/')}/api/v1/query"
    async with httpx.AsyncClient(timeout=settings.platform_request_timeout_seconds) as client:
        responses = await asyncio.gather(
            *(client.get(url, params={"query": query}) for query in (requests, errors, latency))
        )

    routes: dict[str, dict] = {}
    for field, response in zip(("requests_per_second", "errors_per_second", "p95_latency_ms"),
                               responses, strict=True):
        response.raise_for_status()
        payload = response.json()
        data = payload.get("data", {})
        if payload.get("status") != "success" or data.get("resultType") != "vector":
            raise ValueError("Unexpected result from Prometheus")
        for sample in data["result"]:
            number = float(sample["value"][1])
            if math.isfinite(number):
                route = sample["metric"].get("route") or "(无 Route 标签)"
                routes.setdefault(route, {})[field] = number
    return {"routes": [{"route": name, **values} for name, values in sorted(routes.items())]}
