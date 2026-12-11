from __future__ import annotations

from collections.abc import Callable
from typing import Any
from urllib.parse import quote

import httpx


class PlatformAPIError(RuntimeError):
    def __init__(self, status_code: int, code: str) -> None:
        super().__init__(code)
        self.status_code = status_code
        self.code = code


class PlatformLifecycleClient:
    def __init__(
        self,
        base_url: str,
        token: str = "",
        actor: str = "mboxmonitor",
        timeout_seconds: float = 10,
        client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._actor = actor
        self._timeout_seconds = timeout_seconds
        self._client_factory = client_factory

    def _client(self) -> httpx.AsyncClient:
        if self._client_factory is not None:
            return self._client_factory()
        return httpx.AsyncClient(timeout=httpx.Timeout(self._timeout_seconds))

    async def _request(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        headers = {
            "X-Mbox-Actor": self._actor,
            "Accept": "application/json",
        }
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        async with self._client() as client:
            response = await client.request(
                method,
                f"{self._base_url}{path}",
                headers=headers,
                json=payload,
                params=params,
            )
        if response.status_code == 204 and method == "GET" and path.endswith("/deletions"):
            return {"phase": "AgentAbsent"}
        try:
            body = response.json()
        except ValueError as exc:
            raise PlatformAPIError(response.status_code, "platform_non_json_response") from exc
        if not response.is_success:
            code = body.get("error") if isinstance(body, dict) else None
            raise PlatformAPIError(
                response.status_code, code or f"platform_http_{response.status_code}"
            )
        if not isinstance(body, dict):
            raise PlatformAPIError(response.status_code, "platform_invalid_response")
        return body

    async def statistics(
        self,
        *,
        route_id: str | None = None,
        runtime_id: str | None = None,
        worker_pool_id: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        targets = {
            "route_id": route_id,
            "runtime_id": runtime_id,
            "worker_pool_id": worker_pool_id,
        }
        params = {key: value for key, value in targets.items() if value}
        if len(params) != 1:
            raise ValueError("exactly one statistics target is required")
        if run_id:
            params["run_id"] = run_id
        return await self._request("GET", "/internal/statistics", params=params)

    async def route_action(self, route_id: str, action: str) -> dict[str, Any]:
        encoded = quote(route_id, safe="")
        if action == "release":
            return await self._request("DELETE", f"/internal/routes/{encoded}")
        if action not in {"dormant", "wake"}:
            raise ValueError(f"unsupported Route action: {action}")
        return await self._request("POST", f"/internal/routes/{encoded}/{action}")

    async def runtime_action(self, runtime_id: str, action: str) -> dict[str, Any]:
        encoded = quote(runtime_id, safe="")
        if action == "delete":
            return await self._request("DELETE", f"/internal/runtimes/{encoded}")
        if action not in {"start", "stop"}:
            raise ValueError(f"unsupported Runtime action: {action}")
        return await self._request("POST", f"/internal/runtimes/{encoded}/{action}")

    async def agent_serving_action(self, agent_id: str, action: str) -> dict[str, Any]:
        if action not in {"online", "offline"}:
            raise ValueError(f"unsupported Agent serving action: {action}")
        encoded = quote(agent_id, safe="")
        return await self._request("POST", f"/internal/agents/{encoded}/{action}")

    async def publish_agent(
        self,
        agent_id: str,
        worker_pool_id: str,
        version: str | None = None,
        image: str | None = None,
        runtime_spec: str | None = None,
        agent_name: str | None = None,
        runtime_allocation_mode: str = "shared",
        runtime_replicas: int = 0,
        parameters: dict[str, str] | None = None,
        config_ref: dict[str, str] | None = None,
        secret_refs: list[dict[str, str]] | None = None,
        agent_slug: str | None = None,
    ) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        payload = {"worker_pool_id": worker_pool_id}
        optional = {
            "agent_slug": agent_slug,
            "agent_name": agent_name,
            "version": version,
            "image": image,
            "runtime_spec": runtime_spec,
            "runtime_allocation_mode": runtime_allocation_mode,
            "runtime_replicas": runtime_replicas,
            "parameters": parameters,
            "config_ref": config_ref,
            "secret_refs": secret_refs,
        }
        payload.update({key: value for key, value in optional.items() if value is not None})
        return await self._request(
            "POST",
            f"/v1/agents/{encoded}/publish",
            payload=payload,
        )

    async def agent_by_slug(self, agent_slug: str) -> dict[str, Any]:
        encoded = quote(agent_slug, safe="")
        return await self._request("GET", f"/v1/agents/slugs/{encoded}")

    async def update_revision_traffic(
        self, agent_id: str, revisions: list[dict[str, Any]]
    ) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request(
            "PUT",
            f"/v1/agents/{encoded}/revisions/traffic",
            payload={"revisions": revisions},
        )

    async def agent_status(self, agent_id: str) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request("GET", f"/v1/agents/{encoded}")

    async def preview_agent_offline(self, agent_id: str) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request("POST", f"/v1/agents/{encoded}/offline/preview")

    async def create_agent_offline(
        self, agent_id: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request(
            "POST", f"/v1/agents/{encoded}/offline",
            payload=payload,
        )

    async def create_agent_restore(
        self, agent_id: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request(
            "POST", f"/v1/agents/{encoded}/restore",
            payload=payload,
        )

    async def agent_operation(self, agent_id: str) -> dict[str, Any]:
        encoded_agent = quote(agent_id, safe="")
        return await self._request(
            "GET", f"/v1/agents/{encoded_agent}/operations"
        )

    async def preview_runtime_deletion(self, agent_id: str) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request("POST", f"/v1/agents/{encoded}/runtimes/deletions/preview")

    async def create_runtime_deletion(
        self,
        agent_id: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request(
            "POST",
            f"/v1/agents/{encoded}/runtimes/deletions",
            payload=payload,
            idempotency_key=idempotency_key,
        )

    async def runtime_deletion(self, agent_id: str) -> dict[str, Any]:
        encoded_agent = quote(agent_id, safe="")
        return await self._request(
            "GET",
            f"/v1/agents/{encoded_agent}/runtimes/deletions",
        )

    async def retry_runtime_deletion(self, agent_id: str) -> dict[str, Any]:
        encoded_agent = quote(agent_id, safe="")
        return await self._request(
            "POST",
            f"/v1/agents/{encoded_agent}/runtimes/deletions:retry",
        )

    async def create_agent_deletion(
        self,
        agent_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        encoded = quote(agent_id, safe="")
        return await self._request(
            "DELETE",
            f"/v1/agents/{encoded}",
            payload=payload,
        )

    async def agent_deletion(self, agent_id: str) -> dict[str, Any]:
        encoded_agent = quote(agent_id, safe="")
        return await self._request(
            "GET",
            f"/v1/agents/{encoded_agent}/deletions",
        )

    async def retry_agent_deletion(self, agent_id: str) -> dict[str, Any]:
        encoded_agent = quote(agent_id, safe="")
        current = await self.agent_deletion(agent_id)
        return await self._request(
            "POST",
            f"/v1/agents/{encoded_agent}/deletions:retry",
            params={"expected_retry_generation": str(current.get("retry_generation", 0))},
        )
