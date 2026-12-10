"""Internal Worker endpoints for Agent UI cookie sessions and proxy context."""

from __future__ import annotations

import re
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from mboxmgr.core.config import get_settings
from mboxmgr.runtimes.dependencies import get_runtime_manager
from mboxmgr.runtimes.manager import RuntimeManager
from mboxmgr.runtimes.models import RuntimePhase

router = APIRouter(prefix="/internal/agent-ui", tags=["agent-ui"])
RuntimeManagerDependency = Annotated[RuntimeManager, Depends(get_runtime_manager)]

_SLUG_PATTERN = re.compile(r"^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$")
_AUTH_METHODS = {"api_key", "platform_user", "oauth2"}


def _required_header(request: Request, name: str) -> str:
    value = request.headers.get(name, "").strip()
    if not value:
        raise HTTPException(status_code=400, detail=f"Missing {name}")
    return value


def _public_context(request: Request) -> tuple[str, str, str, bool]:
    slug = _required_header(request, "X-Agent-Slug")
    if len(slug) < 3 or len(slug) > 63 or _SLUG_PATTERN.fullmatch(slug) is None:
        raise HTTPException(status_code=400, detail="Invalid X-Agent-Slug")
    scheme = _required_header(request, "X-Forwarded-Proto").lower()
    if scheme not in {"http", "https"}:
        raise HTTPException(status_code=400, detail="Invalid X-Forwarded-Proto")
    host = _required_header(request, "X-Forwarded-Host")
    if "\r" in host or "\n" in host or "/" in host or chr(92) in host:
        raise HTTPException(status_code=400, detail="Invalid X-Forwarded-Host")
    port = _required_header(request, "X-Forwarded-Port")
    if not port.isdigit() or not 1 <= int(port) <= 65_535:
        raise HTTPException(status_code=400, detail="Invalid X-Forwarded-Port")
    return slug, scheme, port, scheme == "https"


def _cookie_names(slug: str) -> tuple[str, str, str]:
    namespace = slug
    return (
        f"AGENT_UI_SESSION_ID_{namespace}",
        f"AGENT_UI_SESSION_FLAG_{namespace}",
        f"AGENT_UI_AUTH_METHOD_{namespace}",
    )


def _raw_token(value: str) -> str:
    token = value.strip()
    if token[:7].lower() == "bearer ":
        token = token[7:].strip()
    return token


async def _running_runtime(request: Request, manager: RuntimeManager) -> int:
    agent_id = _required_header(request, "X-Mbox-Agent-ID")
    runtime_id = _required_header(request, "X-Mbox-Runtime-ID")
    runtime = await manager.get(runtime_id, agent_id)
    if runtime is None:
        raise HTTPException(status_code=404, detail="Runtime not found")
    if runtime.state != RuntimePhase.RUNNING:
        raise HTTPException(status_code=403, detail=f"Runtime is {runtime.state.value}")
    port = runtime.components["agent"].port
    if port is None:
        raise HTTPException(status_code=503, detail="Runtime upstream is unavailable")
    return port


@router.api_route("/session", methods=["POST", "DELETE"])
async def agent_ui_session(
    request: Request,
    manager: RuntimeManagerDependency,
) -> Response:
    """Create or delete an Agent-scoped Worker cookie session."""
    await _running_runtime(request, manager)
    slug, _, _, secure = _public_context(request)
    session_name, flag_name, method_name = _cookie_names(slug)
    response = Response(
        content='{"success":true}',
        status_code=status.HTTP_200_OK,
        media_type="application/json",
        headers={"Cache-Control": "no-store"},
    )
    if request.method == "DELETE":
        response.delete_cookie(
            session_name,
            path="/",
            secure=secure,
            httponly=True,
            samesite="strict",
        )
        response.delete_cookie(flag_name, path="/", secure=secure, samesite="strict")
        response.delete_cookie(method_name, path="/", secure=secure, samesite="strict")
        return response

    token = _raw_token(_required_header(request, "X-Auth-Token"))
    if not token:
        raise HTTPException(status_code=400, detail="Invalid X-Auth-Token")
    auth_method = _required_header(request, "X-Agent-Auth-Method").lower()
    if auth_method not in _AUTH_METHODS:
        raise HTTPException(status_code=400, detail="Invalid X-Agent-Auth-Method")
    max_age = get_settings().agent_ui_session_ttl_seconds
    response.set_cookie(
        session_name,
        token,
        max_age=max_age,
        path="/",
        secure=secure,
        httponly=True,
        samesite="strict",
    )
    response.set_cookie(flag_name, "1", max_age=max_age, path="/", secure=secure, samesite="strict")
    response.set_cookie(
        method_name,
        auth_method,
        max_age=max_age,
        path="/",
        secure=secure,
        samesite="strict",
    )
    return response


@router.get("/request-context", status_code=204)
async def agent_ui_request_context(
    request: Request,
    manager: RuntimeManagerDependency,
) -> Response:
    """Resolve the dynamic Runtime port and optional Agent-scoped cookie credential."""
    runtime_port = await _running_runtime(request, manager)
    settings = get_settings()
    local_mock = (
        settings.agent_mock_enabled
        and request.headers.get("X-Mbox-Agent-ID") == settings.agent_mock_id
        and request.headers.get("X-Mbox-Runtime-ID") == settings.agent_mock_runtime_id
        and not any(
            name in request.headers
            for name in (
                "X-Agent-Slug",
                "X-Forwarded-Proto",
                "X-Forwarded-Host",
                "X-Forwarded-Port",
            )
        )
    )
    slug = settings.agent_mock_id if local_mock else _public_context(request)[0]
    session_name, _, method_name = _cookie_names(slug)
    headers = {"X-Agent-Port": str(runtime_port)}
    cookie_token = _raw_token(request.cookies.get(session_name, ""))
    cookie_method = request.cookies.get(method_name, "").strip().lower()
    client_authorization = request.headers.get("Authorization", "").strip()
    client_method = request.headers.get("X-Agent-Auth-Method", "").strip().lower()
    if client_method and client_method not in _AUTH_METHODS:
        raise HTTPException(status_code=400, detail="Invalid X-Agent-Auth-Method")
    effective_authorization = client_authorization
    effective_method = client_method
    if not effective_authorization and cookie_token and cookie_method in _AUTH_METHODS:
        effective_authorization = f"Bearer {cookie_token}"
        effective_method = cookie_method
    if effective_authorization:
        headers["X-Mbox-Effective-Authorization"] = effective_authorization
    if effective_method:
        headers["X-Mbox-Effective-Auth-Method"] = effective_method
    if cookie_token and cookie_method in _AUTH_METHODS:
        headers.update(
            {
                "X-Mbox-Session-Token": cookie_token,
                "X-Mbox-Session-Auth-Method": cookie_method,
            }
        )
    return Response(status_code=204, headers=headers)
