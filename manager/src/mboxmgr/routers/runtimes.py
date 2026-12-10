from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status

from mboxmgr.runtimes.dependencies import get_runtime_manager
from mboxmgr.runtimes.manager import (
    FaultInjectionDisabledError,
    RuntimeConflictError,
    RuntimeLimitError,
    RuntimeManager,
    RuntimeNotFoundError,
    RuntimeSpecNotFoundError,
    RuntimeSpecValidationError,
    RuntimeTimeoutError,
    RuntimeUnavailableError,
)
from mboxmgr.runtimes.models import (
    AgentListResponse,
    AgentRuntimeListResponse,
    AgentSummary,
    CapacityStatus,
    RuntimeFaultResult,
    RuntimeListResponse,
    RuntimeLogsResponse,
    RuntimePhase,
    RuntimeStatus,
    RuntimeSummary,
    StartRuntimeRequest,
)

router = APIRouter(prefix="/internal", tags=["runtimes"])
RuntimeManagerDependency = Annotated[RuntimeManager, Depends(get_runtime_manager)]


@router.get("/capacity", response_model=CapacityStatus)
async def capacity(manager: RuntimeManagerDependency) -> CapacityStatus:
    return await manager.capacity()


def translate_error(exc: Exception) -> HTTPException:
    if isinstance(exc, FaultInjectionDisabledError):
        code = status.HTTP_403_FORBIDDEN
    elif isinstance(exc, RuntimeNotFoundError):
        code = status.HTTP_404_NOT_FOUND
    elif isinstance(exc, (RuntimeSpecNotFoundError, RuntimeSpecValidationError)):
        code = status.HTTP_422_UNPROCESSABLE_CONTENT
    elif isinstance(exc, RuntimeLimitError):
        code = status.HTTP_429_TOO_MANY_REQUESTS
    elif isinstance(exc, RuntimeUnavailableError):
        code = status.HTTP_503_SERVICE_UNAVAILABLE
    elif isinstance(exc, RuntimeTimeoutError):
        code = status.HTTP_504_GATEWAY_TIMEOUT
    else:
        code = status.HTTP_409_CONFLICT
    return HTTPException(status_code=code, detail=str(exc))


@router.get("/agents", response_model=AgentListResponse)
async def list_agents(manager: RuntimeManagerDependency) -> AgentListResponse:
    agents = await manager.agents()
    return AgentListResponse(
        items=[
            AgentSummary.from_runtimes(agent_id, runtimes) for agent_id, runtimes in agents.items()
        ]
    )


@router.get("/agents/{agent_id}", response_model=AgentSummary)
async def agent_status(agent_id: str, manager: RuntimeManagerDependency) -> AgentSummary:
    if not await manager.has_agent(agent_id):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Agent not found")
    runtimes = await manager.list(agent_id)
    return AgentSummary.from_runtimes(agent_id, runtimes)


@router.get("/runtimes", response_model=RuntimeListResponse)
async def list_runtimes(
    manager: RuntimeManagerDependency,
    agent_id: str | None = None,
) -> RuntimeListResponse:
    runtimes = await manager.list(agent_id)
    return RuntimeListResponse(items=[RuntimeSummary.from_status(runtime) for runtime in runtimes])


@router.get("/agents/{agent_id}/runtimes", response_model=AgentRuntimeListResponse)
async def list_agent_runtimes(
    agent_id: str,
    manager: RuntimeManagerDependency,
) -> AgentRuntimeListResponse:
    if not await manager.has_agent(agent_id):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Agent not found")
    runtimes = await manager.list(agent_id)
    return AgentRuntimeListResponse(
        agent_id=agent_id,
        items=[RuntimeSummary.from_status(runtime) for runtime in runtimes],
    )


@router.post(
    "/agents/{agent_id}/runtimes",
    response_model=RuntimeStatus,
    status_code=status.HTTP_202_ACCEPTED,
)
async def start_runtime(
    agent_id: str,
    manager: RuntimeManagerDependency,
    payload: StartRuntimeRequest,
    response: Response,
    create_only: Annotated[bool, Query()] = False,
) -> RuntimeStatus:
    try:
        runtime = await manager.accept_start(
            agent_id,
            payload.runtime_id,
            payload.runtime_spec,
            runtime_parameters=payload.parameters,
            generation=payload.generation,
            create_only=create_only,
        )
        if runtime.state != RuntimePhase.STARTING:
            response.status_code = status.HTTP_200_OK
        return runtime
    except (
        RuntimeConflictError,
        RuntimeLimitError,
        RuntimeSpecNotFoundError,
        RuntimeSpecValidationError,
        RuntimeUnavailableError,
    ) as exc:
        raise translate_error(exc) from exc


@router.get("/agents/{agent_id}/runtimes/{runtime_id}", response_model=RuntimeStatus)
async def runtime_status(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> RuntimeStatus:
    runtime = await manager.get(runtime_id, agent_id)
    if runtime is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Runtime not found")
    return runtime


@router.get("/agents/{agent_id}/runtimes/{runtime_id}/upstream", status_code=204)
async def runtime_upstream(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> Response:
    """Resolve a running Runtime for an internal Nginx data-plane proxy."""
    runtime = await manager.get(runtime_id, agent_id)
    if runtime is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Runtime not found")
    if runtime.state != RuntimePhase.RUNNING:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Runtime is {runtime.state.value}",
        )
    port = runtime.components["agent"].port
    if port is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Runtime upstream is unavailable",
        )
    return Response(status_code=204, headers={"X-Agent-Port": str(port)})


@router.get(
    "/agents/{agent_id}/runtimes/{runtime_id}/logs",
    response_model=RuntimeLogsResponse,
)
async def runtime_logs(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
    tail: Annotated[int, Query(ge=1, le=10_000)] = 200,
    stream: Literal["all", "stdout", "stderr"] = "all",
) -> RuntimeLogsResponse:
    try:
        return await manager.logs(agent_id, runtime_id, tail, stream)
    except RuntimeNotFoundError as exc:
        raise translate_error(exc) from exc


@router.post("/agents/{agent_id}/runtimes/{runtime_id}/stop", response_model=RuntimeStatus)
async def stop_runtime(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
    expected_generation: Annotated[int | None, Query(ge=1)] = None,
) -> RuntimeStatus:
    try:
        return await manager.stop(agent_id, runtime_id, expected_generation=expected_generation)
    except (RuntimeConflictError, RuntimeNotFoundError) as exc:
        raise translate_error(exc) from exc


@router.post(
    "/agents/{agent_id}/runtimes/{runtime_id}/faults/process/crash",
    response_model=RuntimeFaultResult,
)
async def inject_runtime_process_crash(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> RuntimeFaultResult:
    try:
        return await manager.inject_process_crash(agent_id, runtime_id)
    except (
        FaultInjectionDisabledError,
        RuntimeConflictError,
        RuntimeNotFoundError,
    ) as exc:
        raise translate_error(exc) from exc


@router.post(
    "/agents/{agent_id}/runtimes/{runtime_id}/start",
    response_model=RuntimeStatus,
    status_code=status.HTTP_202_ACCEPTED,
)
async def start_persisted_runtime(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
    response: Response,
) -> RuntimeStatus:
    try:
        runtime = await manager.accept_persisted_start(agent_id, runtime_id)
        if runtime.state != RuntimePhase.STARTING:
            response.status_code = status.HTTP_200_OK
        return runtime
    except (
        RuntimeConflictError,
        RuntimeLimitError,
        RuntimeNotFoundError,
        RuntimeSpecNotFoundError,
        RuntimeSpecValidationError,
        RuntimeUnavailableError,
    ) as exc:
        raise translate_error(exc) from exc


@router.post(
    "/agents/{agent_id}/runtimes/{runtime_id}/reset",
    response_model=RuntimeStatus,
)
async def reset_runtime(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> RuntimeStatus:
    try:
        return await manager.reset(agent_id, runtime_id)
    except (RuntimeConflictError, RuntimeNotFoundError) as exc:
        raise translate_error(exc) from exc


@router.delete(
    "/agents/{agent_id}/runtimes/{runtime_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_runtime(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> Response:
    try:
        result = await manager.delete(agent_id, runtime_id)
        return Response(
            status_code=status.HTTP_204_NO_CONTENT,
            headers={
                "X-Mbox-Delete-Started-At": result.delete_started_at.isoformat().replace(
                    "+00:00", "Z"
                ),
                "X-Mbox-Deleted-At": result.deleted_at.isoformat().replace("+00:00", "Z"),
                "X-Mbox-Delete-Duration-Ms": f"{result.delete_duration_ms:.3f}",
                "X-Mbox-Delete-Result": "deleted" if result.deleted else "already-absent",
            },
        )
    except RuntimeConflictError as exc:
        raise translate_error(exc) from exc


@router.post("/agents/{agent_id}/runtimes/{runtime_id}/pause", response_model=RuntimeStatus)
async def pause_runtime(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> RuntimeStatus:
    try:
        return await manager.pause(agent_id, runtime_id)
    except (RuntimeConflictError, RuntimeNotFoundError) as exc:
        raise translate_error(exc) from exc


@router.post("/agents/{agent_id}/runtimes/{runtime_id}/resume", response_model=RuntimeStatus)
async def resume_runtime(
    agent_id: str,
    runtime_id: str,
    manager: RuntimeManagerDependency,
) -> RuntimeStatus:
    try:
        return await manager.resume(agent_id, runtime_id)
    except (RuntimeConflictError, RuntimeNotFoundError) as exc:
        raise translate_error(exc) from exc
