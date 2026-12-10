from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from fastapi.responses import JSONResponse

from mboxmgr.core.metrics import CONTENT_TYPE, render_metrics
from mboxmgr.runtimes.dependencies import get_runtime_manager
from mboxmgr.runtimes.manager import (
    RuntimeConflictError,
    RuntimeManager,
    RuntimeUnavailableError,
)
from mboxmgr.runtimes.models import ManagerPhase, ManagerStatus

router = APIRouter(prefix="/internal", tags=["system"])
RuntimeManagerDependency = Annotated[RuntimeManager, Depends(get_runtime_manager)]


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(manager: RuntimeManagerDependency) -> Response:
    manager_status = await manager.status()
    payload = {"status": "ready", "manager_state": manager_status.state.value}
    if manager_status.state == ManagerPhase.READY:
        return JSONResponse(payload)
    payload["status"] = "not_ready"
    return JSONResponse(payload, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get("/status", response_model=ManagerStatus)
async def manager_status(manager: RuntimeManagerDependency) -> ManagerStatus:
    return await manager.status()


@router.post("/drain", response_model=ManagerStatus)
async def drain(
    manager: RuntimeManagerDependency,
    wait: Annotated[bool, Query()] = False,
) -> ManagerStatus:
    try:
        return await manager.drain(wait=wait)
    except RuntimeUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc
    except RuntimeConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc


@router.get("/metrics", include_in_schema=False)
async def metrics(manager: RuntimeManagerDependency) -> Response:
    await manager.capacity()
    return Response(content=render_metrics(), media_type=CONTENT_TYPE)
