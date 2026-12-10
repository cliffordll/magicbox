import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import uvicorn
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from mock.server.route_state import (
    BindingEpochError,
    RequestConflictError,
    RouteStateMissingError,
    RouteStateStore,
    RouteStateUnavailableError,
)

AGENT_ID = os.getenv("MBOX_AGENT_ID", "agent-mock")
RUNTIME_ID = os.getenv("MBOX_RUNTIME_ID", "runtime-standalone")
RUNTIME_DIR = os.getenv("MBOX_RUNTIME_DIR", ".mboxmgr/runtimes/runtime-standalone")
RUNTIME_BASE_PATH = os.getenv(
    "MBOX_RUNTIME_BASE_PATH", f"/agents/{AGENT_ID}/runtimes/{RUNTIME_ID}/"
)
STARTED_AT = datetime.now(UTC)
LISTEN_PORT = os.getenv("MBOX_RUNTIME_PORT", "8091")
ROUTE_STATE_PATH = Path(
    os.getenv(
        "MBOX_MOCK_ROUTE_STATE_PATH",
        str(Path(RUNTIME_DIR).resolve().parent / "mock-route-state.sqlite3"),
    )
)
ROUTE_STATE = RouteStateStore(ROUTE_STATE_PATH)
STATE = "running"


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=4000)


class RecoveryRequest(BaseModel):
    route_id: str = Field(min_length=1, max_length=256)
    binding_epoch: int = Field(ge=1)


app = FastAPI(title="Mock Agent Process")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


@app.get("/healthz")
@app.get("/internal/healthz")
async def health() -> dict[str, str]:
    return {"status": "ok", "process": "agent", "agent_id": AGENT_ID}


@app.get("/status")
@app.get("/internal/status")
async def agent_status() -> dict[str, object]:
    return {
        "agent_id": AGENT_ID,
        "runtime_id": RUNTIME_ID,
        "runtime_dir": RUNTIME_DIR,
        "state": STATE,
        "pid": os.getpid(),
        "started_at": STARTED_AT.isoformat(),
        "base_path": RUNTIME_BASE_PATH,
        "capabilities": {
            "healthz": True,
            "pause": True,
            "resume": True,
            "route_recovery": True,
        },
    }


@app.post("/internal/recover")
@app.post("/api/_mbox/recover")
async def recover_route(payload: RecoveryRequest) -> dict[str, object]:
    if STATE != "running":
        raise HTTPException(status_code=409, detail={"error": f"agent_{STATE}"})
    try:
        snapshot = ROUTE_STATE.recover(payload.route_id, payload.binding_epoch)
    except (
        BindingEpochError,
        RouteStateMissingError,
        RouteStateUnavailableError,
    ) as exc:
        raise _route_http_error(exc) from exc
    return {
        "route_id": snapshot.route_id,
        "binding_epoch": snapshot.binding_epoch,
        "state_version": snapshot.state_version,
        "message_count": snapshot.message_count,
        "recovered": True,
    }


@app.post("/stream")
@app.post("/api/stream")
async def stream(
    payload: ChatRequest,
    route_id: Annotated[str | None, Header(alias="X-Mbox-Route-ID")] = None,
    binding_epoch: Annotated[int | None, Header(alias="X-Mbox-Binding-Epoch")] = None,
    request_id: Annotated[str | None, Header(alias="X-Mbox-Request-ID")] = None,
) -> StreamingResponse:
    if STATE != "running":
        raise HTTPException(status_code=409, detail=f"Agent is {STATE}")

    route_context = (route_id, binding_epoch, request_id)
    if any(value is not None for value in route_context) and any(
        value is None for value in route_context
    ):
        raise HTTPException(status_code=400, detail={"error": "route_context_incomplete"})
    if route_id is not None and (
        not 1 <= len(route_id) <= 256
        or not 1 <= len(request_id or "") <= 256
        or binding_epoch is None
        or binding_epoch < 1
    ):
        raise HTTPException(status_code=400, detail={"error": "route_context_invalid"})

    replayed = False
    state_version: int | None = None
    if route_id is None:
        reply = _legacy_reply(payload.message)
    else:
        assert binding_epoch is not None
        assert request_id is not None
        try:
            committed = ROUTE_STATE.commit_message(
                route_id,
                binding_epoch,
                request_id,
                payload.message,
                lambda ordinal: _stateful_reply(payload.message, ordinal),
            )
        except (
            BindingEpochError,
            RequestConflictError,
            RouteStateMissingError,
            RouteStateUnavailableError,
        ) as exc:
            raise _route_http_error(exc) from exc
        reply = committed.response
        replayed = committed.replayed
        state_version = committed.state_version

    async def generate() -> AsyncIterator[str]:
        for character in reply:
            yield character
            await asyncio.sleep(0.015)

    headers = {
        "X-Mbox-Test-Runtime-ID": RUNTIME_ID,
        "X-Mbox-Request-Replayed": str(replayed).lower(),
    }
    if state_version is not None:
        headers["X-Mbox-State-Version"] = str(state_version)
    return StreamingResponse(
        generate(),
        media_type="text/plain; charset=utf-8",
        headers=headers,
    )


def _legacy_reply(message: str) -> str:
    reply = (
        f"我是独立模拟 Agent Process：{AGENT_ID}。\n"
        f"我收到了你的消息：{message}\n\n"
        "这段内容由 8091 端口逐字流式返回，UI 进程只负责展示。"
    )
    return reply.replace("8091", LISTEN_PORT)


def _stateful_reply(message: str, ordinal: int) -> str:
    return (
        f"我是支持 Route 恢复的模拟 Agent：{AGENT_ID}。\n"
        f"这是当前会话已提交的第 {ordinal} 条消息：{message}"
    )


def _route_http_error(error: Exception) -> HTTPException:
    if isinstance(error, BindingEpochError):
        return HTTPException(
            status_code=409,
            detail={"error": error.code, "current_epoch": error.current_epoch},
        )
    if isinstance(error, RequestConflictError):
        return HTTPException(status_code=409, detail={"error": "request_id_conflict"})
    if isinstance(error, RouteStateMissingError):
        return HTTPException(status_code=409, detail={"error": "route_state_missing"})
    return HTTPException(status_code=503, detail={"error": "state_store_unavailable"})


@app.post("/pause")
@app.post("/internal/pause")
async def pause() -> dict[str, str]:
    global STATE
    STATE = "paused"
    return {"state": STATE}


@app.post("/resume")
@app.post("/internal/resume")
async def resume() -> dict[str, str]:
    global STATE
    STATE = "running"
    return {"state": STATE}


def main() -> None:
    required = (
        "MBOX_AGENT_ID",
        "MBOX_RUNTIME_ID",
        "MBOX_RUNTIME_PORT",
        "MBOX_RUNTIME_DIR",
        "MBOX_RUNTIME_BASE_PATH",
    )
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise SystemExit(f"Missing Runtime environment: {', '.join(missing)}")
    runtime_directory = os.path.abspath(RUNTIME_DIR)
    if not os.path.isdir(runtime_directory):
        raise SystemExit(f"Runtime directory does not exist: {runtime_directory}")
    port = int(LISTEN_PORT)
    print(
        f"Mock Agent {AGENT_ID}/{RUNTIME_ID} starting on 127.0.0.1:{port} in {runtime_directory}",
        flush=True,
    )
    uvicorn.run(app, host="127.0.0.1", port=port)


if __name__ == "__main__":
    main()
