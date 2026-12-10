import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from mboxmgr.routers.runtimes import router, translate_error
from mboxmgr.runtimes.dependencies import get_runtime_manager
from mboxmgr.runtimes.manager import (
    RuntimeConflictError,
    RuntimeLimitError,
    RuntimeNotFoundError,
    RuntimeSpecNotFoundError,
    RuntimeSpecValidationError,
    RuntimeTimeoutError,
    RuntimeUnavailableError,
)
from mboxmgr.runtimes.models import ComponentStatus, RuntimePhase, RuntimeStatus


def runtime_status(state: RuntimePhase) -> RuntimeStatus:
    return RuntimeStatus(
        runtime_id="runtime-contract",
        generation=1,
        agent_id="agent-contract",
        runtime_spec="agent-mock-v1",
        version="agent-mock-v1",
        state=state,
        components={"agent": ComponentStatus(state=state)},
    )


@pytest.mark.parametrize(
    ("error", "expected_status"),
    [
        (RuntimeNotFoundError("missing"), 404),
        (RuntimeConflictError("conflict"), 409),
        (RuntimeSpecNotFoundError("unknown spec"), 422),
        (RuntimeSpecValidationError("invalid parameters"), 422),
        (RuntimeLimitError("full"), 429),
        (RuntimeUnavailableError("draining"), 503),
        (RuntimeTimeoutError("control timeout"), 504),
    ],
)
def test_platform_error_contract(error: Exception, expected_status: int) -> None:
    assert translate_error(error).status_code == expected_status


def test_platform_start_contract_distinguishes_accepted_and_idempotent() -> None:
    class StubManager:
        result = runtime_status(RuntimePhase.STARTING)

        async def accept_start(self, *args, **kwargs) -> RuntimeStatus:
            return self.result

    manager = StubManager()
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_runtime_manager] = lambda: manager
    path = "/internal/agents/agent-contract/runtimes"
    payload = {"runtime_id": "runtime-contract", "runtime_spec": "agent-mock-v1"}

    with TestClient(app) as client:
        accepted = client.post(path, json=payload)
        manager.result = runtime_status(RuntimePhase.RUNNING)
        idempotent = client.post(path, json=payload)

    assert accepted.status_code == 202
    assert accepted.json()["state"] == "starting"
    assert idempotent.status_code == 200
    assert idempotent.json()["state"] == "running"
