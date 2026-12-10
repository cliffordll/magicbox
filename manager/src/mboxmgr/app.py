from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from mboxmgr import __version__
from mboxmgr.core.config import get_settings
from mboxmgr.core.metrics import (
    CAPACITY_LEDGER_INCONSISTENCY,
    LOCAL_RUNTIMES,
    RUNTIME_STARTS_IN_PROGRESS,
)
from mboxmgr.core.workspace import Workspace
from mboxmgr.routers import agent_ui, runtimes, system
from mboxmgr.runtimes.manager import RuntimeManager
from mboxmgr.storage.sqlite import SqliteRuntimeRepository
from mmweb.router import router as ui_router


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    workspace = Workspace(settings.workspace)
    workspace.acquire()
    app.state.workspace = workspace
    manager = None
    repository = None
    try:
        repository = SqliteRuntimeRepository(workspace.database_path)
        repository.initialize()
        manager = RuntimeManager(
            log_dir=workspace.runtimes_dir,
            log_max_bytes=settings.runtime_log_max_bytes,
            log_retention=settings.runtime_log_retention,
            runtime_specs=settings.runtime_specs,
            repository=repository,
            max_active_runtimes=settings.max_active_runtimes,
            max_active_runtimes_per_agent=settings.max_active_runtimes_per_agent,
            max_concurrent_starts=settings.max_concurrent_starts,
            max_concurrent_deletes=settings.max_concurrent_deletes,
            agent_start_timeout_seconds=settings.agent_start_timeout_seconds,
            agent_control_timeout_seconds=settings.agent_control_timeout_seconds,
            drain_timeout_seconds=settings.drain_timeout_seconds,
            enable_fault_injection=settings.enable_fault_injection,
        )
        app.state.runtime_manager = manager
        LOCAL_RUNTIMES.set(0)
        RUNTIME_STARTS_IN_PROGRESS.set(0)
        CAPACITY_LEDGER_INCONSISTENCY.set(0)
        if settings.agent_mock_enabled:
            previous = await manager.get(settings.agent_mock_runtime_id)
            generation = previous.generation + 1 if previous is not None else 1
            await manager.start(
                settings.agent_mock_id,
                settings.agent_mock_runtime_id,
                settings.agent_mock_runtime_spec,
                settings.agent_mock_port,
                generation=generation,
            )
        yield
    finally:
        try:
            if manager is not None:
                await manager.shutdown()
        finally:
            try:
                if repository is not None:
                    repository.close()
            finally:
                workspace.release()


def create_app() -> FastAPI:
    application = FastAPI(
        title="MagicBox Manager",
        version=__version__,
        lifespan=lifespan,
    )
    application.include_router(system.router)
    application.include_router(runtimes.router)
    application.include_router(agent_ui.router)
    if get_settings().admin_ui_enabled:
        application.include_router(ui_router)
    return application


app = create_app()
