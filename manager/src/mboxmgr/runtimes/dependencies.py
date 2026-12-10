from fastapi import Request

from mboxmgr.runtimes.manager import RuntimeManager


def get_runtime_manager(request: Request) -> RuntimeManager:
    return request.app.state.runtime_manager
