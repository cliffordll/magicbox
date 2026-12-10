"""Runtime persistence boundary."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.models import StoredRuntime


class RuntimeRepository(Protocol):
    def initialize(self) -> None: ...

    def create(self, runtime: StoredRuntime) -> None: ...

    def update_record(self, runtime: StoredRuntime) -> None: ...

    def update_state(
        self,
        runtime_id: str,
        state: RuntimePhase,
        updated_at: datetime,
        *,
        generation: int | None = None,
        stopped_at: datetime | None = None,
        last_error: str | None = None,
        clear_process: bool = False,
    ) -> None: ...

    def get(self, runtime_id: str) -> StoredRuntime | None: ...

    def update_process(
        self,
        runtime_id: str,
        generation: int,
        *,
        pid: int | None,
        port: int | None,
        state: RuntimePhase,
        restart_count: int,
        last_error: str | None,
        updated_at: datetime,
    ) -> None: ...

    def list(self, agent_id: str | None = None) -> list[StoredRuntime]: ...

    def delete(self, runtime_id: str) -> bool: ...

    def close(self) -> None: ...
