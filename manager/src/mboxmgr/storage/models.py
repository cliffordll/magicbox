"""Storage-only Runtime records."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from mboxmgr.runtimes.models import RuntimePhase


@dataclass(frozen=True)
class StoredRuntime:
    runtime_id: str
    generation: int
    agent_id: str
    runtime_spec: str
    runtime_spec_hash: str
    runtime_config_hash: str
    pid: int | None
    port: int | None
    state: RuntimePhase
    runtime_dir: Path
    version: str
    restart_count: int
    last_error: str | None
    started_at: datetime
    stopped_at: datetime | None
    updated_at: datetime
    capabilities: dict[str, bool]
    runtime_parameters: dict[str, str] = field(default_factory=dict)
