"""SQLite Runtime repository with transactional, ordered migrations."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime
from pathlib import Path

from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.migrations import LATEST_SCHEMA_VERSION, MIGRATIONS
from mboxmgr.storage.models import StoredRuntime


class DatabaseVersionError(RuntimeError):
    pass


class SqliteRuntimeRepository:
    def __init__(self, path: Path) -> None:
        self.path = path.expanduser().resolve()
        self._connection: sqlite3.Connection | None = None
        self._lock = threading.RLock()

    def initialize(self) -> None:
        with self._lock:
            if self._connection is not None:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
            connection.row_factory = sqlite3.Row
            try:
                connection.execute("PRAGMA foreign_keys = ON")
                connection.execute("PRAGMA busy_timeout = 5000")
                connection.execute("PRAGMA journal_mode = WAL")
                current = int(connection.execute("PRAGMA user_version").fetchone()[0])
                if current > LATEST_SCHEMA_VERSION:
                    raise DatabaseVersionError(
                        f"Database version {current} is newer than supported version "
                        f"{LATEST_SCHEMA_VERSION}"
                    )
                for target in range(current + 1, LATEST_SCHEMA_VERSION + 1):
                    connection.execute("BEGIN IMMEDIATE")
                    try:
                        MIGRATIONS[target](connection)
                        connection.execute(f"PRAGMA user_version = {target}")
                    except Exception:
                        connection.rollback()
                        raise
                    else:
                        connection.commit()
            except Exception:
                connection.close()
                raise
            self._connection = connection

    def create(self, runtime: StoredRuntime) -> None:
        with self._lock, self._require_connection():
            self._require_connection().execute(
                """
                INSERT INTO runtimes (
                    runtime_id, generation, agent_id, runtime_spec, runtime_spec_hash,
                    runtime_config_hash, runtime_parameters,
                    pid, port, state, runtime_dir, version,
                    restart_count, last_error, started_at, stopped_at, updated_at, capabilities
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    runtime.runtime_id,
                    runtime.generation,
                    runtime.agent_id,
                    runtime.runtime_spec,
                    runtime.runtime_spec_hash,
                    runtime.runtime_config_hash,
                    json.dumps(runtime.runtime_parameters, sort_keys=True),
                    runtime.pid,
                    runtime.port,
                    runtime.state.value,
                    str(runtime.runtime_dir),
                    runtime.version,
                    runtime.restart_count,
                    runtime.last_error,
                    self._encode_datetime(runtime.started_at),
                    self._encode_datetime(runtime.stopped_at),
                    self._encode_datetime(runtime.updated_at),
                    json.dumps(runtime.capabilities, sort_keys=True),
                ),
            )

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
    ) -> None:
        with self._lock, self._require_connection():
            generation_filter = (
                generation if generation is not None else self._latest_generation(runtime_id)
            )
            cursor = self._require_connection().execute(
                """
                UPDATE runtimes
                SET state = ?, stopped_at = ?, last_error = ?, updated_at = ?,
                    pid = CASE WHEN ? THEN NULL ELSE pid END,
                    port = CASE WHEN ? THEN NULL ELSE port END
                WHERE runtime_id = ? AND generation = ?
                """,
                (
                    state.value,
                    self._encode_datetime(stopped_at),
                    last_error,
                    self._encode_datetime(updated_at),
                    clear_process,
                    clear_process,
                    runtime_id,
                    generation_filter,
                ),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"Runtime not found in repository: {runtime_id}")

    def update_record(self, runtime: StoredRuntime) -> None:
        with self._lock, self._require_connection():
            cursor = self._require_connection().execute(
                """
                UPDATE runtimes
                SET agent_id = ?, runtime_spec = ?, runtime_spec_hash = ?,
                    runtime_config_hash = ?, runtime_parameters = ?, pid = ?, port = ?, state = ?,
                    runtime_dir = ?, version = ?, restart_count = ?,
                    last_error = ?, started_at = ?, stopped_at = ?, updated_at = ?,
                    capabilities = ?
                WHERE runtime_id = ? AND generation = ?
                """,
                (
                    runtime.agent_id,
                    runtime.runtime_spec,
                    runtime.runtime_spec_hash,
                    runtime.runtime_config_hash,
                    json.dumps(runtime.runtime_parameters, sort_keys=True),
                    runtime.pid,
                    runtime.port,
                    runtime.state.value,
                    str(runtime.runtime_dir),
                    runtime.version,
                    runtime.restart_count,
                    runtime.last_error,
                    self._encode_datetime(runtime.started_at),
                    self._encode_datetime(runtime.stopped_at),
                    self._encode_datetime(runtime.updated_at),
                    json.dumps(runtime.capabilities, sort_keys=True),
                    runtime.runtime_id,
                    runtime.generation,
                ),
            )
            if cursor.rowcount != 1:
                raise KeyError(
                    f"Runtime generation not found in repository: "
                    f"{runtime.runtime_id}/{runtime.generation}"
                )

    def get(self, runtime_id: str) -> StoredRuntime | None:
        with self._lock:
            row = (
                self._require_connection()
                .execute(
                    """
                    SELECT * FROM runtimes
                    WHERE runtime_id = ?
                    ORDER BY generation DESC
                    LIMIT 1
                    """,
                    (runtime_id,),
                )
                .fetchone()
            )
            return self._decode(row) if row is not None else None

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
    ) -> None:
        with self._lock, self._require_connection():
            cursor = self._require_connection().execute(
                """
                UPDATE runtimes
                SET pid = ?, port = ?, state = ?, restart_count = ?,
                    last_error = ?, stopped_at = NULL, updated_at = ?
                WHERE runtime_id = ? AND generation = ?
                """,
                (
                    pid,
                    port,
                    state.value,
                    restart_count,
                    last_error,
                    self._encode_datetime(updated_at),
                    runtime_id,
                    generation,
                ),
            )
            if cursor.rowcount != 1:
                raise KeyError(
                    f"Runtime generation not found in repository: {runtime_id}/{generation}"
                )

    def list(self, agent_id: str | None = None) -> list[StoredRuntime]:
        with self._lock:
            connection = self._require_connection()
            if agent_id is None:
                rows = connection.execute(
                    """
                    SELECT current.*
                    FROM runtimes AS current
                    JOIN (
                        SELECT runtime_id, MAX(generation) AS generation
                        FROM runtimes
                        GROUP BY runtime_id
                    ) AS latest
                    ON current.runtime_id = latest.runtime_id
                    AND current.generation = latest.generation
                    ORDER BY current.agent_id, current.runtime_id
                    """
                ).fetchall()
            else:
                rows = connection.execute(
                    """
                    SELECT current.*
                    FROM runtimes AS current
                    JOIN (
                        SELECT runtime_id, MAX(generation) AS generation
                        FROM runtimes
                        GROUP BY runtime_id
                    ) AS latest
                    ON current.runtime_id = latest.runtime_id
                    AND current.generation = latest.generation
                    WHERE current.agent_id = ?
                    ORDER BY current.runtime_id
                    """,
                    (agent_id,),
                ).fetchall()
            return [self._decode(row) for row in rows]

    def delete(self, runtime_id: str) -> bool:
        with self._lock, self._require_connection():
            cursor = self._require_connection().execute(
                "DELETE FROM runtimes WHERE runtime_id = ?",
                (runtime_id,),
            )
            return cursor.rowcount > 0

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def _require_connection(self) -> sqlite3.Connection:
        if self._connection is None:
            raise RuntimeError("Runtime repository is not initialized")
        return self._connection

    def _latest_generation(self, runtime_id: str) -> int:
        row = (
            self._require_connection()
            .execute(
                "SELECT MAX(generation) FROM runtimes WHERE runtime_id = ?",
                (runtime_id,),
            )
            .fetchone()
        )
        if row is None or row[0] is None:
            raise KeyError(f"Runtime not found in repository: {runtime_id}")
        return int(row[0])

    @staticmethod
    def _encode_datetime(value: datetime | None) -> str | None:
        return value.isoformat() if value is not None else None

    @staticmethod
    def _decode_datetime(value: str | None) -> datetime | None:
        return datetime.fromisoformat(value) if value is not None else None

    @classmethod
    def _decode(cls, row: sqlite3.Row) -> StoredRuntime:
        started_at = cls._decode_datetime(row["started_at"])
        updated_at = cls._decode_datetime(row["updated_at"])
        if started_at is None or updated_at is None:
            raise ValueError("Stored Runtime timestamps cannot be null")
        return StoredRuntime(
            runtime_id=row["runtime_id"],
            generation=row["generation"],
            agent_id=row["agent_id"],
            runtime_spec=row["runtime_spec"],
            runtime_spec_hash=row["runtime_spec_hash"],
            runtime_config_hash=row["runtime_config_hash"],
            pid=row["pid"],
            port=row["port"],
            state=RuntimePhase(row["state"]),
            runtime_dir=Path(row["runtime_dir"]),
            version=row["version"],
            restart_count=row["restart_count"],
            last_error=row["last_error"],
            started_at=started_at,
            stopped_at=cls._decode_datetime(row["stopped_at"]),
            updated_at=updated_at,
            capabilities=json.loads(row["capabilities"]),
            runtime_parameters=cls._decode_parameters(row["runtime_parameters"]),
        )

    @staticmethod
    def _decode_parameters(value: str) -> dict[str, str]:
        parameters = json.loads(value)
        if not isinstance(parameters, dict) or any(
            not isinstance(name, str) or not isinstance(parameter, str)
            for name, parameter in parameters.items()
        ):
            raise ValueError("Stored Runtime parameters must be a string map")
        return parameters
