import sqlite3
from dataclasses import replace
from datetime import UTC, datetime

import pytest

import mboxmgr.storage.sqlite as sqlite_storage
from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.models import StoredRuntime
from mboxmgr.storage.sqlite import DatabaseVersionError, SqliteRuntimeRepository


def stored_runtime(tmp_path, runtime_id: str = "runtime-1") -> StoredRuntime:
    now = datetime.now(UTC)
    return StoredRuntime(
        runtime_id=runtime_id,
        generation=1,
        agent_id="agent-abc",
        runtime_spec="agent-mock-v1",
        runtime_spec_hash="spec-hash",
        runtime_config_hash="config-hash",
        pid=1234,
        port=18191,
        state=RuntimePhase.RUNNING,
        runtime_dir=tmp_path / "runtimes" / runtime_id,
        version="test-1.0",
        restart_count=0,
        last_error=None,
        started_at=now,
        stopped_at=None,
        updated_at=now,
        capabilities={"pause": True},
        runtime_parameters={"app_id": "app-1"},
    )


def test_repository_initializes_latest_schema_and_survives_reopen(tmp_path) -> None:
    path = tmp_path / "data" / "mboxmgr.db"
    repository = SqliteRuntimeRepository(path)
    repository.initialize()
    expected = stored_runtime(tmp_path)
    repository.create(expected)
    repository.close()

    reopened = SqliteRuntimeRepository(path)
    reopened.initialize()

    assert reopened.get(expected.runtime_id) == expected
    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 6
        columns = {row[1] for row in connection.execute("PRAGMA table_info(runtimes)").fetchall()}
        assert "route_id" not in columns
        assert "runtime_parameters" in columns
    reopened.close()


def test_repository_updates_and_filters_runtime_state(tmp_path) -> None:
    repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
    repository.initialize()
    first = stored_runtime(tmp_path)
    second = stored_runtime(tmp_path, "runtime-2")
    repository.create(first)
    repository.create(second)
    stopped_at = datetime.now(UTC)

    repository.update_state(
        first.runtime_id,
        RuntimePhase.STOPPED,
        stopped_at,
        stopped_at=stopped_at,
        clear_process=True,
    )

    stored = repository.get(first.runtime_id)
    assert stored is not None
    assert stored.state == RuntimePhase.STOPPED
    assert stored.stopped_at == stopped_at
    assert stored.pid is None
    assert stored.port is None
    assert [item.runtime_id for item in repository.list("agent-abc")] == [
        "runtime-1",
        "runtime-2",
    ]
    repository.close()


def test_repository_keeps_generations_and_returns_latest(tmp_path) -> None:
    repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
    repository.initialize()
    first = stored_runtime(tmp_path, "runtime-versioned")
    second = replace(first, generation=2, pid=5678, port=18192)
    repository.create(first)
    repository.create(second)

    assert repository.get(first.runtime_id) == second
    assert repository.list() == [second]
    repository.update_state(
        first.runtime_id,
        RuntimePhase.STOPPED,
        datetime.now(UTC),
        generation=1,
    )
    assert repository.get(first.runtime_id) == second
    with sqlite3.connect(repository.path) as connection:
        rows = connection.execute(
            "SELECT generation, state FROM runtimes WHERE runtime_id = ? ORDER BY generation",
            (first.runtime_id,),
        ).fetchall()
    assert rows == [(1, "stopped"), (2, "running")]
    assert repository.delete(first.runtime_id) is True
    assert repository.delete(first.runtime_id) is False
    assert repository.get(first.runtime_id) is None
    repository.close()


def test_repository_rejects_newer_database(tmp_path) -> None:
    path = tmp_path / "mboxmgr.db"
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA user_version = 99")

    with pytest.raises(DatabaseVersionError, match="newer than supported"):
        SqliteRuntimeRepository(path).initialize()


def test_v1_database_migrates_capabilities_with_safe_default(tmp_path) -> None:
    path = tmp_path / "mboxmgr.db"
    with sqlite3.connect(path) as connection:
        sqlite_storage.MIGRATIONS[1](connection)
        connection.execute("PRAGMA user_version = 1")
        now = datetime.now(UTC).isoformat()
        connection.execute(
            """
            INSERT INTO runtimes (
                runtime_id, agent_id, state, runtime_dir, version, started_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("runtime-v1", "agent-v1", "stopped", str(tmp_path / "runtime-v1"), "v1", now, now),
        )

    repository = SqliteRuntimeRepository(path)
    repository.initialize()
    stored = repository.get("runtime-v1")
    assert stored is not None
    assert stored.capabilities == {}
    assert stored.runtime_spec == ""
    assert stored.runtime_spec_hash == ""
    assert stored.runtime_config_hash == ""
    assert stored.runtime_parameters == {}
    assert stored.generation == 1
    repository.close()


def test_failed_migration_rolls_back_schema_and_version(tmp_path, monkeypatch) -> None:
    path = tmp_path / "mboxmgr.db"

    def failing_migration(connection: sqlite3.Connection) -> None:
        connection.execute("CREATE TABLE incomplete (id INTEGER)")
        raise RuntimeError("migration failed")

    monkeypatch.setitem(sqlite_storage.MIGRATIONS, 3, failing_migration)
    monkeypatch.setattr(sqlite_storage, "LATEST_SCHEMA_VERSION", 3)

    with pytest.raises(RuntimeError, match="migration failed"):
        SqliteRuntimeRepository(path).initialize()

    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 2
        table = connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'incomplete'"
        ).fetchone()
        assert table is None
