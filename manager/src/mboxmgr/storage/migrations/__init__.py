"""Ordered SQLite schema migrations."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable


def migrate_to_v1(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE runtimes (
            runtime_id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL,
            pid INTEGER,
            port INTEGER,
            state TEXT NOT NULL,
            runtime_dir TEXT NOT NULL,
            version TEXT NOT NULL,
            restart_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            started_at TEXT NOT NULL,
            stopped_at TEXT,
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute("CREATE INDEX idx_runtimes_agent_id ON runtimes(agent_id)")
    connection.execute("CREATE INDEX idx_runtimes_state ON runtimes(state)")


def migrate_to_v2(connection: sqlite3.Connection) -> None:
    connection.execute("ALTER TABLE runtimes ADD COLUMN capabilities TEXT NOT NULL DEFAULT '{}'")


def migrate_to_v3(connection: sqlite3.Connection) -> None:
    connection.execute("ALTER TABLE runtimes ADD COLUMN runtime_spec TEXT NOT NULL DEFAULT ''")
    connection.execute("ALTER TABLE runtimes ADD COLUMN runtime_spec_hash TEXT NOT NULL DEFAULT ''")


def migrate_to_v4(connection: sqlite3.Connection) -> None:
    connection.execute(
        "ALTER TABLE runtimes ADD COLUMN runtime_config_hash TEXT NOT NULL DEFAULT ''"
    )
    connection.execute(
        "UPDATE runtimes SET runtime_config_hash = runtime_spec_hash WHERE runtime_config_hash = ''"
    )


def migrate_to_v5(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE runtimes_v5 (
            runtime_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            agent_id TEXT NOT NULL,
            pid INTEGER,
            port INTEGER,
            state TEXT NOT NULL,
            runtime_dir TEXT NOT NULL,
            version TEXT NOT NULL,
            restart_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            started_at TEXT NOT NULL,
            stopped_at TEXT,
            updated_at TEXT NOT NULL,
            capabilities TEXT NOT NULL DEFAULT '{}',
            runtime_spec TEXT NOT NULL DEFAULT '',
            runtime_spec_hash TEXT NOT NULL DEFAULT '',
            runtime_config_hash TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (runtime_id, generation)
        )
        """
    )
    connection.execute(
        """
        INSERT INTO runtimes_v5 (
            runtime_id, generation, agent_id, pid, port, state, runtime_dir,
            version, restart_count, last_error, started_at, stopped_at, updated_at,
            capabilities, runtime_spec, runtime_spec_hash, runtime_config_hash
        )
        SELECT
            runtime_id, 1, agent_id, pid, port, state, runtime_dir,
            version, restart_count, last_error, started_at, stopped_at, updated_at,
            capabilities, runtime_spec, runtime_spec_hash, runtime_config_hash
        FROM runtimes
        """
    )
    connection.execute("DROP TABLE runtimes")
    connection.execute("ALTER TABLE runtimes_v5 RENAME TO runtimes")
    connection.execute("CREATE INDEX idx_runtimes_agent_id ON runtimes(agent_id)")
    connection.execute("CREATE INDEX idx_runtimes_state ON runtimes(state)")


def migrate_to_v6(connection: sqlite3.Connection) -> None:
    connection.execute(
        "ALTER TABLE runtimes ADD COLUMN runtime_parameters TEXT NOT NULL DEFAULT '{}'"
    )


MIGRATIONS: dict[int, Callable[[sqlite3.Connection], None]] = {
    1: migrate_to_v1,
    2: migrate_to_v2,
    3: migrate_to_v3,
    4: migrate_to_v4,
    5: migrate_to_v5,
    6: migrate_to_v6,
}
LATEST_SCHEMA_VERSION = max(MIGRATIONS)
