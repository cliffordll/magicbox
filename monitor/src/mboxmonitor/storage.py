from __future__ import annotations

import csv
import hashlib
import io
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from mboxmonitor.models import LoadTestSnapshot

SCHEMA_VERSION = 2
CSV_COLUMNS = [
    "schema_version",
    "record_type",
    "run_id",
    "collected_at",
    "environment",
    "image_digest",
    "agent_id",
    "route_id",
    "runtime_id",
    "worker_pool",
    "worker_pod",
    "cpu_limit_millicores",
    "memory_limit_bytes",
    "active_processes",
    "sample_count",
    "status",
    "error_code",
    "stop_duration_ms",
    "dormant_duration_ms",
    "restart_duration_ms",
    "unavailable_duration_ms",
    "client_wait_duration_ms",
    "route_create_requested_at",
    "runtime_assigned_at",
    "runtime_ready_at",
    "cpu_p95",
    "memory_p95_bytes",
    "startup_p95_ms",
    "error_rate",
    "oom_count",
    "restart_count",
    "stable_processes",
    "recommended_max_runtimes_per_pod",
    "operation_id",
    "item_status",
    "message",
    "latency_p50_ms",
    "latency_p95_ms",
    "latency_p99_ms",
    "throughput_rps",
]

MIGRATION_1 = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_runs (
    run_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    environment TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    image_digest TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT,
    snapshot_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_test_runs_created_at ON test_runs(created_at DESC);
CREATE TABLE IF NOT EXISTS route_results (
    run_id TEXT NOT NULL,
    route_index INTEGER NOT NULL,
    route_id TEXT,
    runtime_id TEXT,
    status INTEGER,
    error_code TEXT,
    ready_retries INTEGER NOT NULL,
    request_count INTEGER NOT NULL,
    client_wait_duration_ms REAL,
    PRIMARY KEY (run_id, route_index),
    FOREIGN KEY (run_id) REFERENCES test_runs(run_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_route_results_route_id ON route_results(route_id);
CREATE INDEX IF NOT EXISTS idx_route_results_runtime_id ON route_results(runtime_id);
CREATE TABLE IF NOT EXISTS run_summaries (
    run_id TEXT PRIMARY KEY,
    sample_count INTEGER NOT NULL,
    status TEXT NOT NULL,
    p50_ms REAL,
    p95_ms REAL,
    p99_ms REAL,
    throughput_rps REAL,
    error_rate REAL,
    stable_processes INTEGER,
    recommended_max_runtimes_per_pod INTEGER,
    FOREIGN KEY (run_id) REFERENCES test_runs(run_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS lifecycle_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    collected_at TEXT NOT NULL,
    route_id TEXT,
    runtime_id TEXT,
    status TEXT NOT NULL,
    stop_duration_ms REAL,
    dormant_duration_ms REAL,
    restart_duration_ms REAL,
    unavailable_duration_ms REAL,
    client_wait_duration_ms REAL,
    FOREIGN KEY (run_id) REFERENCES test_runs(run_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_lifecycle_events_run_time
    ON lifecycle_events(run_id, collected_at);
CREATE TABLE IF NOT EXISTS capacity_samples (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    collected_at TEXT NOT NULL,
    worker_pool TEXT,
    worker_pod TEXT,
    cpu_limit_millicores INTEGER,
    memory_limit_bytes INTEGER,
    active_processes INTEGER,
    available_slots INTEGER,
    manager_memory_bytes INTEGER,
    agent_memory_p95_bytes INTEGER,
    agent_cpu_p95 REAL,
    startup_p95_ms REAL,
    oom_count INTEGER NOT NULL DEFAULT 0,
    restart_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_capacity_samples_run_time
    ON capacity_samples(run_id, collected_at);
CREATE TABLE IF NOT EXISTS bulk_operations (
    operation_id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    phase TEXT NOT NULL,
    total INTEGER NOT NULL,
    pending INTEGER NOT NULL,
    deleting INTEGER NOT NULL,
    succeeded INTEGER NOT NULL,
    failed INTEGER NOT NULL,
    started_at TEXT,
    completed_at TEXT,
    delete_duration_ms REAL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bulk_operation_items (
    operation_id TEXT NOT NULL,
    runtime_id TEXT NOT NULL,
    item_status TEXT NOT NULL,
    message TEXT,
    PRIMARY KEY (operation_id, runtime_id),
    FOREIGN KEY (operation_id) REFERENCES bulk_operations(operation_id) ON DELETE CASCADE
);
"""

MIGRATION_2 = """
ALTER TABLE route_results ADD COLUMN route_create_requested_at TEXT;
ALTER TABLE route_results ADD COLUMN first_503_at TEXT;
ALTER TABLE route_results ADD COLUMN runtime_assigned_at TEXT;
ALTER TABLE route_results ADD COLUMN runtime_ready_at TEXT;
"""


class SQLiteStore:
    def __init__(
        self,
        path: Path,
        *,
        retention_days: int = 30,
        retention_runs: int = 1000,
        retention_max_bytes: int = 1073741824,
    ) -> None:
        self.path = path
        self.retention_days = retention_days
        self.retention_runs = retention_runs
        self.retention_max_bytes = retention_max_bytes
        self._initialized = False

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")
        return connection

    def initialize(self) -> None:
        if self._initialized:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            applied = (
                {
                    row["version"]
                    for row in connection.execute("SELECT version FROM schema_migrations")
                }
                if self._table_exists(connection, "schema_migrations")
                else set()
            )
            if 1 not in applied:
                connection.executescript(MIGRATION_1)
                connection.execute(
                    "INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES (?, ?)",
                    (1, _utc_now()),
                )
            if 2 not in applied:
                connection.executescript(MIGRATION_2)
                connection.execute(
                    "INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES (?, ?)",
                    (2, _utc_now()),
                )
        self._initialized = True

    @staticmethod
    def _table_exists(connection: sqlite3.Connection, name: str) -> bool:
        row = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        return row is not None

    def save_run(self, snapshot: LoadTestSnapshot) -> None:
        self.initialize()
        archive = snapshot.model_dump(mode="json")
        archive["config"]["message"] = "[redacted]"
        for route in archive["routes"]:
            route["requests"] = route["requests"][-10:]
            for sample in route["requests"]:
                sample.pop("response_preview", None)
        now = _utc_now()
        environment = str(snapshot.config.gateway_url)
        with self.connect() as connection:
            connection.execute(
                """
                INSERT INTO test_runs(
                    run_id, state, environment, agent_id, created_at, finished_at,
                    snapshot_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    state=excluded.state,
                    finished_at=excluded.finished_at,
                    snapshot_json=excluded.snapshot_json,
                    updated_at=excluded.updated_at
                """,
                (
                    snapshot.id,
                    snapshot.state.value,
                    environment,
                    snapshot.config.agent_id,
                    snapshot.created_at.isoformat(),
                    snapshot.finished_at.isoformat() if snapshot.finished_at else None,
                    json.dumps(archive, ensure_ascii=False, separators=(",", ":")),
                    now,
                ),
            )
            connection.execute("DELETE FROM route_results WHERE run_id=?", (snapshot.id,))
            connection.executemany(
                """
                INSERT INTO route_results(
                    run_id, route_index, route_id, runtime_id, status, error_code,
                    ready_retries, request_count, client_wait_duration_ms,
                    route_create_requested_at, first_503_at, runtime_assigned_at,
                    runtime_ready_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        snapshot.id,
                        route.index,
                        route.route_id,
                        route.runtime_id,
                        route.requests[-1].status_code if route.requests else None,
                        route.requests[-1].error_code if route.requests else None,
                        route.ready_retries,
                        len(route.requests),
                        _client_wait_duration(route),
                        _isoformat(route.route_create_requested_at),
                        _isoformat(route.first_503_at),
                        _isoformat(route.runtime_assigned_at),
                        _isoformat(route.runtime_ready_at),
                    )
                    for route in snapshot.routes
                ],
            )
            connection.execute("DELETE FROM lifecycle_events WHERE run_id=?", (snapshot.id,))
            connection.executemany(
                """
                INSERT INTO lifecycle_events(
                    run_id, collected_at, route_id, runtime_id, status,
                    stop_duration_ms, dormant_duration_ms, restart_duration_ms,
                    unavailable_duration_ms, client_wait_duration_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        snapshot.id,
                        (snapshot.finished_at or snapshot.created_at).isoformat(),
                        route.route_id,
                        route.runtime_id,
                        route.lifecycle_state,
                        route.stop_duration_ms,
                        route.dormant_duration_ms,
                        route.restart_duration_ms,
                        route.unavailable_duration_ms,
                        route.client_wait_duration_ms,
                    )
                    for route in snapshot.routes
                    if route.lifecycle_state
                ],
            )
            connection.execute("DELETE FROM capacity_samples WHERE run_id=?", (snapshot.id,))
            if snapshot.cluster:
                pools = {pool.name: pool for pool in snapshot.cluster.worker_pools}
                connection.executemany(
                    """
                    INSERT INTO capacity_samples(
                        run_id, collected_at, worker_pool, worker_pod,
                        cpu_limit_millicores, memory_limit_bytes, active_processes,
                        available_slots, manager_memory_bytes, agent_memory_p95_bytes,
                        agent_cpu_p95, startup_p95_ms, oom_count, restart_count
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            snapshot.id,
                            snapshot.cluster.collected_at.isoformat(),
                            worker.worker_pool,
                            worker.name,
                            worker.cpu_limit_millicores,
                            worker.memory_limit_bytes,
                            worker.active_processes,
                            pools.get(worker.worker_pool).available_runtime_slots
                            if worker.worker_pool in pools
                            else None,
                            worker.manager_memory_limit_bytes,
                            pools.get(worker.worker_pool).agent_memory_p95_bytes
                            if worker.worker_pool in pools
                            else None,
                            pools.get(worker.worker_pool).agent_cpu_p95_millicores
                            if worker.worker_pool in pools
                            else None,
                            pools.get(worker.worker_pool).startup_p95_ms
                            if worker.worker_pool in pools
                            else None,
                            0,
                            sum(container.restart_count for container in worker.containers),
                        )
                        for worker in snapshot.cluster.workers
                    ],
                )
            error_rate = (
                snapshot.failed_requests / snapshot.total_requests if snapshot.total_requests else 0
            )
            connection.execute(
                """
                INSERT INTO run_summaries(
                    run_id, sample_count, status, p50_ms, p95_ms, p99_ms,
                    throughput_rps, error_rate, stable_processes,
                    recommended_max_runtimes_per_pod
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    sample_count=excluded.sample_count,
                    status=excluded.status,
                    p50_ms=excluded.p50_ms,
                    p95_ms=excluded.p95_ms,
                    p99_ms=excluded.p99_ms,
                    throughput_rps=excluded.throughput_rps,
                    error_rate=excluded.error_rate,
                    stable_processes=excluded.stable_processes,
                    recommended_max_runtimes_per_pod=excluded.recommended_max_runtimes_per_pod
                """,
                (
                    snapshot.id,
                    snapshot.total_requests,
                    snapshot.verification_state.value,
                    snapshot.latency_p50_ms,
                    snapshot.latency_p95_ms,
                    snapshot.latency_p99_ms,
                    snapshot.throughput_rps,
                    error_rate,
                    max(
                        (
                            pool.measured_stable_runtime_limit
                            for pool in snapshot.cluster.worker_pools
                        ),
                        default=0,
                    )
                    if snapshot.cluster
                    else None,
                    max(
                        (
                            pool.recommended_max_runtimes_per_pod or 0
                            for pool in snapshot.cluster.worker_pools
                        ),
                        default=0,
                    )
                    if snapshot.cluster
                    else None,
                ),
            )

    def load_runs(self, limit: int | None = None) -> list[LoadTestSnapshot]:
        self.initialize()
        selected_limit = limit or self.retention_runs
        with self.connect() as connection:
            rows = connection.execute(
                "SELECT snapshot_json FROM test_runs ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (selected_limit,),
            ).fetchall()
        return [LoadTestSnapshot.model_validate_json(row["snapshot_json"]) for row in rows]

    def cleanup(self) -> int:
        self.initialize()
        cutoff = (datetime.now(timezone.utc) - timedelta(days=self.retention_days)).isoformat()
        with self.connect() as connection:
            old = connection.execute(
                "DELETE FROM test_runs WHERE created_at < ?", (cutoff,)
            ).rowcount
            excess = connection.execute(
                """
                DELETE FROM test_runs
                WHERE run_id IN (
                    SELECT run_id FROM test_runs
                    ORDER BY created_at DESC, rowid DESC
                    LIMIT -1 OFFSET ?
                )
                """,
                (self.retention_runs,),
            ).rowcount
        removed = max(old, 0) + max(excess, 0)
        if self.path.exists() and self.path.stat().st_size > self.retention_max_bytes:
            with self.connect() as connection:
                removed += max(
                    connection.execute(
                        """
                        DELETE FROM test_runs WHERE run_id IN (
                            SELECT run_id FROM test_runs ORDER BY created_at ASC, rowid ASC
                            LIMIT MAX(1, (SELECT COUNT(*) FROM test_runs) / 10)
                        )
                        """
                    ).rowcount,
                    0,
                )
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        return removed

    def delete_run(self, run_id: str) -> bool:
        self.initialize()
        with self.connect() as connection:
            connection.execute("DELETE FROM capacity_samples WHERE run_id=?", (run_id,))
            removed = connection.execute(
                "DELETE FROM test_runs WHERE run_id=?", (run_id,)
            ).rowcount
        return removed > 0

    def export_run_csv(self, run_id: str, *, include_full_ids: bool = False) -> bytes:
        self.initialize()
        with self.connect() as connection:
            run = connection.execute(
                """
                SELECT r.*, s.sample_count, s.status AS summary_status, s.p50_ms,
                       s.p95_ms, s.p99_ms, s.throughput_rps, s.error_rate,
                       s.stable_processes, s.recommended_max_runtimes_per_pod
                FROM test_runs r
                LEFT JOIN run_summaries s ON s.run_id=r.run_id
                WHERE r.run_id=?
                """,
                (run_id,),
            ).fetchone()
            if run is None:
                raise KeyError(run_id)
            routes = connection.execute(
                "SELECT * FROM route_results WHERE run_id=? ORDER BY route_index",
                (run_id,),
            ).fetchall()
            events = connection.execute(
                "SELECT * FROM lifecycle_events WHERE run_id=? ORDER BY collected_at, id",
                (run_id,),
            ).fetchall()
            capacity = connection.execute(
                "SELECT * FROM capacity_samples WHERE run_id=? ORDER BY collected_at, id",
                (run_id,),
            ).fetchall()

        records = [
            self._csv_record(
                record_type="run_summary",
                run_id=run_id,
                collected_at=run["finished_at"] or run["created_at"],
                environment=run["environment"],
                image_digest=run["image_digest"],
                agent_id=run["agent_id"],
                sample_count=run["sample_count"],
                status=run["summary_status"],
                error_rate=run["error_rate"],
                stable_processes=run["stable_processes"],
                recommended_max_runtimes_per_pod=run["recommended_max_runtimes_per_pod"],
                message=(
                    f"p50_ms={run['p50_ms']};throughput_rps={run['throughput_rps']}"
                    if run["p50_ms"] is not None
                    else ""
                ),
                latency_p50_ms=run["p50_ms"],
                latency_p95_ms=run["p95_ms"],
                latency_p99_ms=run["p99_ms"],
                throughput_rps=run["throughput_rps"],
            )
        ]
        records.extend(
            self._csv_record(
                record_type="route_result",
                run_id=run_id,
                collected_at=run["finished_at"] or run["created_at"],
                environment=run["environment"],
                agent_id=run["agent_id"],
                route_id=_export_id(route["route_id"], include_full_ids),
                runtime_id=_export_id(route["runtime_id"], include_full_ids),
                sample_count=route["request_count"],
                status=route["status"],
                error_code=route["error_code"],
                client_wait_duration_ms=route["client_wait_duration_ms"],
                route_create_requested_at=route["route_create_requested_at"],
                runtime_assigned_at=route["runtime_assigned_at"],
                runtime_ready_at=route["runtime_ready_at"],
                message=f"ready_retries={route['ready_retries']}",
            )
            for route in routes
        )
        records.extend(
            self._csv_record(
                record_type="lifecycle_event",
                run_id=run_id,
                collected_at=event["collected_at"],
                environment=run["environment"],
                agent_id=run["agent_id"],
                route_id=_export_id(event["route_id"], include_full_ids),
                runtime_id=_export_id(event["runtime_id"], include_full_ids),
                status=event["status"],
                stop_duration_ms=event["stop_duration_ms"],
                dormant_duration_ms=event["dormant_duration_ms"],
                restart_duration_ms=event["restart_duration_ms"],
                unavailable_duration_ms=event["unavailable_duration_ms"],
                client_wait_duration_ms=event["client_wait_duration_ms"],
            )
            for event in events
        )
        records.extend(
            self._csv_record(
                record_type="capacity_sample",
                run_id=run_id,
                collected_at=sample["collected_at"],
                environment=run["environment"],
                agent_id=run["agent_id"],
                worker_pool=sample["worker_pool"],
                worker_pod=sample["worker_pod"],
                cpu_limit_millicores=sample["cpu_limit_millicores"],
                memory_limit_bytes=sample["memory_limit_bytes"],
                active_processes=sample["active_processes"],
                cpu_p95=sample["agent_cpu_p95"],
                memory_p95_bytes=sample["agent_memory_p95_bytes"],
                startup_p95_ms=sample["startup_p95_ms"],
                oom_count=sample["oom_count"],
                restart_count=sample["restart_count"],
            )
            for sample in capacity
        )
        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=CSV_COLUMNS, lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(records)
        return output.getvalue().encode("utf-8-sig")

    def save_bulk_operation(self, operation: dict) -> None:
        self.initialize()
        operation_id = str(operation["operation_id"])
        now = _utc_now()
        failed_targets = operation.get("failed_targets") or {}
        targets = operation.get("targets") or []
        with self.connect() as connection:
            connection.execute(
                """
                INSERT INTO bulk_operations(
                    operation_id, agent_id, mode, phase, total, pending, deleting,
                    succeeded, failed, started_at, completed_at, delete_duration_ms,
                    updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(operation_id) DO UPDATE SET
                    phase=excluded.phase, pending=excluded.pending,
                    deleting=excluded.deleting, succeeded=excluded.succeeded,
                    failed=excluded.failed, completed_at=excluded.completed_at,
                    delete_duration_ms=excluded.delete_duration_ms,
                    updated_at=excluded.updated_at
                """,
                (
                    operation_id,
                    operation.get("agent_id", ""),
                    operation.get("mode", ""),
                    operation.get("phase", "Unknown"),
                    operation.get("total", len(targets)),
                    operation.get("pending", 0),
                    operation.get("deleting", 0),
                    operation.get("succeeded", 0),
                    operation.get("failed", len(failed_targets)),
                    operation.get("started_at"),
                    operation.get("completed_at"),
                    operation.get("delete_duration_ms"),
                    now,
                ),
            )
            connection.execute(
                "DELETE FROM bulk_operation_items WHERE operation_id=?", (operation_id,)
            )
            connection.executemany(
                """
                INSERT INTO bulk_operation_items(
                    operation_id, runtime_id, item_status, message
                ) VALUES (?, ?, ?, ?)
                """,
                [
                    (
                        operation_id,
                        runtime_id,
                        (
                            "failed"
                            if runtime_id in failed_targets
                            else "succeeded"
                            if operation.get("phase") == "Complete"
                            else "processing"
                        ),
                        _safe_message(failed_targets.get(runtime_id, "")),
                    )
                    for runtime_id in targets
                ],
            )

    def load_bulk_operations(self, limit: int = 100) -> list[dict[str, object]]:
        self.initialize()
        with self.connect() as connection:
            rows = connection.execute(
                "SELECT * FROM bulk_operations ORDER BY updated_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(row) for row in rows]

    def export_bulk_operation_csv(
        self, operation_id: str, *, include_full_ids: bool = False
    ) -> bytes:
        self.initialize()
        with self.connect() as connection:
            operation = connection.execute(
                "SELECT * FROM bulk_operations WHERE operation_id=?", (operation_id,)
            ).fetchone()
            if operation is None:
                raise KeyError(operation_id)
            items = connection.execute(
                """
                SELECT * FROM bulk_operation_items
                WHERE operation_id=? ORDER BY runtime_id
                """,
                (operation_id,),
            ).fetchall()
        records = [
            self._csv_record(
                record_type="bulk_operation",
                run_id="",
                collected_at=operation["updated_at"],
                agent_id=operation["agent_id"],
                status=operation["phase"],
                operation_id=operation_id,
                item_status=operation["phase"],
                message=(
                    f"mode={operation['mode']};total={operation['total']};"
                    f"succeeded={operation['succeeded']};failed={operation['failed']}"
                ),
            )
        ]
        records.extend(
            self._csv_record(
                record_type="bulk_operation_item",
                run_id="",
                collected_at=operation["updated_at"],
                agent_id=operation["agent_id"],
                runtime_id=_export_id(item["runtime_id"], include_full_ids),
                operation_id=operation_id,
                item_status=item["item_status"],
                message=item["message"],
            )
            for item in items
        )
        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=CSV_COLUMNS, lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(records)
        return output.getvalue().encode("utf-8-sig")

    @staticmethod
    def _csv_record(record_type: str, run_id: str, **values) -> dict[str, object]:
        record: dict[str, object] = {column: "" for column in CSV_COLUMNS}
        record.update(schema_version=str(SCHEMA_VERSION), record_type=record_type, run_id=run_id)
        record.update({key: value if value is not None else "" for key, value in values.items()})
        return record


def _client_wait_duration(route) -> float | None:
    if route.client_wait_duration_ms is not None:
        return route.client_wait_duration_ms
    recovering = [
        sample.latency_ms
        for sample in route.requests
        if sample.error_code in {"route_recovering", "route_dormant"}
    ]
    return round(sum(recovering), 2) if recovering else None


def _isoformat(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _export_id(value: str | None, include_full_ids: bool) -> str:
    if not value:
        return ""
    if include_full_ids:
        return value
    return "sha256:" + hashlib.sha256(value.encode()).hexdigest()[:16]


def _safe_message(value: str) -> str:
    sanitized = "".join(character if character >= " " else " " for character in value)
    return sanitized[:256]
