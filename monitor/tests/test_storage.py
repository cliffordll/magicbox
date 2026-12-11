import csv
import io
from datetime import datetime, timedelta, timezone

from mboxmonitor.loadtest import LoadTestManager
from mboxmonitor.models import (
    LoadTestRequest,
    LoadTestSnapshot,
    RequestSample,
    RouteResult,
    RunState,
    VerificationState,
)
from mboxmonitor.storage import MIGRATION_1, SQLiteStore


def snapshot(run_id: str, created_at: datetime | None = None) -> LoadTestSnapshot:
    return LoadTestSnapshot(
        id=run_id,
        state=RunState.COMPLETED,
        config=LoadTestRequest(
            gateway_url="http://gateway.test",
            agent_id="ag-test",
            message="sensitive business content",
            api_key="never-persist-this-key",
        ),
        created_at=created_at or datetime.now(timezone.utc),
        finished_at=datetime.now(timezone.utc),
        total_requests=1,
        successful_requests=1,
        latency_p50_ms=12,
        latency_p95_ms=12,
        latency_p99_ms=12,
        throughput_rps=1,
        verification_state=VerificationState.PASSED,
        routes=[
            RouteResult(
                index=1,
                route_id="route-1",
                runtime_id="runtime-1",
                route_create_requested_at=datetime(2026, 7, 16, 0, 0, tzinfo=timezone.utc),
                runtime_assigned_at=datetime(2026, 7, 16, 0, 0, 1, tzinfo=timezone.utc),
                runtime_ready_at=datetime(2026, 7, 16, 0, 0, 2, tzinfo=timezone.utc),
                client_wait_duration_ms=2000,
                requests=[
                    RequestSample(
                        sequence=1,
                        request_id="request-1",
                        status_code=200,
                        latency_ms=12,
                        response_preview="private streamed answer",
                    )
                ],
            )
        ],
    )


def test_sqlite_store_migrates_uses_wal_and_redacts_business_message(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "history" / "mboxmonitor.db")
    store.initialize()
    store.save_run(snapshot("run-1"))

    with store.connect() as connection:
        journal_mode = connection.execute("PRAGMA journal_mode").fetchone()[0]
        migration = connection.execute("SELECT MAX(version) FROM schema_migrations").fetchone()[0]
        route = connection.execute(
            "SELECT route_id, runtime_id FROM route_results WHERE run_id='run-1'"
        ).fetchone()

    restored = store.load_runs()
    assert journal_mode == "wal"
    assert migration == 2
    assert tuple(route) == ("route-1", "runtime-1")
    assert restored[0].config.message == "[redacted]"
    assert "sensitive business content" not in store.path.read_text(errors="ignore")
    database_bytes = store.path.read_text(errors="ignore")
    assert "never-persist-this-key" not in database_bytes
    assert "private streamed answer" not in database_bytes
    assert restored[0].routes[0].requests[0].response_preview is None


def test_cleanup_enforces_age_and_run_count(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db", retention_days=7, retention_runs=2)
    store.save_run(snapshot("old", datetime.now(timezone.utc) - timedelta(days=10)))
    store.save_run(snapshot("new-1"))
    store.save_run(snapshot("new-2"))
    store.save_run(snapshot("new-3"))

    removed = store.cleanup()

    assert removed >= 2
    assert [run.id for run in store.load_runs()] == ["new-3", "new-2"]


def test_delete_run_removes_snapshot_and_related_records(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    store.save_run(snapshot("delete-me"))

    assert store.delete_run("delete-me") is True
    assert store.delete_run("delete-me") is False
    assert store.load_runs() == []


def test_manager_restores_and_marks_interrupted_run_failed(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    interrupted = snapshot("interrupted")
    interrupted.state = RunState.RUNNING
    interrupted.finished_at = None
    store.save_run(interrupted)

    manager = LoadTestManager(store=store)
    manager.restore()
    restored = manager.get("interrupted")

    assert restored is not None
    assert restored.state == RunState.FAILED
    assert restored.error == "UI restarted before this load test completed"


def test_storage_schema_rejects_duplicate_migration(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    store.initialize()
    store._initialized = False
    store.initialize()
    with store.connect() as connection:
        count = connection.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0]
    assert count == 2


def test_sqlite_store_upgrades_existing_v1_database(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    with store.connect() as connection:
        connection.executescript(MIGRATION_1)
        connection.execute(
            "INSERT INTO schema_migrations(version, applied_at) VALUES (1, ?)",
            (datetime.now(timezone.utc).isoformat(),),
        )

    store.initialize()

    with store.connect() as connection:
        columns = {
            row["name"] for row in connection.execute("PRAGMA table_info(route_results)")
        }
        versions = [
            row["version"]
            for row in connection.execute(
                "SELECT version FROM schema_migrations ORDER BY version"
            )
        ]
    assert versions == [1, 2]
    assert {
        "route_create_requested_at",
        "first_503_at",
        "runtime_assigned_at",
        "runtime_ready_at",
    } <= columns


def test_csv_export_has_bom_flat_columns_and_masked_ids(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    store.save_run(snapshot("run-export"))

    content = store.export_run_csv("run-export")
    rows = list(csv.DictReader(io.StringIO(content.decode("utf-8-sig"))))

    assert content.startswith(b"\xef\xbb\xbf")
    assert [row["record_type"] for row in rows] == ["run_summary", "route_result"]
    assert rows[0]["latency_p95_ms"] == "12.0"
    assert rows[1]["route_id"].startswith("sha256:")
    assert rows[1]["runtime_id"].startswith("sha256:")
    assert rows[1]["route_create_requested_at"].startswith("2026-07-16T00:00:00")
    assert rows[1]["runtime_assigned_at"].startswith("2026-07-16T00:00:01")
    assert rows[1]["runtime_ready_at"].startswith("2026-07-16T00:00:02")
    assert rows[1]["client_wait_duration_ms"] == "2000.0"
    assert "sensitive business content" not in content.decode("utf-8-sig")
    assert not any(value.startswith("{") for row in rows for value in row.values())

    full_rows = list(
        csv.DictReader(
            io.StringIO(
                store.export_run_csv("run-export", include_full_ids=True).decode("utf-8-sig")
            )
        )
    )
    assert full_rows[1]["route_id"] == "route-1"
    assert full_rows[1]["runtime_id"] == "runtime-1"


def test_bulk_operation_is_restored_and_exported_with_masked_items(tmp_path) -> None:
    store = SQLiteStore(tmp_path / "mboxmonitor.db")
    store.save_bulk_operation(
        {
            "operation_id": "op-delete",
            "agent_id": "ag-test",
            "mode": "permanent",
            "phase": "PartialFailed",
            "targets": ["runtime-ok", "runtime-failed"],
            "failed_targets": {"runtime-failed": "manager unavailable\nsecret omitted"},
            "total": 2,
            "pending": 0,
            "deleting": 0,
            "succeeded": 1,
            "failed": 1,
            "started_at": "2026-07-15T00:00:00Z",
        }
    )

    operations = store.load_bulk_operations()
    content = store.export_bulk_operation_csv("op-delete")
    rows = list(csv.DictReader(io.StringIO(content.decode("utf-8-sig"))))

    assert operations[0]["operation_id"] == "op-delete"
    assert operations[0]["failed"] == 1
    assert [row["record_type"] for row in rows] == [
        "bulk_operation",
        "bulk_operation_item",
        "bulk_operation_item",
    ]
    assert all(
        row["runtime_id"].startswith("sha256:")
        for row in rows
        if row["record_type"] == "bulk_operation_item"
    )
    failed_item = next(row for row in rows if row["item_status"] == "failed")
    assert "\n" not in failed_item["message"]
