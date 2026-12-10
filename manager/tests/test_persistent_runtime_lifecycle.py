import asyncio
import json

from mboxmgr.runtimes.manager import RuntimeConflictError, RuntimeLimitError, RuntimeManager
from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.sqlite import SqliteRuntimeRepository


async def wait_for_phase(
    manager: RuntimeManager,
    runtime_id: str,
    phase: RuntimePhase,
) -> None:
    # Allow the Manager's 10-second startup deadline plus time to publish the result.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 12
    observed = None
    while loop.time() < deadline:
        runtime = await manager.get(runtime_id)
        observed = runtime.state if runtime is not None else None
        if observed == phase:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"Runtime {runtime_id} did not reach {phase.value}; observed {observed}")


def test_stopped_runtime_starts_once_with_original_identity_and_parameters(tmp_path) -> None:
    async def exercise() -> None:
        specs = tmp_path / "runtime-specs.json"
        specs.write_text(
            json.dumps(
                {
                    "specs": {
                        "persistent-mock-v1": {
                            "command": [
                                "{python_executable}",
                                "-m",
                                "mock.server.agent_process",
                            ],
                            "parameters": {
                                "app_id": {
                                    "environment": "APP_ID",
                                    "pattern": "^[a-z0-9-]+$",
                                }
                            },
                        }
                    }
                }
            ),
            encoding="utf-8",
        )
        database = tmp_path / "mboxmgr.db"
        first_repository = SqliteRuntimeRepository(database)
        first_repository.initialize()
        first_manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            runtime_specs=specs,
            repository=first_repository,
        )
        try:
            created = await first_manager.start(
                "agent-persistent",
                "runtime-persistent",
                "persistent-mock-v1",
                runtime_parameters={"app_id": "app-1"},
            )
            assert created.start_requested_at is not None
            assert created.process_started_at is not None
            assert created.running_at is not None
            assert created.queue_duration_ms is not None
            assert created.queue_duration_ms >= 0
            assert created.dispatch_duration_ms is not None
            assert created.dispatch_duration_ms >= 0
            assert created.agent_startup_duration_ms is not None
            assert created.agent_startup_duration_ms >= 0
            original_home = first_manager._runtimes[created.runtime_id].home.root
            stopped_first = await first_manager.stop(created.agent_id, created.runtime_id)
            assert stopped_first.stop_requested_at is not None
            assert stopped_first.stopped_at is not None
            assert stopped_first.stopped_at >= stopped_first.stop_requested_at
            assert stopped_first.stop_duration_ms is not None
            assert stopped_first.stop_duration_ms >= 0
            assert first_manager._runtimes[created.runtime_id].agent_process is None
            # A confirmed user stop must remain authoritative across multiple
            # supervisor/health-check scheduling opportunities.
            await asyncio.sleep(0.3)
            observed = await first_manager.get(created.runtime_id, created.agent_id)
            assert observed is not None
            assert observed.state == RuntimePhase.STOPPED
            assert first_manager._runtimes[created.runtime_id].agent_process is None

        finally:
            await first_manager.shutdown()
            first_repository.close()

        second_repository = SqliteRuntimeRepository(database)
        second_repository.initialize()
        second_manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            runtime_specs=specs,
            repository=second_repository,
        )
        try:
            stopped = await second_manager.get("runtime-persistent", "agent-persistent")
            assert stopped is not None
            assert stopped.state == RuntimePhase.STOPPED
            await asyncio.sleep(0.3)
            persisted = await second_manager.get("runtime-persistent", "agent-persistent")
            assert persisted is not None
            assert persisted.state == RuntimePhase.STOPPED
            assert second_manager._runtimes["runtime-persistent"].agent_process is None

            attempts = await asyncio.gather(
                second_manager.accept_persisted_start(
                    "agent-persistent",
                    "runtime-persistent",
                ),
                second_manager.accept_persisted_start(
                    "agent-persistent",
                    "runtime-persistent",
                ),
            )
            assert all(status.runtime_id == "runtime-persistent" for status in attempts)
            assert all(status.generation == 1 for status in attempts)
            await wait_for_phase(
                second_manager,
                "runtime-persistent",
                RuntimePhase.RUNNING,
            )

            managed = second_manager._runtimes["runtime-persistent"]
            running = await second_manager.get("runtime-persistent", "agent-persistent")
            assert running is not None
            assert running.start_requested_at is not None
            assert running.running_at is not None
            assert running.restart_duration_ms is not None
            assert running.restart_duration_ms >= 0
            assert managed.home.root == original_home
            assert managed.environment["APP_ID"] == "app-1"
            assert managed.agent_process is not None
            for _ in range(100):
                if not second_manager._background_starts:
                    break
                await asyncio.sleep(0.01)
            assert len(second_manager._background_starts) == 0
        finally:
            await second_manager.shutdown()
            second_repository.close()

    asyncio.run(exercise())


def test_persisted_start_respects_capacity_and_rejects_failed_runtime(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=1,
            max_active_runtimes_per_agent=1,
        )
        try:
            dormant = await manager.start(
                "agent-persistent",
                "runtime-dormant",
                "agent-mock-v1",
            )
            await manager.stop(dormant.agent_id, dormant.runtime_id)
            active = await manager.start(
                "agent-persistent",
                "runtime-active",
                "agent-mock-v1",
            )
            try:
                await manager.accept_persisted_start(
                    dormant.agent_id,
                    dormant.runtime_id,
                )
            except RuntimeLimitError:
                pass
            else:
                raise AssertionError("Persisted start bypassed Runtime capacity")

            await manager.stop(active.agent_id, active.runtime_id)
            failed = await manager.start(
                "agent-persistent",
                "runtime-failed",
                "agent-mock-v1",
            )
            resolved_spec = manager._runtimes[failed.runtime_id].resolved_spec
            assert resolved_spec is not None
            resolved_spec.spec.max_restarts = 0
            process = manager._runtimes[failed.runtime_id].agent_process
            assert process is not None
            process.kill()
            await wait_for_phase(manager, failed.runtime_id, RuntimePhase.FAILED)

            try:
                await manager.accept_persisted_start(
                    failed.agent_id,
                    failed.runtime_id,
                )
            except RuntimeConflictError as exc:
                assert "must be stopped before start" in str(exc)
            else:
                raise AssertionError("Failed Runtime was restarted through the dormant API")
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


def test_reset_rebuilds_local_home_and_increments_generation(tmp_path) -> None:
    async def exercise() -> None:
        repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
        repository.initialize()
        manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            repository=repository,
        )
        try:
            created = await manager.start(
                "agent-persistent",
                "runtime-reset",
                "agent-mock-v1",
            )
            managed = manager._runtimes[created.runtime_id]
            marker = managed.home.data_dir / "old-session.txt"
            marker.write_text("must disappear", encoding="utf-8")
            external_state = tmp_path / "external-agent-state.txt"
            external_state.write_text("owned by Agent", encoding="utf-8")
            await manager.stop(created.agent_id, created.runtime_id)

            reset = await manager.reset(created.agent_id, created.runtime_id)
            assert reset.state == RuntimePhase.STOPPED
            assert reset.runtime_id == created.runtime_id
            assert reset.generation == created.generation + 1
            assert reset.components["agent"].pid is None
            assert reset.components["agent"].port is None
            assert not marker.exists()
            assert external_state.read_text(encoding="utf-8") == "owned by Agent"

            rows = repository.list(created.agent_id)
            assert len(rows) == 1
            assert rows[0].generation == reset.generation
            restarted = await manager.accept_persisted_start(
                created.agent_id,
                created.runtime_id,
            )
            assert restarted.generation == reset.generation
            await wait_for_phase(manager, created.runtime_id, RuntimePhase.RUNNING)
        finally:
            await manager.shutdown()
            repository.close()

    asyncio.run(exercise())


def test_delete_is_the_only_path_that_removes_record_and_home(tmp_path) -> None:
    async def exercise() -> None:
        repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
        repository.initialize()
        manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            repository=repository,
        )
        try:
            created = await manager.start(
                "agent-persistent",
                "runtime-delete",
                "agent-mock-v1",
            )
            home = manager._runtimes[created.runtime_id].home.root
            results = await asyncio.gather(
                manager.delete(created.agent_id, created.runtime_id),
                manager.delete(created.agent_id, created.runtime_id),
            )
            assert all(result.deleted for result in results)
            assert all(result.delete_duration_ms >= 0 for result in results)
            assert all(result.deleted_at >= result.delete_started_at for result in results)
            assert await manager.get(created.runtime_id, created.agent_id) is None
            assert repository.get(created.runtime_id) is None
            assert not home.exists()
            repeated = await manager.delete(created.agent_id, created.runtime_id)
            assert repeated.deleted is False
            assert repeated.delete_duration_ms == 0
            capacity = await manager.capacity()
            assert capacity.active_runtimes == 0
            assert capacity.capacity_consistent is True
        finally:
            await manager.shutdown()
            repository.close()

    asyncio.run(exercise())


def test_concurrent_runtime_deletes_are_bounded(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            max_active_runtimes=5,
            max_active_runtimes_per_agent=5,
            max_concurrent_deletes=2,
        )
        runtimes = [
            await manager.start(
                "agent-delete-limit",
                f"runtime-delete-limit-{index}",
                "agent-mock-v1",
            )
            for index in range(5)
        ]
        for runtime in runtimes:
            await manager.stop(runtime.agent_id, runtime.runtime_id)

        original_stop = manager.stop
        current = 0
        maximum = 0
        two_entered = asyncio.Event()
        release = asyncio.Event()

        async def bounded_stop(agent_id, runtime_id):
            nonlocal current, maximum
            current += 1
            maximum = max(maximum, current)
            if current == 2:
                two_entered.set()
            await release.wait()
            result = await original_stop(agent_id, runtime_id)
            current -= 1
            return result

        manager.stop = bounded_stop
        tasks = [
            asyncio.create_task(manager.delete(runtime.agent_id, runtime.runtime_id))
            for runtime in runtimes
        ]
        await two_entered.wait()
        await asyncio.sleep(0)
        assert maximum == 2
        release.set()
        results = await asyncio.gather(*tasks)
        assert all(result.deleted for result in results)
        assert maximum == 2
        await manager.shutdown()

    asyncio.run(exercise())


def test_delete_and_reset_restore_runtime_home_when_persistence_fails(tmp_path) -> None:
    async def exercise() -> None:
        repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
        repository.initialize()
        manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            repository=repository,
        )
        try:
            created = await manager.start(
                "agent-persistent",
                "runtime-rollback",
                "agent-mock-v1",
            )
            home = manager._runtimes[created.runtime_id].home
            marker = home.data_dir / "session.txt"
            marker.write_text("preserve me", encoding="utf-8")
            await manager.stop(created.agent_id, created.runtime_id)

            original_create = repository.create
            repository.create = lambda runtime: (_ for _ in ()).throw(OSError("write failed"))
            try:
                await manager.reset(created.agent_id, created.runtime_id)
            except RuntimeConflictError:
                pass
            else:
                raise AssertionError("Reset succeeded after persistence failure")
            finally:
                repository.create = original_create
            assert marker.read_text(encoding="utf-8") == "preserve me"
            unchanged = await manager.get(created.runtime_id, created.agent_id)
            assert unchanged is not None
            assert unchanged.generation == created.generation

            original_delete = repository.delete
            repository.delete = lambda runtime_id: (_ for _ in ()).throw(OSError("write failed"))
            try:
                await manager.delete(created.agent_id, created.runtime_id)
            except RuntimeConflictError:
                pass
            else:
                raise AssertionError("Delete succeeded after persistence failure")
            finally:
                repository.delete = original_delete
            assert repository.get(created.runtime_id) is not None
            assert (await manager.get(created.runtime_id)).state == RuntimePhase.STOPPED
            await manager.delete(created.agent_id, created.runtime_id)
            assert repository.get(created.runtime_id) is None
        finally:
            await manager.shutdown()
            repository.close()

    asyncio.run(exercise())


def test_delete_retains_record_when_home_cleanup_fails(tmp_path, monkeypatch) -> None:
    from mboxmgr.runtimes.workspace import RuntimeHome

    async def exercise() -> None:
        repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
        repository.initialize()
        manager = RuntimeManager(log_dir=tmp_path / "runtimes", repository=repository)
        try:
            created = await manager.start("agent-cleanup", "runtime-cleanup", "agent-mock-v1")
            home = manager._runtimes[created.runtime_id].home
            def deny_move(*args, **kwargs):
                raise PermissionError("test directory cleanup denied")
            monkeypatch.setattr(RuntimeHome, "remove", deny_move)
            try:
                await manager.delete(created.agent_id, created.runtime_id)
            except RuntimeConflictError:
                pass
            else:
                raise AssertionError("file cleanup failure reported success")
            assert (await manager.get(created.runtime_id)).state == RuntimePhase.STOPPED
            assert repository.get(created.runtime_id) is not None
            assert home.root.exists()
            monkeypatch.undo()
            result = await manager.delete(created.agent_id, created.runtime_id)
            assert result.deleted
            assert await manager.get(created.runtime_id) is None
            assert repository.get(created.runtime_id) is None
            capacity = await manager.capacity()
            assert capacity.active_runtimes == 0
        finally:
            await manager.shutdown()
            repository.close()

    asyncio.run(exercise())
