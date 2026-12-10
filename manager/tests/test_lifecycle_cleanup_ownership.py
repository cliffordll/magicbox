import asyncio
from types import SimpleNamespace

import pytest

from mboxmgr.runtimes.manager import (
    RuntimeConflictError,
    RuntimeLimitError,
    RuntimeManager,
    RuntimeTimeoutError,
)
from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.sqlite import SqliteRuntimeRepository


def fake_processes(manager, monkeypatch):
    state = SimpleNamespace(next_pid=1001, failing=False, spawn_failure=False, calls=[])

    async def spawn(capture, environment, command, *, on_spawn=None):
        process = SimpleNamespace(pid=state.next_pid, returncode=None)
        state.next_pid += 1
        on_spawn(process)
        assert any(
            owned.agent_process is process for owned in manager._starting_processes.values()
        )
        if state.failing and state.spawn_failure:
            raise TimeoutError("spawn cleanup timed out")
        return process

    async def ready(port, process):
        if state.failing:
            raise RuntimeConflictError("not ready")

    async def terminate(process):
        state.calls.append(process.pid)
        if state.failing:
            raise TimeoutError("child survived")
        process.returncode = 0

    monkeypatch.setattr(manager, "_spawn", spawn)
    monkeypatch.setattr(manager, "_wait_for_port", ready)
    monkeypatch.setattr(manager, "_validate_identity", lambda *args: {})
    monkeypatch.setattr(manager, "_terminate", terminate)
    return state


@pytest.mark.parametrize("entry", ["sync", "async", "restore", "generation"])
@pytest.mark.parametrize("spawn_failure", [False, True])
@pytest.mark.parametrize("persistent", [False, True])
def test_start_cleanup_timeout_retains_owner_and_capacity(
    tmp_path, monkeypatch, entry, spawn_failure, persistent
) -> None:
    async def exercise():
        repository = SqliteRuntimeRepository(tmp_path / "runtime.db") if persistent else None
        if repository is not None:
            repository.initialize()
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1, repository=repository)
        fake = fake_processes(manager, monkeypatch)
        try:
            if entry in {"restore", "generation"}:
                await manager.start("agent", "runtime", "agent-mock-v1")
                await manager.stop("agent", "runtime")
            fake.failing = True
            fake.spawn_failure = spawn_failure
            pid = fake.next_pid
            if entry == "sync":
                with pytest.raises(RuntimeTimeoutError):
                    await manager.start("agent", "runtime", "agent-mock-v1")
            elif entry == "generation":
                with pytest.raises(RuntimeTimeoutError):
                    await manager.start("agent", "runtime", "agent-mock-v1", generation=2)
            else:
                if entry == "restore":
                    await manager.accept_persisted_start("agent", "runtime")
                else:
                    await manager.accept_start("agent", "runtime", "agent-mock-v1")
                task = manager._background_starts["runtime"]
                await task
            runtime = manager._runtimes["runtime"]
            assert runtime.agent_process.pid == pid
            assert (await manager.get("runtime")).state.value == "stopping"
            assert (await manager.list())[0].state.value == "stopping"
            capacity = await manager.capacity()
            assert capacity.active_runtimes == 1
            assert capacity.available_runtime_slots == 0
            assert capacity.capacity_consistent
            if repository is not None:
                record = repository.get("runtime")
                assert record.pid == pid
                assert record.state.value == "stopping"
            assert manager._runtime_start_reservations == {}
            assert manager._starting_processes == {}
            with pytest.raises(RuntimeLimitError):
                await manager.start("other", "other-runtime", "agent-mock-v1")
            fake.failing = False
            stopped = await manager.stop("agent", "runtime")
            assert fake.calls[-1] == pid
            assert stopped.state.value == "stopped"
            assert (await manager.capacity()).available_runtime_slots == 1
        finally:
            fake.failing = False
            await manager.shutdown()
            if repository is not None:
                repository.close()

    asyncio.run(exercise())


def test_shutdown_attempts_all_runtimes_and_can_retry_failed_cleanup(tmp_path, monkeypatch) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path)
        fake = fake_processes(manager, monkeypatch)
        await manager.start("agent", "first", "agent-mock-v1")
        await manager.start("agent", "second", "agent-mock-v1")
        first = manager._runtimes["first"].agent_process
        second = manager._runtimes["second"].agent_process
        failed = True
        calls = []

        async def terminate(process):
            calls.append(process.pid)
            if process is first and failed:
                raise TimeoutError("still alive")
            process.returncode = 0

        monkeypatch.setattr(manager, "_terminate", terminate)
        try:
            with pytest.raises(RuntimeTimeoutError, match="first"):
                await manager.shutdown()
            assert calls == [first.pid, second.pid]
            assert manager._runtimes["first"].agent_process is first
            assert manager._runtimes["second"].agent_process is None
            assert (await manager.capacity()).active_runtimes == 1
            failed = False
            await manager.shutdown()
            assert calls == [first.pid, second.pid, first.pid]
            assert await manager.count() == 0
        finally:
            failed = False
            fake.failing = False
            await manager.shutdown()

    asyncio.run(exercise())


@pytest.mark.parametrize("all_writes_fail", [False, True])
def test_shutdown_state_write_failure_does_not_skip_cleanup_or_supervisors(
    tmp_path, monkeypatch, all_writes_fail
) -> None:
    async def exercise():
        repository = SqliteRuntimeRepository(tmp_path / "shutdown.db")
        repository.initialize()
        manager = RuntimeManager(log_dir=tmp_path, repository=repository)
        fake = fake_processes(manager, monkeypatch)
        write_failed = True
        persist = manager._persist_state
        failed_ids = {"first", "second"} if all_writes_fail else {"first"}

        def save(status, state, **kwargs):
            if write_failed and state == RuntimePhase.STOPPED and status.runtime_id in failed_ids:
                raise OSError("database write failed")
            return persist(status, state, **kwargs)

        try:
            await manager.start("agent", "first", "agent-mock-v1")
            await manager.start("agent", "second", "agent-mock-v1")
            supervisors = [r.supervisor_task for r in manager._runtimes.values()]
            monkeypatch.setattr(manager, "_persist_state", save)
            with pytest.raises(RuntimeTimeoutError, match="first") as failure:
                await manager.shutdown()
            if all_writes_fail:
                assert "second" in str(failure.value)
            assert fake.calls == [1001, 1002]
            assert all(task.done() for task in supervisors)
            assert all(r.agent_process is None for r in manager._runtimes.values())
            assert manager._shutdown_persist_pending == failed_ids
            assert (await manager.capacity()).active_runtimes == 0
            assert repository.get("first").state == RuntimePhase.RUNNING
            expected = RuntimePhase.RUNNING if all_writes_fail else RuntimePhase.STOPPED
            assert repository.get("second").state == expected

            write_failed = False
            await manager.shutdown()
            assert fake.calls == [1001, 1002]  # Retry writes, never old PID signals.
            assert manager._shutdown_persist_pending == set()
            assert repository.get("first").state == RuntimePhase.STOPPED
            assert repository.get("second").state == RuntimePhase.STOPPED
            assert await manager.count() == 0
        finally:
            write_failed = False
            await manager.shutdown()
            repository.close()

    asyncio.run(exercise())


def test_generation_replacement_waits_for_previous_cleanup(tmp_path, monkeypatch) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        fake = fake_processes(manager, monkeypatch)
        try:
            await manager.start("agent", "runtime", "agent-mock-v1")
            fake.failing = True
            with pytest.raises(RuntimeTimeoutError, match="Previous generation"):
                await manager.start("agent", "runtime", "agent-mock-v1", generation=2)
            assert fake.next_pid == 1002
            assert manager._runtimes["runtime"].agent_process.pid == 1001
            assert (await manager.get("runtime")).generation == 1
            assert (await manager.capacity()).available_runtime_slots == 0
            fake.failing = False
            await manager.stop("agent", "runtime")
            result = await manager.start("agent", "runtime", "agent-mock-v1", generation=2)
            assert result.generation == 2
            assert manager._runtimes["runtime"].agent_process.pid == 1002
        finally:
            fake.failing = False
            await manager.shutdown()

    asyncio.run(exercise())


@pytest.mark.parametrize("background", [False, True])
def test_shutdown_keeps_failed_inflight_start_for_cleanup_retry(
    tmp_path, monkeypatch, background
) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        fake = fake_processes(manager, monkeypatch)
        entered = asyncio.Event()
        process = SimpleNamespace(pid=1001, returncode=None)

        async def spawn(capture, environment, command, *, on_spawn=None):
            on_spawn(process)
            entered.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(manager, "_spawn", spawn)
        fake.failing = True
        if background:
            await manager.accept_start("agent", "runtime", "agent-mock-v1")
            task = manager._background_starts["runtime"]
        else:
            task = asyncio.create_task(manager.start("agent", "runtime", "agent-mock-v1"))
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            with pytest.raises(RuntimeTimeoutError, match="runtime"):
                await manager.shutdown()
            await asyncio.gather(task, return_exceptions=True)
            assert manager._runtimes["runtime"].agent_process is process
            assert (await manager.capacity()).available_runtime_slots == 0
        finally:
            fake.failing = False
            await manager.shutdown()

    asyncio.run(exercise())


def test_failed_supervised_runtime_drops_confirmed_process_reference(tmp_path, monkeypatch) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path)
        fake = fake_processes(manager, monkeypatch)
        try:
            await manager.start("agent", "runtime", "agent-mock-v1")
            runtime = manager._runtimes["runtime"]
            runtime.resolved_spec.spec.restart_policy = "Never"
            runtime.agent_process.returncode = 1
            await runtime.supervisor_task
            assert runtime.status.state.value == "failed"
            assert runtime.agent_process is None
            assert fake.calls == [1001]
            await manager.stop("agent", "runtime")
            await manager.delete("agent", "runtime")
            assert fake.calls == [1001]
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


def test_shutdown_before_background_start_runs_releases_reservation(tmp_path, monkeypatch) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        fake_processes(manager, monkeypatch)
        await manager.accept_start("agent", "runtime", "agent-mock-v1")
        reservation = manager._runtime_start_reservations["runtime"]
        await manager.shutdown()
        assert reservation.completed.is_set()
        assert manager._runtime_start_reservations == {}
        assert manager._starting_processes == {}
        assert (await manager.capacity()).available_runtime_slots == 1

    asyncio.run(exercise())


def test_cancelled_cleanup_transfer_still_retains_owner_before_releasing_slot(
    tmp_path, monkeypatch
) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        fake = fake_processes(manager, monkeypatch)
        retain = manager._retain_start_cleanup
        calls = 0

        def interrupted(owned):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise asyncio.CancelledError
            retain(owned)

        monkeypatch.setattr(manager, "_retain_start_cleanup", interrupted)
        fake.failing = True
        try:
            with pytest.raises(asyncio.CancelledError):
                await manager.start("agent", "runtime", "agent-mock-v1")
            assert calls == 2
            assert manager._runtimes["runtime"].agent_process.pid == 1001
            assert manager._runtime_start_reservations == {}
            assert (await manager.capacity()).available_runtime_slots == 0
            fake.failing = False
            await manager.stop("agent", "runtime")
            assert (await manager.capacity()).available_runtime_slots == 1
        finally:
            fake.failing = False
            await manager.shutdown()

    asyncio.run(exercise())
