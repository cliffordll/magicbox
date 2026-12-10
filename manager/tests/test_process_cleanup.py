import asyncio
import contextlib
import os
import signal
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mboxmgr.runtimes import manager as manager_module
from mboxmgr.runtimes.launcher import RuntimeHealthCheck
from mboxmgr.runtimes.logs import RuntimeLogCapture
from mboxmgr.runtimes.manager import (
    RuntimeConflictError,
    RuntimeLimitError,
    RuntimeManager,
    RuntimeTimeoutError,
)


def test_exited_leader_still_terminates_its_children(monkeypatch) -> None:
    signals = []

    def killpg(pid, sig):
        signals.append((pid, sig))
        if sig == 0:
            raise ProcessLookupError

    monkeypatch.setattr(os, "killpg", killpg, raising=False)
    process = SimpleNamespace(pid=98765, returncode=0, wait=AsyncMock(return_value=0))
    asyncio.run(RuntimeManager._terminate_process_group(process))
    assert signals == [(98765, signal.SIGTERM), (98765, 0)]
    process.wait.assert_awaited_once()


def test_confirmed_cleanup_never_signals_a_reused_group_number(monkeypatch) -> None:
    def killpg(pid, sig):
        if sig == 0:
            raise ProcessLookupError

    monkeypatch.setattr(os, "killpg", killpg, raising=False)
    process = SimpleNamespace(pid=98765, returncode=0, wait=AsyncMock(return_value=0))
    asyncio.run(RuntimeManager._terminate_process_group(process))

    def reused_group(pid, sig):
        raise AssertionError("must not signal the old PID again")

    monkeypatch.setattr(os, "killpg", reused_group, raising=False)
    asyncio.run(RuntimeManager._terminate_process_group(process))
    asyncio.run(RuntimeManager._terminate(process))
    process.wait.assert_awaited_once()


def test_children_ignoring_term_are_killed_even_when_leader_exited(monkeypatch) -> None:
    signals = []

    def killpg(pid, sig):
        signals.append(sig)
        if sig == 0 and 9 in signals:
            raise ProcessLookupError

    monkeypatch.setattr(os, "killpg", killpg, raising=False)
    monkeypatch.setattr(manager_module, "sys", SimpleNamespace(platform="not-linux"))
    monkeypatch.setattr(signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(manager_module, "PROCESS_STOP_TIMEOUT", 0.01)
    process = SimpleNamespace(pid=98765, returncode=0, wait=AsyncMock(return_value=0))
    asyncio.run(RuntimeManager._terminate_process_group(process))
    assert signals[0] == signal.SIGTERM
    assert signal.SIGKILL in signals


def test_children_surviving_kill_keep_cleanup_incomplete(monkeypatch) -> None:
    signals = []
    monkeypatch.setattr(os, "killpg", lambda pid, sig: signals.append(sig), raising=False)
    monkeypatch.setattr(signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(manager_module, "PROCESS_STOP_TIMEOUT", 0.01)
    monkeypatch.setattr(manager_module, "sys", SimpleNamespace(platform="not-linux"))
    process = SimpleNamespace(pid=98765, returncode=0, wait=AsyncMock(return_value=0))
    with pytest.raises(TimeoutError, match="still has live members"):
        asyncio.run(RuntimeManager._terminate_process_group(process))
    assert signal.SIGKILL in signals
    process.wait.assert_not_awaited()
    assert not getattr(process, "_mbox_cleanup_complete", False)


def test_linux_group_ignores_zombies_but_waits_for_live_members(tmp_path, monkeypatch) -> None:
    proc = tmp_path / "proc"
    proc.mkdir()
    for pid, state, group in ((10, "Z", 98765), (11, "S", 98765), (12, "S", 333)):
        directory = proc / str(pid)
        directory.mkdir()
        (directory / "stat").write_text(f"{pid} (worker (child)) {state} 1 {group} 98765")
    monkeypatch.setattr(os, "killpg", lambda *args: None, raising=False)
    monkeypatch.setattr(manager_module, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(manager_module, "Path", lambda path: proc)
    assert RuntimeManager._process_group_has_live_members(98765)
    (proc / "11" / "stat").write_text("11 (worker) Z 1 98765 98765")
    assert not RuntimeManager._process_group_has_live_members(98765)
    (proc / "10" / "stat").write_text("incomplete")
    with pytest.raises(TimeoutError, match="Cannot confirm"):
        RuntimeManager._process_group_has_live_members(98765)


def test_process_pipe_wait_has_a_deadline(monkeypatch) -> None:
    def missing_group(pid, sig):
        raise ProcessLookupError

    async def never_returns():
        await asyncio.Event().wait()

    monkeypatch.setattr(os, "killpg", missing_group, raising=False)
    monkeypatch.setattr(manager_module, "PROCESS_STOP_TIMEOUT", 0.01)
    process = SimpleNamespace(pid=98765, returncode=0, wait=never_returns)
    with pytest.raises(TimeoutError):
        asyncio.run(RuntimeManager._terminate_process_group(process))


def test_log_reader_without_eof_is_cancelled_with_a_deadline(tmp_path) -> None:
    async def exercise():
        capture = RuntimeLogCapture(tmp_path, 1024)
        reader = asyncio.StreamReader()
        task = asyncio.create_task(capture._pump(reader, capture.stdout_path))
        capture._tasks = (task,)
        reader.feed_data(b"last output\n")
        await asyncio.sleep(0)
        with pytest.raises(TimeoutError):
            await capture.wait_closed(timeout=0.01)
        assert task.cancelled()
        assert capture.stdout_path.read_bytes() == b"last output\n"

    asyncio.run(exercise())


def test_stop_timeout_can_be_retried_and_releases_capacity(tmp_path, monkeypatch) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        try:
            await manager.start("agent-cleanup", "runtime-cleanup", "agent-mock-v1")
            runtime = manager._runtimes["runtime-cleanup"]
            # Reproduce the reported gap: the leader and supervisor have exited
            # but the next stop still cannot finish its cleanup.
            if runtime.supervisor_task is not None:
                runtime.supervisor_task.cancel()
                await asyncio.gather(runtime.supervisor_task, return_exceptions=True)
            await RuntimeManager._terminate(runtime.agent_process)
            runtime.supervisor_task = None
            monkeypatch.setattr(
                runtime.logs, "wait_closed", AsyncMock(side_effect=[TimeoutError(), None])
            )
            with pytest.raises(RuntimeTimeoutError, match="cleanup timed out"):
                await manager.stop("agent-cleanup", "runtime-cleanup")
            assert manager._background_stops == {}
            assert runtime.status.state.value == "stopping"
            current = await manager.get("runtime-cleanup", "agent-cleanup")
            assert current.state.value == "stopping"
            assert (await manager.list("agent-cleanup"))[0].state.value == "stopping"
            assert (await manager.capacity()).available_runtime_slots == 0
            with pytest.raises(RuntimeLimitError):
                await manager.start("another-agent", "another-runtime", "agent-mock-v1")
            result = await manager.stop("agent-cleanup", "runtime-cleanup")
            assert result.state.value == "stopped"
            assert result.stopped_at is not None
            assert (await manager.capacity()).available_runtime_slots == 1
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


@pytest.mark.parametrize("cleanup_error", [TimeoutError, PermissionError])
def test_supervisor_cleanup_timeout_keeps_capacity_reserved(
    tmp_path, monkeypatch, cleanup_error
) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        try:
            await manager.start("agent-supervised", "runtime-supervised", "agent-mock-v1")
            runtime = manager._runtimes["runtime-supervised"]
            if runtime.supervisor_task is not None:
                runtime.supervisor_task.cancel()
                await asyncio.gather(runtime.supervisor_task, return_exceptions=True)
            process = runtime.agent_process
            await RuntimeManager._terminate(process)
            monkeypatch.setattr(
                manager, "_terminate", AsyncMock(side_effect=[cleanup_error(), None])
            )
            await manager._supervise_runtime(
                runtime.status.runtime_id, runtime.status.generation, process
            )
            assert (await manager.get("runtime-supervised")).state.value == "stopping"
            assert (await manager.capacity()).available_runtime_slots == 0
            await manager.stop("agent-supervised", "runtime-supervised")
            assert (await manager.capacity()).available_runtime_slots == 1
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


@pytest.mark.parametrize("failure_stage", ["port", "health", "identity", "spawn"])
def test_failed_restart_stop_retry_owns_new_process(tmp_path, monkeypatch, failure_stage) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        try:
            await manager.start("agent-retry", "runtime-retry", "agent-mock-v1")
            runtime = manager._runtimes["runtime-retry"]
            if runtime.supervisor_task is not None:
                runtime.supervisor_task.cancel()
                await asyncio.gather(runtime.supervisor_task, return_exceptions=True)
            await RuntimeManager._terminate(runtime.agent_process)
            old = SimpleNamespace(pid=1001, returncode=1)
            new = SimpleNamespace(pid=1002, returncode=None)
            runtime.agent_process = old
            runtime.supervisor_task = None
            spec = runtime.resolved_spec.spec
            spec.restart_policy = "OnFailure"
            spec.max_restarts = 1
            spec.restart_backoff_seconds = 0
            spec.health_check = RuntimeHealthCheck(path="/health")
            cleaned = []
            failures = 1

            async def terminate(process):
                nonlocal failures
                cleaned.append(process.pid)
                if process is new and failures:
                    failures -= 1
                    raise TimeoutError("new process is still alive")
                process.returncode = 0

            async def spawn(capture, environment, command, *, on_spawn=None):
                on_spawn(new)
                if failure_stage == "spawn":
                    raise TimeoutError("spawn cleanup timed out")
                return new

            async def port_ready(port, process):
                if failure_stage == "port":
                    raise RuntimeConflictError("port not ready")

            async def health_ready(*args):
                if failure_stage == "health":
                    raise RuntimeConflictError("health check failed")

            def identity(*args):
                raise RuntimeConflictError("identity check failed")

            monkeypatch.setattr(manager, "_terminate", terminate)
            monkeypatch.setattr(manager, "_spawn", spawn)
            monkeypatch.setattr(manager, "_wait_for_port", port_ready)
            monkeypatch.setattr(manager, "_wait_for_health", health_ready)
            monkeypatch.setattr(manager, "_validate_identity", identity)
            await manager._supervise_runtime("runtime-retry", runtime.status.generation, old)
            assert runtime.agent_process is new
            assert runtime.status.components["agent"].pid == 1002
            assert (await manager.get("runtime-retry")).state.value == "stopping"
            assert (await manager.capacity()).available_runtime_slots == 0
            assert cleaned == [1001, 1002]
            result = await manager.stop("agent-retry", "runtime-retry")
            assert result.state.value == "stopped"
            assert cleaned == [1001, 1002, 1002]
            assert (await manager.capacity()).available_runtime_slots == 1
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


@pytest.mark.parametrize("attach_failure", [False, True])
def test_spawn_publishes_handle_before_its_own_cleanup_can_timeout(
    tmp_path, monkeypatch, attach_failure
) -> None:
    async def exercise():
        manager = RuntimeManager(log_dir=tmp_path)
        process = SimpleNamespace(pid=1002, returncode=1)
        owned = []
        def attach(value):
            if attach_failure:
                raise RuntimeError("cannot attach logs")

        capture = SimpleNamespace(attach=attach, wait_closed=AsyncMock())
        monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))

        async def terminate(value):
            assert owned == [process]
            assert value is process
            raise TimeoutError("cleanup failed before spawn returned")

        monkeypatch.setattr(manager, "_terminate", terminate)
        with pytest.raises(TimeoutError):
            await manager._spawn(capture, {}, ("test-only",), on_spawn=owned.append)
        assert owned == [process]

    asyncio.run(exercise())


@pytest.mark.skipif(os.name == "nt", reason="POSIX process groups required")
@pytest.mark.parametrize("leader_exits", [True, False])
def test_real_orphan_ignoring_term_does_not_block_process_and_log_cleanup(
    tmp_path, leader_exits
) -> None:
    async def exercise():
        ready = tmp_path / "child.pid"
        child = (
            "import os,signal,time;from pathlib import Path;"
            "signal.signal(signal.SIGTERM,signal.SIG_IGN);"
            f"Path({str(ready)!r}).write_text(str(os.getpid()));time.sleep(60)"
        )
        leader = (
            "import os,subprocess,sys,time;from pathlib import Path;"
            f"subprocess.Popen([sys.executable,'-c',{child!r}]);"
            f"p=Path({str(ready)!r});"
            "\nwhile not p.exists(): time.sleep(0.01)\n"
            + ("os._exit(0)" if leader_exits else "time.sleep(60)")
        )
        capture = RuntimeLogCapture(tmp_path / "logs", 1024)
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", leader, start_new_session=True,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        capture.attach(process)
        try:
            async with asyncio.timeout(5):
                while not ready.exists() or (leader_exits and process.returncode is None):
                    await asyncio.sleep(0.01)
            assert ready.exists()
            await asyncio.wait_for(RuntimeManager._terminate(process), timeout=8)
            await capture.wait_closed()
            child_pid = int(ready.read_text())
            if sys.platform == "linux":
                status = Path(f"/proc/{child_pid}/stat")
                assert not status.exists() or status.read_text().split()[2] == "Z"
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await asyncio.wait_for(process.wait(), timeout=5)
            await capture.wait_closed()

    asyncio.run(exercise())
