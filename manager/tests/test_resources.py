import asyncio
import json
import sys

import pytest

from mboxmgr.runtimes.manager import RuntimeLimitError, RuntimeManager, RuntimeTimeoutError


def assert_capacity_ledger(capacity) -> None:
    assert (
        capacity.active_runtimes
        + capacity.starts_in_progress
        + capacity.starts_pending
        + capacity.available_runtime_slots
        == capacity.active_runtime_limit
    )
    assert capacity.capacity_consistent is True
    assert capacity.capacity_inconsistency == 0


def test_concurrent_identical_starts_share_one_runtime(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(log_dir=tmp_path)
        first, second = await asyncio.gather(
            manager.start("agent-a", "runtime-stable", "agent-mock-v1"),
            manager.start("agent-a", "runtime-stable", "agent-mock-v1"),
        )
        assert first.runtime_id == second.runtime_id == "runtime-stable"
        assert await manager.count() == 1
        await manager.shutdown()

    asyncio.run(exercise())


def test_global_limit_reserves_capacity_before_process_start(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        entered = asyncio.Event()
        release = asyncio.Event()

        async def fake_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            entered.set()
            await release.wait()
            return object()

        manager._start_process = fake_start
        first = asyncio.create_task(manager.start("agent-a", "runtime-a", "agent-mock-v1"))
        await entered.wait()
        capacity = await manager.capacity()
        assert capacity.active_runtimes == 0
        assert capacity.available_runtime_slots == 0
        assert capacity.starts_in_progress == 1
        assert capacity.starts_pending == 0
        assert_capacity_ledger(capacity)
        with pytest.raises(RuntimeLimitError, match="this Pod"):
            await manager.start("agent-b", "runtime-b", "agent-mock-v1")
        release.set()
        await first
        assert manager._start_reservations == {}

    asyncio.run(exercise())


def test_six_concurrent_starts_reserve_at_most_five_slots(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=5,
            max_active_runtimes_per_agent=5,
            max_concurrent_starts=5,
        )
        entered = 0
        five_entered = asyncio.Event()
        release = asyncio.Event()

        async def fake_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            nonlocal entered
            entered += 1
            if entered == 5:
                five_entered.set()
            await release.wait()
            return object()

        manager._start_process = fake_start
        tasks = [
            asyncio.create_task(
                manager.start(
                    "agent-capacity",
                    f"runtime-capacity-{index}",
                    "agent-mock-v1",
                )
            )
            for index in range(6)
        ]
        await five_entered.wait()
        capacity = await manager.capacity()
        assert capacity.active_runtime_limit == 5
        assert capacity.active_runtimes == 0
        assert capacity.starts_in_progress == 5
        assert capacity.starts_pending == 0
        assert capacity.available_runtime_slots == 0
        assert_capacity_ledger(capacity)

        release.set()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert sum(isinstance(result, RuntimeLimitError) for result in results) == 1
        assert sum(not isinstance(result, Exception) for result in results) == 5
        assert entered == 5
        assert manager._start_reservations == {}
        assert manager._runtime_start_reservations == {}

    asyncio.run(exercise())


def test_per_agent_limit_does_not_block_other_agents(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=3,
            max_active_runtimes_per_agent=1,
            max_concurrent_starts=2,
        )
        entered = 0
        both_entered = asyncio.Event()
        release = asyncio.Event()

        async def fake_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            nonlocal entered
            entered += 1
            if entered == 2:
                both_entered.set()
            await release.wait()
            return object()

        manager._start_process = fake_start
        first = asyncio.create_task(manager.start("agent-a", "runtime-a1", "agent-mock-v1"))
        await asyncio.sleep(0)
        with pytest.raises(RuntimeLimitError, match="Agent agent-a"):
            await manager.start("agent-a", "runtime-a2", "agent-mock-v1")
        second = asyncio.create_task(manager.start("agent-b", "runtime-b", "agent-mock-v1"))
        await both_entered.wait()
        release.set()
        await asyncio.gather(first, second)

    asyncio.run(exercise())


def test_concurrent_process_starts_do_not_exceed_limit(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=10,
            max_active_runtimes_per_agent=10,
            max_concurrent_starts=2,
        )
        current = 0
        maximum = 0
        two_started = asyncio.Event()

        async def fake_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            nonlocal current, maximum
            current += 1
            maximum = max(maximum, current)
            if current == 2:
                two_started.set()
            await asyncio.sleep(0.03)
            current -= 1
            return object()

        manager._start_process = fake_start
        tasks = [
            asyncio.create_task(
                manager.start(f"agent-{index}", f"runtime-{index}", "agent-mock-v1")
            )
            for index in range(6)
        ]
        await two_started.wait()
        capacity = await manager.capacity()
        assert capacity.starts_in_progress == 2
        assert capacity.starts_pending == 4
        assert capacity.available_runtime_slots == 4
        assert_capacity_ledger(capacity)
        await asyncio.gather(*tasks)
        assert maximum == 2
        assert manager._start_reservations == {}

    asyncio.run(exercise())


def test_start_timeout_releases_reservation_and_slot(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=1,
            max_concurrent_starts=1,
            agent_start_timeout_seconds=0.02,
        )

        async def fake_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            await asyncio.sleep(1)

        manager._start_process = fake_start
        with pytest.raises(RuntimeTimeoutError, match="0.02 seconds"):
            await manager.start("agent-timeout", "runtime-timeout", "agent-mock-v1")
        assert manager._start_reservations == {}
        assert manager._start_semaphore._value == 1

    asyncio.run(exercise())


def test_start_timeout_does_not_include_waiting_for_concurrency_slot(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=6,
            max_active_runtimes_per_agent=6,
            max_concurrent_starts=1,
            agent_start_timeout_seconds=0.2,
        )
        entered = 0

        async def fake_start(
            agent_id,
            runtime_id,
            generation,
            runtime_spec,
            runtime_config_hash,
            runtime_parameters,
            port,
        ):
            nonlocal entered
            entered += 1
            await asyncio.sleep(0.05)
            return object()

        manager._start_process = fake_start
        results = await asyncio.gather(
            *(
                manager.start("agent-queue", f"runtime-{index}", "agent-mock-v1")
                for index in range(6)
            )
        )

        assert len(results) == 6
        assert entered == 6
        assert manager._start_reservations == {}
        assert manager._start_semaphore._value == 1

    asyncio.run(exercise())


def test_real_process_is_terminated_when_start_times_out(tmp_path) -> None:
    launch_spec = tmp_path / "slow-agent.json"
    launch_spec.write_text(
        json.dumps(
            {
                "specs": {
                    "slow-v1": {"command": [sys.executable, "-c", "import time; time.sleep(60)"]}
                }
            }
        ),
        encoding="utf-8",
    )
    manager = RuntimeManager(
        log_dir=tmp_path / "runtimes",
        runtime_specs=launch_spec,
        agent_start_timeout_seconds=0.05,
    )

    with pytest.raises(RuntimeTimeoutError):
        asyncio.run(manager.start("agent-slow", "runtime-slow", "slow-v1"))

    assert asyncio.run(manager.count()) == 0
    assert manager._start_reservations == {}


def test_drain_waits_until_existing_runtime_is_stopped(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            # Windows waits up to three seconds before force-killing the process tree.
            # Keep the drain deadline above the cross-platform termination grace period.
            drain_timeout_seconds=10,
        )
        try:
            await manager.start("agent-drain-wait", "runtime-drain-wait", "agent-mock-v1")
            waiting = asyncio.create_task(manager.drain(wait=True))
            await asyncio.sleep(0.05)
            assert not waiting.done()

            await manager.stop("agent-drain-wait", "runtime-drain-wait")
            manager_status = await waiting
            assert manager_status.state.value == "draining"
            assert manager_status.capacity.active_runtimes == 0
            assert manager_status.capacity.available_runtime_slots == 32
            assert_capacity_ledger(manager_status.capacity)
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


def test_concurrent_stops_share_cleanup_and_release_capacity(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(log_dir=tmp_path, max_active_runtimes=1)
        try:
            await manager.start("agent-stop", "runtime-stop", "agent-mock-v1")
            first, second = await asyncio.gather(
                manager.stop("agent-stop", "runtime-stop"),
                manager.stop("agent-stop", "runtime-stop"),
            )
            assert first.state.value == second.state.value == "stopped"
            assert first.components["agent"].pid is None
            assert first.components["agent"].port is None
            capacity = await manager.capacity()
            assert capacity.available_runtime_slots == 1
            assert_capacity_ledger(capacity)
            assert manager._background_stops == {}
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


def test_drain_seals_reserved_start_before_background_task_registration(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(log_dir=tmp_path)
        reserved = asyncio.Event()
        release = asyncio.Event()
        process_started = False
        original_reserve = manager._reserve_start

        async def paused_reserve(*args, **kwargs):
            result = await original_reserve(*args, **kwargs)
            reserved.set()
            await release.wait()
            return result

        async def forbidden_start(*args, **kwargs):
            nonlocal process_started
            process_started = True

        manager._reserve_start = paused_reserve
        manager._start_process = forbidden_start
        try:
            starting = asyncio.create_task(
                manager.accept_start(
                    "agent-race",
                    "runtime-race",
                    "agent-mock-v1",
                )
            )
            await reserved.wait()
            drained = await manager.drain()
            assert drained.state.value == "draining"
            release.set()

            result = await starting
            assert result.state.value == "stopped"
            assert process_started is False
            assert manager._start_reservations == {}
        finally:
            await manager.shutdown()

    asyncio.run(exercise())
