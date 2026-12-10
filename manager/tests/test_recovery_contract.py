import asyncio
from dataclasses import fields

from mboxmgr.runtimes.manager import RuntimeLimitError, RuntimeManager
from mboxmgr.runtimes.models import RuntimePhase
from mboxmgr.storage.sqlite import SqliteRuntimeRepository


async def wait_for_state(
    manager: RuntimeManager,
    runtime_id: str,
    expected: RuntimePhase,
) -> None:
    for _ in range(200):
        status = await manager.get(runtime_id)
        if status is not None and status.state == expected:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"Runtime {runtime_id} did not reach {expected.value}")


def test_failed_runtime_releases_capacity_and_allows_replacement(tmp_path) -> None:
    async def exercise() -> None:
        manager = RuntimeManager(
            log_dir=tmp_path,
            max_active_runtimes=1,
            max_active_runtimes_per_agent=1,
        )
        try:
            first = await manager.start(
                "agent-recovery",
                "runtime-recovery-1",
                "agent-mock-v1",
            )
            first_process = manager._runtimes[first.runtime_id].agent_process
            assert first_process is not None
            resolved_spec = manager._runtimes[first.runtime_id].resolved_spec
            assert resolved_spec is not None
            resolved_spec.spec.max_restarts = 0
            first_process.kill()
            await wait_for_state(manager, first.runtime_id, RuntimePhase.FAILED)

            failed = await manager.get(first.runtime_id)
            assert failed is not None
            assert failed.components["agent"].pid is None
            assert failed.components["agent"].port is None
            capacity = await manager.capacity()
            assert capacity.active_runtimes == 0
            assert capacity.available_runtime_slots == 1
            assert capacity.capacity_consistent is True

            replacement_attempts = await asyncio.gather(
                manager.start(
                    "agent-recovery",
                    "runtime-recovery-2",
                    "agent-mock-v1",
                ),
                manager.start(
                    "agent-recovery",
                    "runtime-recovery-3",
                    "agent-mock-v1",
                ),
                return_exceptions=True,
            )
            replacements = [
                result for result in replacement_attempts if not isinstance(result, BaseException)
            ]
            rejected = [
                result for result in replacement_attempts if isinstance(result, BaseException)
            ]
            assert len(replacements) == 1
            assert len(rejected) == 1
            assert isinstance(rejected[0], RuntimeLimitError)
            replacement = replacements[0]
            assert replacement.state == RuntimePhase.RUNNING
            assert replacement.runtime_id != first.runtime_id
            assert replacement.components["agent"].pid is not None
            assert replacement.components["agent"].port is not None

            stopped_first = await manager.stop("agent-recovery", first.runtime_id)
            repeated_first = await manager.stop("agent-recovery", first.runtime_id)
            assert stopped_first.state == repeated_first.state == RuntimePhase.STOPPED

            full = await manager.capacity()
            assert full.active_runtimes == 1
            assert full.available_runtime_slots == 0
            assert full.capacity_consistent is True
        finally:
            await manager.shutdown()

    asyncio.run(exercise())


def test_replacement_runtime_contract_remains_route_unaware(tmp_path) -> None:
    async def exercise() -> None:
        repository = SqliteRuntimeRepository(tmp_path / "mboxmgr.db")
        repository.initialize()
        manager = RuntimeManager(log_dir=tmp_path / "runtimes", repository=repository)
        try:
            replacement = await manager.start(
                "agent-recovery",
                "runtime-recovery-new",
                "agent-mock-v1",
            )
            serialized = replacement.model_dump_json()
            assert "route_id" not in serialized
            assert "binding_epoch" not in serialized
            assert "user-token" not in serialized

            stored = repository.get(replacement.runtime_id)
            assert stored is not None
            forbidden = {"route_id", "binding_epoch", "request_id", "authorization", "cookie"}
            assert forbidden.isdisjoint(field.name for field in fields(stored))

            managed = manager._runtimes[replacement.runtime_id]
            normalized_environment = " ".join(managed.environment).lower()
            for forbidden_value in forbidden:
                assert forbidden_value not in normalized_environment

            capacity = (await manager.capacity()).model_dump_json().lower()
            logs = (
                (
                    await manager.logs(
                        replacement.agent_id,
                        replacement.runtime_id,
                        20,
                        "all",
                    )
                )
                .model_dump_json()
                .lower()
            )
            for forbidden_value in forbidden:
                assert forbidden_value not in capacity
                assert forbidden_value not in logs
        finally:
            await manager.shutdown()
            repository.close()

    asyncio.run(exercise())


def test_failed_runtime_remains_capacity_free_after_manager_restart(tmp_path) -> None:
    async def exercise() -> None:
        database = tmp_path / "mboxmgr.db"
        first_repository = SqliteRuntimeRepository(database)
        first_repository.initialize()
        first_manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            repository=first_repository,
            max_active_runtimes=1,
            max_active_runtimes_per_agent=1,
        )
        try:
            first = await first_manager.start(
                "agent-recovery",
                "runtime-before-manager-restart",
                "agent-mock-v1",
            )
            process = first_manager._runtimes[first.runtime_id].agent_process
            assert process is not None
            resolved_spec = first_manager._runtimes[first.runtime_id].resolved_spec
            assert resolved_spec is not None
            resolved_spec.spec.max_restarts = 0
            process.kill()
            await wait_for_state(first_manager, first.runtime_id, RuntimePhase.FAILED)
        finally:
            await first_manager.shutdown()
            first_repository.close()

        second_repository = SqliteRuntimeRepository(database)
        second_repository.initialize()
        second_manager = RuntimeManager(
            log_dir=tmp_path / "runtimes",
            repository=second_repository,
            max_active_runtimes=1,
            max_active_runtimes_per_agent=1,
        )
        try:
            capacity = await second_manager.capacity()
            assert capacity.active_runtimes == 0
            assert capacity.available_runtime_slots == 1
            assert capacity.capacity_consistent is True

            replacement = await second_manager.start(
                "agent-recovery",
                "runtime-after-manager-restart",
                "agent-mock-v1",
            )
            assert replacement.state == RuntimePhase.RUNNING
            assert (await second_manager.capacity()).capacity_consistent is True
        finally:
            await second_manager.shutdown()
            second_repository.close()

    asyncio.run(exercise())
