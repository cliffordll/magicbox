import asyncio
import json
import os
import sys
from pathlib import Path

import pytest

from mboxmgr.runtimes.logs import RuntimeLogCapture
from mboxmgr.runtimes.manager import RuntimeConflictError, RuntimeManager


class FailingRepository:
    def list(self):
        return []

    def create(self, runtime) -> None:
        raise OSError("database unavailable")


def test_log_capture_rotates_and_reads_tail(tmp_path) -> None:
    async def exercise() -> tuple[str, str]:
        capture = RuntimeLogCapture(tmp_path, 1024)
        reader = asyncio.StreamReader()
        task = asyncio.create_task(capture._pump(reader, capture.stdout_path))
        reader.feed_data(("old-line\n" * 80).encode())
        await asyncio.sleep(0)
        reader.feed_data(("new-line\n" * 80).encode())
        reader.feed_eof()
        await task
        return await capture.read_tail("stdout", 3), str(capture.stdout_path)

    tail, path = asyncio.run(exercise())
    assert tail == "new-line\nnew-line\nnew-line"
    assert tmp_path.joinpath("stdout.log.1").stat().st_size <= 1024
    assert tmp_path.joinpath("stdout.log").stat().st_size <= 1024
    assert path.endswith("stdout.log")


def test_start_failure_includes_stderr_summary(tmp_path) -> None:
    launch_spec = tmp_path / "launch.json"
    launch_spec.write_text(
        json.dumps(
            {
                "specs": {
                    "broken-v1": {
                        "command": [
                            sys.executable,
                            "-c",
                            "import sys; print('agent-boom', file=sys.stderr); sys.exit(2)",
                        ]
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    manager = RuntimeManager(log_dir=tmp_path, runtime_specs=launch_spec)

    with pytest.raises(RuntimeConflictError, match="agent-boom"):
        asyncio.run(manager.start("broken-agent", "runtime-broken", "broken-v1"))


def test_persistence_failure_terminates_new_agent(tmp_path) -> None:
    manager = RuntimeManager(log_dir=tmp_path, repository=FailingRepository())

    with pytest.raises(RuntimeConflictError, match="Agent was terminated"):
        asyncio.run(manager.start("agent-unpersisted", "runtime-unpersisted", "agent-mock-v1"))

    assert asyncio.run(manager.count()) == 0


def test_log_pruning_keeps_runtime_homes_and_prunes_only_expired_logs(tmp_path) -> None:
    for runtime_id in ("old", "recent", "protected"):
        runtime_directory = tmp_path / runtime_id
        logs_directory = runtime_directory / "logs"
        logs_directory.mkdir(parents=True)
        for stream in ("stdout", "stderr"):
            (logs_directory / f"{stream}.log").write_text(runtime_id, encoding="utf-8")
        (runtime_directory / "data").mkdir()
        (runtime_directory / "data" / "session.txt").write_text(runtime_id, encoding="utf-8")
    os.utime(tmp_path / "old", (1, 1))
    os.utime(tmp_path / "recent", (2, 2))

    RuntimeLogCapture.prune(tmp_path, {"protected"}, retention=1)

    assert (tmp_path / "old").is_dir()
    assert (tmp_path / "old" / "logs").is_dir()
    assert not (tmp_path / "old" / "logs" / "stdout.log").exists()
    assert (tmp_path / "old" / "data" / "session.txt").read_text(encoding="utf-8") == "old"
    assert (tmp_path / "recent" / "logs" / "stdout.log").exists()
    assert (tmp_path / "protected" / "logs" / "stdout.log").exists()


def test_log_pruning_skips_files_locked_by_another_manager(tmp_path, monkeypatch) -> None:
    locked_directory = tmp_path / "locked" / "logs"
    locked_directory.mkdir(parents=True)
    locked = locked_directory / "stdout.log"
    locked.write_text("still running", encoding="utf-8")
    original_unlink = Path.unlink

    def unlink(path: Path, missing_ok: bool = False) -> None:
        if path == locked:
            raise PermissionError("file is in use")
        original_unlink(path, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", unlink)

    RuntimeLogCapture.prune(tmp_path, set(), retention=0)

    assert locked.exists()


def test_agent_id_cannot_escape_log_directory(tmp_path) -> None:
    async def exercise() -> str:
        manager = RuntimeManager(log_dir=tmp_path)
        runtime = await manager.start("../../escape", "runtime-safe", "agent-mock-v1")
        await manager.stop("../../escape", runtime.runtime_id)
        return runtime.runtime_id

    runtime_id = asyncio.run(exercise())
    paths = list(tmp_path.joinpath(runtime_id).iterdir())
    assert {path.name for path in paths} == {"config", "data", "logs", "run", "temp"}
    assert all(path.parent == tmp_path / runtime_id for path in paths)
    assert not tmp_path.parent.joinpath("escape").exists()
