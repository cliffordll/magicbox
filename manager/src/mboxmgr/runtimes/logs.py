import asyncio
from pathlib import Path


class RuntimeLogCapture:
    """Capture bounded stdout and stderr files for one Runtime process."""

    def __init__(self, directory: Path, max_bytes: int, *, create: bool = True) -> None:
        self.directory = directory
        if create:
            self.directory.mkdir(parents=True, exist_ok=True)
        self.stdout_path = self.directory / "stdout.log"
        self.stderr_path = self.directory / "stderr.log"
        self._max_bytes = max_bytes
        self._tasks: tuple[asyncio.Task[None], ...] = ()

    def attach(self, process: asyncio.subprocess.Process) -> None:
        if process.stdout is None or process.stderr is None:
            raise RuntimeError("Agent process output pipes are unavailable")
        self._tasks = (
            asyncio.create_task(self._pump(process.stdout, self.stdout_path)),
            asyncio.create_task(self._pump(process.stderr, self.stderr_path)),
        )

    async def wait_closed(self, timeout: float = 3) -> None:
        if self._tasks:
            # Descendants can inherit output handles after the Runtime leader exits.
            # Never leave lifecycle operations waiting indefinitely for their EOF.
            await asyncio.wait_for(
                asyncio.gather(*self._tasks, return_exceptions=True), timeout=timeout
            )

    async def read_tail(self, stream: str, lines: int) -> str:
        path = self.stdout_path if stream == "stdout" else self.stderr_path
        return await asyncio.to_thread(self._read_tail_sync, path, lines)

    async def stderr_summary(self, lines: int = 10, max_characters: int = 1200) -> str:
        content = (await self.read_tail("stderr", lines)).strip()
        return content[-max_characters:]

    @classmethod
    def prune(cls, directory: Path, protected_runtime_ids: set[str], retention: int) -> None:
        generations: dict[str, float] = {}
        for runtime_directory in directory.iterdir():
            if not runtime_directory.is_dir():
                continue
            runtime_id = runtime_directory.name
            if runtime_id not in protected_runtime_ids:
                try:
                    generations[runtime_id] = runtime_directory.stat().st_mtime
                except OSError:
                    # Another Manager may rotate or remove the file concurrently.
                    continue
        expired = sorted(generations, key=generations.get, reverse=True)[retention:]
        for runtime_id in expired:
            runtime_directory = directory / runtime_id
            logs_directory = runtime_directory / "logs"
            for filename in ("stdout.log", "stdout.log.1", "stderr.log", "stderr.log.1"):
                try:
                    (logs_directory / filename).unlink(missing_ok=True)
                except PermissionError:
                    # Windows locks files that another Manager process is still writing.
                    # Leave the file for a later pruning pass instead of failing startup.
                    continue

    async def _pump(self, reader: asyncio.StreamReader, path: Path) -> None:
        file = path.open("ab")
        size = path.stat().st_size
        try:
            while chunk := await reader.read(8192):
                if size and size + len(chunk) > self._max_bytes:
                    file.close()
                    rotated = self._rotated(path)
                    rotated.unlink(missing_ok=True)
                    path.replace(rotated)
                    file = path.open("wb")
                    size = 0
                if len(chunk) > self._max_bytes:
                    chunk = chunk[-self._max_bytes :]
                file.write(chunk)
                file.flush()
                size += len(chunk)
        finally:
            file.close()

    @classmethod
    def _read_tail_sync(cls, path: Path, lines: int) -> str:
        parts: list[str] = []
        rotated = cls._rotated(path)
        for candidate in (rotated, path):
            if candidate.is_file():
                parts.append(candidate.read_text(encoding="utf-8", errors="replace"))
        entries = "\n".join(parts).splitlines()
        return "\n".join(entries[-lines:])

    @staticmethod
    def _rotated(path: Path) -> Path:
        return path.with_name(f"{path.name}.1")
