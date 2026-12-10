"""Workspace paths and single-Manager ownership."""

from __future__ import annotations

import os
from pathlib import Path
from types import TracebackType


class WorkspaceLockedError(RuntimeError):
    pass


class Workspace:
    def __init__(self, root: Path) -> None:
        self.root = root.expanduser().resolve()
        self.data_dir = self.root / "data"
        self.runtimes_dir = self.root / "runtimes"
        self.run_dir = self.root / "run"
        self.nginx_dir = self.root / "nginx"
        self.database_path = self.data_dir / "mboxmgr.db"
        self.manager_lock_path = self.run_dir / "manager.lock"
        self._lock_file = None

    def prepare(self) -> None:
        for directory in (
            self.data_dir,
            self.runtimes_dir,
            self.run_dir,
            self.nginx_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)

    def acquire(self) -> None:
        self.prepare()
        lock_file = self.manager_lock_path.open("a+b")
        lock_file.seek(0, os.SEEK_END)
        if lock_file.tell() == 0:
            lock_file.write(b"0")
            lock_file.flush()
        lock_file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            lock_file.close()
            raise WorkspaceLockedError(f"Workspace is already in use: {self.root}") from exc
        self._lock_file = lock_file

    def release(self) -> None:
        if self._lock_file is None:
            return
        self._lock_file.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
        self._lock_file.close()
        self._lock_file = None

    def __enter__(self) -> Workspace:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release()
