"""Per-Runtime private directory layout."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class RuntimeHome:
    root: Path
    config_dir: Path
    data_dir: Path
    logs_dir: Path
    run_dir: Path
    temp_dir: Path

    @classmethod
    def from_root(cls, root: Path) -> RuntimeHome:
        return cls(
            root=root,
            config_dir=root / "config",
            data_dir=root / "data",
            logs_dir=root / "logs",
            run_dir=root / "run",
            temp_dir=root / "temp",
        )

    @classmethod
    def create(cls, runtimes_dir: Path, runtime_id: str) -> RuntimeHome:
        root = (runtimes_dir / runtime_id).resolve()
        home = cls.from_root(root)
        for directory in (
            home.root,
            home.config_dir,
            home.data_dir,
            home.logs_dir,
            home.run_dir,
            home.temp_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        return home

    def remove(self, runtimes_dir: Path) -> None:
        root = self._validated_root(runtimes_dir)
        if root.exists():
            shutil.rmtree(root)

    def recreate(self, runtimes_dir: Path, runtime_id: str) -> RuntimeHome:
        self.remove(runtimes_dir)
        return self.create(runtimes_dir, runtime_id)

    def move_aside(self, runtimes_dir: Path, token: str) -> Path:
        root = self._validated_root(runtimes_dir)
        staged = root.parent / f".{root.name}.{token}.pending"
        if staged.exists() or staged.is_symlink():
            raise ValueError("Runtime Home staging path already exists")
        root.replace(staged)
        return staged

    def restore(self, runtimes_dir: Path, staged: Path) -> None:
        root = self._validated_root(runtimes_dir)
        self._validate_staged(runtimes_dir, staged)
        if root.exists() or root.is_symlink():
            raise ValueError("Runtime Home restore target already exists")
        staged.replace(root)

    @staticmethod
    def discard_staged(runtimes_dir: Path, staged: Path) -> None:
        RuntimeHome._validate_staged(runtimes_dir, staged)
        if staged.exists():
            shutil.rmtree(staged)

    @staticmethod
    def _validate_staged(runtimes_dir: Path, staged: Path) -> None:
        base = runtimes_dir.resolve()
        if staged.is_symlink():
            raise ValueError("Runtime Home staging path cannot be a symbolic link")
        resolved = staged.resolve()
        if resolved.parent != base or not resolved.name.startswith("."):
            raise ValueError("Runtime Home staging path must be a direct hidden child")

    def _validated_root(self, runtimes_dir: Path) -> Path:
        base = runtimes_dir.resolve()
        if self.root.is_symlink():
            raise ValueError("Runtime Home cannot be a symbolic link")
        root = self.root.resolve()
        if root.parent != base:
            raise ValueError("Runtime Home must be a direct child of the Runtime directory")
        return root
