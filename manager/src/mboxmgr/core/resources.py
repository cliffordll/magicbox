"""Bounded Linux cgroup and process resource sampling."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path


@dataclass(frozen=True)
class ResourceSnapshot:
    captured_at: datetime
    allocatable_cpu_millicores: int | None
    memory_limit_bytes: int | None
    cpu_usage_millicores: float | None
    memory_usage_bytes: int | None
    manager_memory_bytes: int | None
    agent_process_memory_bytes: int | None
    agent_process_pss_bytes: int | None
    active_processes: int
    oom_events: int | None


class ResourceSampler:
    """Samples the current cgroup and known Runtime processes without retaining history."""

    def __init__(
        self,
        *,
        cgroup_root: Path = Path("/sys/fs/cgroup"),
        proc_root: Path = Path("/proc"),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._cgroup_root = cgroup_root
        self._proc_root = proc_root
        self._clock = clock
        self._last_cpu_usage_seconds: float | None = None
        self._last_cpu_sample_at: float | None = None

    def sample(self, agent_pids: Iterable[int]) -> ResourceSnapshot:
        pids = tuple(sorted({pid for pid in agent_pids if pid > 0}))
        cgroup = self._resolve_v2_cgroup()
        cpu_usage_seconds = self._cpu_usage_seconds(cgroup)
        cpu_usage_millicores = self._cpu_rate(cpu_usage_seconds)
        manager_rss, _ = self._process_memory(os.getpid())
        agent_memory = [self._process_memory(pid) for pid in pids]
        return ResourceSnapshot(
            captured_at=datetime.now(UTC),
            allocatable_cpu_millicores=self._cpu_limit(cgroup),
            memory_limit_bytes=self._memory_limit(cgroup),
            cpu_usage_millicores=cpu_usage_millicores,
            memory_usage_bytes=self._read_int(cgroup / "memory.current") if cgroup else None,
            manager_memory_bytes=manager_rss,
            agent_process_memory_bytes=self._sum_samples([rss for rss, _ in agent_memory], pids),
            agent_process_pss_bytes=self._sum_samples([pss for _, pss in agent_memory], pids),
            active_processes=len(pids),
            oom_events=self._memory_event(cgroup, "oom_kill"),
        )

    def _resolve_v2_cgroup(self) -> Path | None:
        root = self._cgroup_root
        if (root / "cpu.max").is_file():
            return root
        membership = self._read_text(self._proc_root / "self" / "cgroup")
        if membership is None:
            return None
        for line in membership.splitlines():
            hierarchy, _, relative = line.partition("::")
            if hierarchy != "0" or not relative:
                continue
            candidate = root / relative.lstrip("/")
            if (candidate / "cpu.max").is_file():
                return candidate
        return None

    def _cpu_limit(self, cgroup: Path | None) -> int | None:
        value = self._read_text(cgroup / "cpu.max") if cgroup else None
        if value:
            quota, separator, period = value.partition(" ")
            if separator and quota != "max":
                try:
                    period_value = int(period)
                    if period_value > 0:
                        return max(1, round(int(quota) / period_value * 1000))
                except ValueError:
                    pass
        try:
            affinity = os.sched_getaffinity(0)
        except (AttributeError, OSError):
            count = os.cpu_count()
        else:
            count = len(affinity)
        return count * 1000 if count else None

    def _memory_limit(self, cgroup: Path | None) -> int | None:
        value = self._read_text(cgroup / "memory.max") if cgroup else None
        if value is None or value == "max":
            return None
        try:
            return max(0, int(value))
        except ValueError:
            return None

    def _cpu_usage_seconds(self, cgroup: Path | None) -> float | None:
        value = self._read_text(cgroup / "cpu.stat") if cgroup else None
        if value is None:
            return None
        for line in value.splitlines():
            name, separator, raw = line.partition(" ")
            if name == "usage_usec" and separator:
                try:
                    return int(raw) / 1_000_000
                except ValueError:
                    return None
        return None

    def _memory_event(self, cgroup: Path | None, event: str) -> int | None:
        value = self._read_text(cgroup / "memory.events") if cgroup else None
        if value is None:
            return None
        for line in value.splitlines():
            name, separator, raw = line.partition(" ")
            if name == event and separator:
                try:
                    return int(raw)
                except ValueError:
                    return None
        return None

    def _cpu_rate(self, usage_seconds: float | None) -> float | None:
        now = self._clock()
        previous_usage = self._last_cpu_usage_seconds
        previous_at = self._last_cpu_sample_at
        self._last_cpu_usage_seconds = usage_seconds
        self._last_cpu_sample_at = now
        if usage_seconds is None or previous_usage is None or previous_at is None:
            return None
        elapsed = now - previous_at
        if elapsed <= 0 or usage_seconds < previous_usage:
            return None
        return max(0.0, (usage_seconds - previous_usage) / elapsed * 1000)

    def _process_memory(self, pid: int) -> tuple[int | None, int | None]:
        status = self._read_text(self._proc_root / str(pid) / "status")
        rollup = self._read_text(self._proc_root / str(pid) / "smaps_rollup")
        return self._kilobytes_field(status, "VmRSS"), self._kilobytes_field(rollup, "Pss")

    @staticmethod
    def _kilobytes_field(content: str | None, field: str) -> int | None:
        if content is None:
            return None
        prefix = f"{field}:"
        for line in content.splitlines():
            if not line.startswith(prefix):
                continue
            parts = line[len(prefix) :].split()
            if not parts:
                return None
            try:
                return int(parts[0]) * 1024
            except ValueError:
                return None
        return None

    @staticmethod
    def _sum_samples(values: list[int | None], pids: tuple[int, ...]) -> int | None:
        if not pids:
            return 0
        available = [value for value in values if value is not None]
        return sum(available) if available else None

    @staticmethod
    def _read_text(path: Path) -> str | None:
        try:
            return path.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError):
            return None

    @classmethod
    def _read_int(cls, path: Path) -> int | None:
        value = cls._read_text(path)
        try:
            return int(value) if value is not None else None
        except ValueError:
            return None
