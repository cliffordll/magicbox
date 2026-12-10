from __future__ import annotations

import os

import pytest

from mboxmgr.core.resources import ResourceSampler


def write_process_memory(proc_root, pid: int, rss_kib: int, pss_kib: int) -> None:
    process = proc_root / str(pid)
    process.mkdir(parents=True)
    (process / "status").write_text(f"VmRSS:\t{rss_kib} kB\n", encoding="utf-8")
    (process / "smaps_rollup").write_text(f"Pss:\t{pss_kib} kB\n", encoding="utf-8")


def test_cgroup_v2_and_process_resources_are_sampled_with_stable_units(tmp_path) -> None:
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    (cgroup / "cpu.max").write_text("100000 100000\n", encoding="utf-8")
    (cgroup / "cpu.stat").write_text("usage_usec 1000000\n", encoding="utf-8")
    (cgroup / "memory.max").write_text(str(512 * 1024 * 1024), encoding="utf-8")
    (cgroup / "memory.current").write_text(str(128 * 1024 * 1024), encoding="utf-8")
    (cgroup / "memory.events").write_text("low 0\noom 2\noom_kill 1\n", encoding="utf-8")

    proc = tmp_path / "proc"
    write_process_memory(proc, os.getpid(), 100, 80)
    write_process_memory(proc, 123, 200, 150)
    write_process_memory(proc, 456, 300, 250)
    samples = iter((10.0, 12.0))
    sampler = ResourceSampler(
        cgroup_root=cgroup,
        proc_root=proc,
        clock=lambda: next(samples),
    )

    first = sampler.sample([123, 456])
    assert first.allocatable_cpu_millicores == 1000
    assert first.memory_limit_bytes == 512 * 1024 * 1024
    assert first.memory_usage_bytes == 128 * 1024 * 1024
    assert first.manager_memory_bytes == 100 * 1024
    assert first.agent_process_memory_bytes == 500 * 1024
    assert first.agent_process_pss_bytes == 400 * 1024
    assert first.active_processes == 2
    assert first.oom_events == 1
    assert first.cpu_usage_millicores is None

    (cgroup / "cpu.stat").write_text("usage_usec 2000000\n", encoding="utf-8")
    second = sampler.sample([123, 456])
    assert second.cpu_usage_millicores == pytest.approx(500)
    assert second.captured_at.tzinfo is not None


def test_unavailable_resource_files_return_null_instead_of_fabricated_values(tmp_path) -> None:
    sampler = ResourceSampler(cgroup_root=tmp_path / "missing", proc_root=tmp_path / "proc")
    snapshot = sampler.sample([999])
    assert snapshot.memory_limit_bytes is None
    assert snapshot.memory_usage_bytes is None
    assert snapshot.manager_memory_bytes is None
    assert snapshot.agent_process_memory_bytes is None
    assert snapshot.agent_process_pss_bytes is None
    assert snapshot.active_processes == 1
