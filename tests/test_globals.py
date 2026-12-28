import os

import pytest

from gfw_pixetl.settings.globals import (
    Globals,
    available_cpu_count,
    available_physical_core_count,
    default_gdal_threads_per_tile,
    default_process_worker_count,
)


def test_available_cpu_count_prefers_affinity(monkeypatch):
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: {0, 2, 4})
    assert available_cpu_count() == 3


def test_available_cpu_count_falls_back_to_cpu_count(monkeypatch):
    monkeypatch.delattr(os, "sched_getaffinity", raising=False)
    monkeypatch.setattr(os, "cpu_count", lambda: 6)
    assert available_cpu_count() == 6


def _fake_topology(tmp_path, siblings_by_cpu, filename="core_cpus_list"):
    for cpu, siblings in siblings_by_cpu.items():
        topology = tmp_path / f"cpu{cpu}" / "topology"
        topology.mkdir(parents=True)
        (topology / filename).write_text(siblings + "\n")
    return str(tmp_path)


def test_physical_cores_on_smt_host(tmp_path, monkeypatch):
    # x86 with 2 threads per core: cpuN and cpuN+4 share a core.
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: set(range(8)))
    root = _fake_topology(tmp_path, {n: f"{n % 4},{n % 4 + 4}" for n in range(8)})
    assert available_physical_core_count(root) == 4


def test_physical_cores_without_smt(tmp_path, monkeypatch):
    # Graviton, or x86 with one thread per core: every CPU is its own core.
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: set(range(4)))
    root = _fake_topology(tmp_path, {n: str(n) for n in range(4)})
    assert available_physical_core_count(root) == 4


def test_physical_cores_respect_affinity(tmp_path, monkeypatch):
    # A cpuset granting cpu0-cpu2 of the SMT host above: cpu0 and cpu1 are
    # separate cores, cpu2 a third; their siblings (cpu4-cpu6) are not ours.
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: {0, 1, 2})
    root = _fake_topology(
        tmp_path,
        {n: f"{n % 4},{n % 4 + 4}" for n in range(8)},
        filename="thread_siblings_list",  # older kernels
    )
    assert available_physical_core_count(root) == 3


def test_physical_cores_fall_back_to_logical_count(tmp_path, monkeypatch):
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: {0, 1, 2})
    assert available_physical_core_count(str(tmp_path / "missing")) == 3


def test_default_process_worker_count_is_physical_cores(monkeypatch):
    monkeypatch.setattr(
        "gfw_pixetl.settings.globals.available_physical_core_count", lambda: 48
    )
    assert default_process_worker_count() == 48


def test_process_workers_default_and_env_override(monkeypatch):
    monkeypatch.delenv("PROCESS_WORKERS", raising=False)
    monkeypatch.delenv("ALLOCATED_VCPUS", raising=False)
    assert Globals().process_workers == default_process_worker_count()

    monkeypatch.setenv("PROCESS_WORKERS", "2")
    assert Globals().process_workers == 2


def test_memory_admission_defaults():
    config = Globals()
    assert config.memory_admission_enabled is True
    assert config.memory_admission_high_watermark == 0.80
    assert config.memory_admission_resume_watermark == 0.75
    assert config.memory_admission_reservation_gib == 4.0
    assert config.memory_admission_window_reservation_gib == 4.0
    assert config.raster_stats_reservation_gib == 1.0
    assert config.memory_admission_poll_seconds == 1.0


def test_download_workers_default_and_env_override(monkeypatch):
    monkeypatch.delenv("DOWNLOAD_WORKERS", raising=False)
    assert Globals().download_workers == 32

    monkeypatch.setenv("DOWNLOAD_WORKERS", "12")
    assert Globals().download_workers == 12


def test_upload_workers_default_and_env_override(monkeypatch):
    monkeypatch.delenv("UPLOAD_WORKERS", raising=False)
    assert Globals().upload_workers == 8

    monkeypatch.setenv("UPLOAD_WORKERS", "12")
    assert Globals().upload_workers == 12


def test_cleanup_workers_default_and_env_override(monkeypatch):
    monkeypatch.delenv("CLEANUP_WORKERS", raising=False)
    assert Globals().cleanup_workers == 4

    monkeypatch.setenv("CLEANUP_WORKERS", "3")
    assert Globals().cleanup_workers == 3


@pytest.mark.parametrize(
    "logical,physical,allocated,expected",
    [
        (96, 48, None, 48),  # x86 SMT, whole instance
        (96, 48, 96, 48),  # job allocated the whole instance
        (96, 48, 8, 4),  # small job packed onto an SMT host
        (96, 48, 1, 1),  # never below one worker
        (64, 64, 8, 8),  # Graviton: no SMT
        (8, 4, 32, 4),  # allocation larger than the host
    ],
)
def test_allocated_vcpus_caps_default_workers(
    monkeypatch, logical, physical, allocated, expected
):
    monkeypatch.setattr(
        "gfw_pixetl.settings.globals.available_cpu_count", lambda: logical
    )
    monkeypatch.setattr(
        "gfw_pixetl.settings.globals.available_physical_core_count", lambda: physical
    )
    assert default_process_worker_count(allocated) == expected


def test_allocated_vcpus_env(monkeypatch):
    monkeypatch.setattr("gfw_pixetl.settings.globals.available_cpu_count", lambda: 96)
    monkeypatch.setattr(
        "gfw_pixetl.settings.globals.available_physical_core_count", lambda: 48
    )
    monkeypatch.delenv("PROCESS_WORKERS", raising=False)
    monkeypatch.setenv("ALLOCATED_VCPUS", "4")
    assert Globals().process_workers == 2

    monkeypatch.setenv("PROCESS_WORKERS", "10")  # explicit setting wins
    assert Globals().process_workers == 10


@pytest.mark.parametrize(
    "logical,workers,allocated,expected",
    [
        (96, 48, None, 2),  # x86 SMT, one worker per core: use the siblings
        (64, 64, None, 1),  # Graviton, one worker per core: no oversubscription
        (96, 96, None, 1),  # PROCESS_WORKERS set to every vCPU
        (96, 20, None, 4),  # fewer tiles than cores: more threads, capped
        (96, 40, None, 2),  # 2.4 rounds to 2
        (96, 4, 8, 2),  # small job packed onto a large host: its share only
        (96, 1, 1, 1),  # never below one thread
    ],
)
def test_default_gdal_threads_per_tile(
    monkeypatch, logical, workers, allocated, expected
):
    monkeypatch.setattr(
        "gfw_pixetl.settings.globals.available_cpu_count", lambda: logical
    )
    assert default_gdal_threads_per_tile(workers, allocated) == expected


def test_default_gdal_threads_per_tile_respects_max(monkeypatch):
    monkeypatch.setattr("gfw_pixetl.settings.globals.available_cpu_count", lambda: 96)
    assert default_gdal_threads_per_tile(8, max_threads=6) == 6
    assert default_gdal_threads_per_tile(8, max_threads=2) == 2


def test_raster_tile_gdal_threads_default_and_env_override(monkeypatch):
    monkeypatch.delenv("RASTER_TILE_GDAL_THREADS", raising=False)
    monkeypatch.delenv("RASTER_TILE_GDAL_THREADS_MAX", raising=False)
    config = Globals()
    assert config.raster_tile_gdal_threads is None
    assert config.raster_tile_gdal_threads_max == 4

    monkeypatch.setenv("RASTER_TILE_GDAL_THREADS", "3")
    assert Globals().raster_tile_gdal_threads == 3
