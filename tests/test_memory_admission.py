import os
import threading
import time

from gfw_pixetl.memory_admission import (
    GIB,
    MemoryAdmissionController,
    WindowReservation,
)


def _write(path, value):
    tmp = path.with_name(f".{path.name}.{threading.get_ident()}.tmp")
    tmp.write_text(str(value))
    tmp.replace(path)


def _controller(tmp_path, monkeypatch, *, current_gib=60, limit_gib=100):
    # These tests exercise admission state, synchronization, and hysteresis,
    # not publication of the diagnostic status file.
    monkeypatch.setattr(
        MemoryAdmissionController,
        "_write_status_locked",
        lambda self: None,
    )

    _write(tmp_path / "memory.current", current_gib * GIB)
    _write(tmp_path / "memory.max", limit_gib * GIB)

    controller = MemoryAdmissionController()
    controller.configure(
        enabled=True,
        cgroup_root=str(tmp_path),
        reservation_bytes=8 * GIB,
        window_reservation_bytes=8 * GIB,
        poll_seconds=0.01,
    )
    return controller


def test_tile_reservation_is_released_after_startup_commit(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch)

    controller.acquire_tile("00N_000E")
    assert controller._reserved_bytes.value == 8 * GIB

    # Reservation only protects startup; the first completed transform window
    # commits it once memory.current reflects the real working set.
    controller.commit_tile_reservation()
    assert controller._reserved_bytes.value == 0

    # release_tile remains idempotent for cleanup/error paths.
    controller.release_tile()
    assert controller._reserved_bytes.value == 0


def test_tile_slot_cleans_up_uncommitted_reservation(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch)

    with controller.tile_slot("00N_000E"):
        assert controller._reserved_bytes.value == 8 * GIB
        controller.commit_tile_reservation()
        assert controller._reserved_bytes.value == 0

    assert controller._reserved_bytes.value == 0


def test_tile_admission_waits_for_resume_watermark(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch, current_gib=75)
    # Another tile is in flight, so waiting can make progress (with no tile in
    # flight the progress guarantee would admit immediately).
    controller._active_tiles.value = 1
    admitted = threading.Event()

    def acquire():
        controller.acquire_tile("00N_000E")
        admitted.set()

    thread = threading.Thread(target=acquire)
    thread.start()

    try:
        time.sleep(0.05)

        assert not admitted.is_set()
        assert controller._throttled.value == 1
        assert controller._waiting.value == 1

        # Exactly 75% remains throttled; resume requires falling below it.
        _write(tmp_path / "memory.current", 75 * GIB)
        time.sleep(0.05)
        assert not admitted.is_set()

        _write(tmp_path / "memory.current", 74 * GIB)
        thread.join(timeout=1)

        assert admitted.is_set()
        assert controller._throttled.value == 0
        assert controller._waiting.value == 0
        controller.release_tile()
    finally:
        # Never leave a polling thread alive after pytest removes tmp_path.
        _write(tmp_path / "memory.current", 0)
        thread.join(timeout=1)


def test_stats_reservations_are_atomic_and_count_toward_headroom(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch, current_gib=60)

    # 60 GiB current + one 12 GiB stats reservation (the default) fits
    # below the 80 GiB high-water mark. A second concurrent scan does not.
    assert controller.try_acquire_stats("tile-a")
    assert controller._reserved_bytes.value == 12 * GIB
    assert not controller.try_acquire_stats("tile-b")

    controller.release_stats()
    assert controller._reserved_bytes.value == 0


def test_stats_slot_tracks_active_and_waiting(tmp_path, monkeypatch):
    # current_gib=60 (the _controller() default) plus one default 12GiB
    # stats reservation fits under the 80GiB high-water mark; a second
    # concurrent reservation would not (60 + 12 + 12 = 84 >= 80) -- real
    # memory headroom is what blocks the second scan here, not a fixed
    # concurrent-scan count.
    controller = _controller(tmp_path, monkeypatch)
    first_entered = threading.Event()
    release_first = threading.Event()
    second_entered = threading.Event()

    def first():
        with controller.stats_slot("first"):
            first_entered.set()
            release_first.wait(timeout=1)

    def second():
        with controller.stats_slot("second"):
            second_entered.set()

    first_thread = threading.Thread(target=first)
    second_thread = threading.Thread(target=second)
    first_thread.start()

    try:
        assert first_entered.wait(timeout=1)
        second_thread.start()
        time.sleep(0.05)

        assert controller._stats_active.value == 1
        assert controller._stats_waiting.value == 1
        assert not second_entered.is_set()

        release_first.set()
        first_thread.join(timeout=1)
        second_thread.join(timeout=1)

        assert second_entered.is_set()
        assert controller._stats_active.value == 0
        assert controller._stats_waiting.value == 0
    finally:
        # Never strand either thread if an assertion fails.
        release_first.set()
        _write(tmp_path / "memory.current", 0)
        first_thread.join(timeout=1)
        if second_thread.ident is not None:
            second_thread.join(timeout=1)


def test_window_reservations_are_atomic_and_count_toward_headroom(
    tmp_path, monkeypatch
):
    controller = _controller(tmp_path, monkeypatch, current_gib=60)

    # 60 GiB current + 8 GiB startup reservation + one 8 GiB window fits
    # below the 80 GiB high-water mark. A second window does not.
    controller.acquire_tile("startup")
    assert controller.try_acquire_window("tile-a", 0)
    assert controller._reserved_bytes.value == 16 * GIB
    assert not controller.try_acquire_window("tile-b", 0)

    controller.release_window()
    assert controller._reserved_bytes.value == 8 * GIB
    controller.release_tile()
    assert controller._reserved_bytes.value == 0


def test_window_reservation_released_makes_capacity_available(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch, current_gib=65)

    assert controller.try_acquire_window("tile-a", 0)
    assert not controller.try_acquire_window("tile-b", 0)

    controller.release_window()
    assert controller.try_acquire_window("tile-b", 0)
    controller.release_window()


def test_tile_admitted_when_nothing_else_is_in_flight(tmp_path, monkeypatch):
    # A reservation larger than the headroom must not wait forever when no
    # other tile could ever free memory: 75 + 8 >= 80.
    controller = _controller(tmp_path, monkeypatch, current_gib=75)

    with controller.tile_slot("only-tile"):
        assert controller._active_tiles.value == 1
        assert controller._reserved_bytes.value == 8 * GIB

    assert controller._active_tiles.value == 0
    assert controller._reserved_bytes.value == 0


def test_window_and_stats_admitted_when_nothing_is_reserved(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch, current_gib=79)

    # Nothing reserved anywhere: waiting cannot free memory, so admit.
    assert controller.try_acquire_window("tile-a", 3, 4 * GIB)
    # Now something is reserved; the next one must wait for it.
    assert not controller.try_acquire_window("tile-b", 0, 4 * GIB)
    assert not controller.try_acquire_stats("tile-c", 4 * GIB)

    controller.release_window(4 * GIB)
    assert controller.try_acquire_stats("tile-c", 4 * GIB)
    controller.release_stats(4 * GIB)


def test_zero_byte_window_needs_no_headroom(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch, current_gib=60)
    controller.acquire_tile("startup")
    controller._reserved_bytes.value = 30 * GIB  # far over the high watermark

    assert controller.try_acquire_window("startup", 0, 0)
    assert controller._reserved_bytes.value == 30 * GIB


def test_startup_reservation_covers_first_window(tmp_path, monkeypatch):
    # The hold-and-wait this guards against: tiles fill the headroom with
    # startup reservations, then each asks for a full window on top of its own.
    controller = _controller(tmp_path, monkeypatch, current_gib=60, limit_gib=100)
    controller.acquire_tile("t0")  # 60 + 8 < 80
    controller._local_reservation_held = False
    controller.acquire_tile("t1")  # 60 + 16 < 80 (another worker process)

    held = controller.held_startup_reservation_bytes()
    assert held == 8 * GIB
    # A full 8 GiB window would not fit (60 + 16 + 8 >= 80); the excess does.
    assert not controller.try_acquire_window("t1", 0, 8 * GIB)
    assert controller.try_acquire_window("t1", 0, max(0, 8 * GIB - held))


def test_inactive_page_cache_does_not_count(tmp_path, monkeypatch):
    # 85 GiB in use, but 30 GiB of it is inactive file cache the kernel will
    # reclaim on demand: the 55 GiB working set leaves room for a tile.
    controller = _controller(tmp_path, monkeypatch, current_gib=85)
    controller._active_tiles.value = 1  # not the progress-guarantee path
    (tmp_path / "memory.stat").write_text(
        f"anon {50 * GIB}\nfile {35 * GIB}\ninactive_file {30 * GIB}\n"
    )

    assert controller._memory() == (55 * GIB, 100 * GIB)
    controller.acquire_tile("00N_000E")
    assert controller._reserved_bytes.value == 8 * GIB


def test_cgroup_v1_memory_is_read(tmp_path):
    from gfw_pixetl.telemetry import read_cgroup_memory

    v1 = tmp_path / "memory"
    v1.mkdir()
    (v1 / "memory.usage_in_bytes").write_text(str(40 * GIB))
    (v1 / "memory.limit_in_bytes").write_text(str(64 * GIB))
    (v1 / "memory.stat").write_text(
        f"cache {9 * GIB}\ntotal_rss {30 * GIB}\ntotal_cache {10 * GIB}\n"
        f"total_inactive_file {6 * GIB}\n"
    )

    memory = read_cgroup_memory(str(tmp_path))
    assert memory["usage_bytes"] == 40 * GIB
    assert memory["limit_bytes"] == 64 * GIB
    assert memory["working_set_bytes"] == 34 * GIB
    assert memory["anon_bytes"] == 30 * GIB
    assert memory["file_bytes"] == 10 * GIB

    # v1 reports "unlimited" as a huge number.
    (v1 / "memory.limit_in_bytes").write_text("9223372036854771712")
    assert read_cgroup_memory(str(tmp_path))["limit_bytes"] is None


def test_unavailable_cgroup_admits_and_warns_once(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(
        MemoryAdmissionController, "_write_status_locked", lambda self: None
    )
    controller = MemoryAdmissionController()
    controller.configure(enabled=True, cgroup_root=str(tmp_path / "missing"))

    with caplog.at_level("WARNING"):
        controller.acquire_tile("a")
        assert controller.try_acquire_window("a", 0, GIB)
        assert controller.try_acquire_stats("a", GIB)

    assert sum("Memory admission unavailable" in r.message for r in caplog.records) == 1


def test_status_path_is_unique_per_run_and_shared_with_children(monkeypatch, tmp_path):
    from gfw_pixetl import memory_admission

    monkeypatch.setattr(memory_admission.tempfile, "gettempdir", lambda: str(tmp_path))

    # A Batch job: named after the job, published for child processes.
    monkeypatch.delenv(memory_admission.STATUS_PATH_ENV, raising=False)
    monkeypatch.setenv("AWS_BATCH_JOB_ID", "1234-abcd:7")
    path = memory_admission._status_path()
    assert path == str(tmp_path / "pixetl-memory-admission-1234-abcd:7.json")
    assert os.environ[memory_admission.STATUS_PATH_ENV] == path
    # A child process inherits the published path.
    monkeypatch.setenv("AWS_BATCH_JOB_ID", "something-else")
    assert memory_admission._status_path() == path

    # Outside Batch: a random name, different for each run.
    monkeypatch.delenv("AWS_BATCH_JOB_ID")
    monkeypatch.delenv(memory_admission.STATUS_PATH_ENV)
    first = memory_admission._status_path()
    monkeypatch.delenv(memory_admission.STATUS_PATH_ENV)
    assert memory_admission._status_path() != first


def test_remove_status_file(tmp_path):
    from gfw_pixetl.memory_admission import remove_status_file

    status = tmp_path / "status.json"
    status.write_text("{}")
    remove_status_file(str(status))
    assert not status.exists()
    remove_status_file(str(status))  # already gone: no error


def test_active_tile_count_is_none_when_disabled_and_counts_slots_when_enabled(
    tmp_path, monkeypatch
):
    assert MemoryAdmissionController().active_tile_count() is None

    controller = _controller(tmp_path, monkeypatch, current_gib=1)
    assert controller.active_tile_count() == 0
    with controller.tile_slot("a"):
        with controller.tile_slot("b"):
            assert controller.active_tile_count() == 2
    assert controller.active_tile_count() == 0


def test_window_reservation_shrinks_and_never_over_releases(tmp_path, monkeypatch):
    controller = _controller(tmp_path, monkeypatch, current_gib=1)
    controller.acquire_window("a", 0, 3 * GIB)
    controller.acquire_window("b", 0, 2 * GIB)
    reservation = WindowReservation(controller, 3 * GIB)

    reservation.shrink(GIB)
    assert controller._reserved_bytes.value == 4 * GIB
    reservation.shrink(10 * GIB)  # clamped to what "a" still holds
    assert controller._reserved_bytes.value == 2 * GIB
    reservation.release()  # nothing left: no-op
    assert controller._reserved_bytes.value == 2 * GIB
