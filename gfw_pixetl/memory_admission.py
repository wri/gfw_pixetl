"""Cgroup-aware admission control for memory-intensive per-tile work.

The controller limits new tile, window, and statistics work when the
cgroup's working set (usage minus inactive page cache) plus outstanding
reservations approaches the configured high watermark. Work resumes below
The controller limits new tile, window, and statistics work when the
cgroup's working set (usage minus inactive page cache) plus outstanding
reservations approaches the configured high watermark. Work resumes below
a lower watermark to avoid oscillation. Originally built for the raster
transform stage's windowed reads, it is generic enough for any stage whose
per-tile memory footprint can spike -- the vector rasterize stage (a single
gdal_rasterize subprocess call per tile) uses the same
acquire_tile/tile_slot gate without the window-level calls, which are
raster-specific.

Workers use the ``spawn`` start method, so shared multiprocessing
primitives are passed explicitly via :class:`AdmissionSharedState` and
rebound to the worker-local ``MEMORY_ADMISSION`` singleton before gated
work begins.
"""

import dataclasses
import json
import multiprocessing as mp
import os
import tempfile
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional

from gfw_pixetl import get_module_logger
from gfw_pixetl.telemetry import CGROUP_ROOT, read_cgroup_memory

LOGGER = get_module_logger(__name__)

STATUS_PATH_ENV = "PIXETL_ADMISSION_STATUS_PATH"
GIB = 1024**3


def _status_path() -> str:
    """Return this run's admission status file, choosing one if needed.

    The first process to import this module (pixetl's main process)
    picks a path unique to the run and publishes it in the environment,
    so the spawned workers and the telemetry subprocess it starts later
    use the same file. A fixed name would be shared by every pixetl job
    that sees the same /tmp: on Batch the Data API mounts the host's
    /tmp into each container, so jobs packed onto one instance would
    overwrite each other's status. PIDs cannot tell them apart either,
    as each container has its own PID namespace.
    """
    path = os.environ.get(STATUS_PATH_ENV)
    if not path:
        token = os.environ.get("AWS_BATCH_JOB_ID") or uuid.uuid4().hex
        token = token.replace(os.sep, "_")
        path = os.path.join(
            tempfile.gettempdir(), f"pixetl-memory-admission-{token}.json"
        )
        os.environ[STATUS_PATH_ENV] = path
    return path


STATUS_PATH = _status_path()

# Keep shared primitives compatible with the worker start method.
_MP_CONTEXT = mp.get_context("spawn")


@dataclasses.dataclass
class AdmissionSharedState:
    """Shared controller state passed explicitly to spawned workers."""

    lock: Any
    reserved_bytes: Any
    waiting: Any
    throttled: Any
    stats_active: Any
    stats_waiting: Any
    active_tiles: Any
    enabled: bool
    cgroup_root: str
    high_watermark: float
    resume_watermark: float
    reservation_bytes: int
    window_reservation_bytes: int
    stats_reservation_bytes: int
    poll_seconds: float


class MemoryAdmissionController:
    """Coordinate per-tile work admission using cgroup memory pressure."""

    def __init__(self) -> None:
        # Workers receive these primitives explicitly via AdmissionSharedState.
        self._lock = _MP_CONTEXT.RLock()
        self._reserved_bytes = _MP_CONTEXT.Value("q", 0, lock=False)
        self._waiting = _MP_CONTEXT.Value("i", 0, lock=False)
        self._throttled = _MP_CONTEXT.Value("b", 0, lock=False)
        self._stats_active = _MP_CONTEXT.Value("i", 0, lock=False)
        self._stats_waiting = _MP_CONTEXT.Value("i", 0, lock=False)
        # Tiles inside tile_slot() in any process (admitted, not yet finished).
        self._active_tiles = _MP_CONTEXT.Value("i", 0, lock=False)

        # Per-process state. Each transform worker handles one tile at a time.
        self._local_reservation_held = False
        self._unavailable_warned = False

        self.enabled = False
        self.cgroup_root = CGROUP_ROOT
        self.high_watermark = 0.80
        self.resume_watermark = 0.75
        self.reservation_bytes = 4 * GIB
        self.window_reservation_bytes = 4 * GIB
        self.stats_reservation_bytes = 12 * GIB
        self.poll_seconds = 1.0

    def configure(
        self,
        *,
        enabled: bool,
        cgroup_root: str = CGROUP_ROOT,
        high_watermark: float = 0.80,
        resume_watermark: float = 0.75,
        reservation_bytes: int = 4 * GIB,
        window_reservation_bytes: int = 4 * GIB,
        stats_reservation_bytes: int = 12 * GIB,
        poll_seconds: float = 1.0,
    ) -> None:
        if not 0 < resume_watermark < high_watermark < 1:
            raise ValueError("memory admission requires 0 < resume < high < 1")
        if reservation_bytes < 0:
            raise ValueError("reservation_bytes must not be negative")
        if window_reservation_bytes < 0:
            raise ValueError("window_reservation_bytes must not be negative")
        if stats_reservation_bytes < 0:
            raise ValueError("stats_reservation_bytes must not be negative")
        if poll_seconds <= 0:
            raise ValueError("poll_seconds must be positive")

        with self._lock:
            self.enabled = enabled
            self.cgroup_root = cgroup_root
            self.high_watermark = high_watermark
            self.resume_watermark = resume_watermark
            self.reservation_bytes = reservation_bytes
            self.window_reservation_bytes = window_reservation_bytes
            self.stats_reservation_bytes = stats_reservation_bytes
            self.poll_seconds = poll_seconds
            self._reserved_bytes.value = 0
            self._waiting.value = 0
            self._throttled.value = 0
            self._stats_active.value = 0
            self._stats_waiting.value = 0
            self._active_tiles.value = 0
            self._local_reservation_held = False
            self._write_status_locked()

        if enabled:
            LOGGER.info(
                "Memory admission enabled: high=%.0f%% resume=%.0f%% "
                "reservation=%.1fGiB window_reservation_default=%.1fGiB "
                "stats_reservation_default=%.1fGiB",
                high_watermark * 100,
                resume_watermark * 100,
                reservation_bytes / GIB,
                # Default reservation for callers that do not provide a
                # per-window estimate. RasterSrcTile normally supplies one.
                window_reservation_bytes / GIB,
                # Statistics scans use this fixed reservation.
                stats_reservation_bytes / GIB,
            )

    def snapshot_shared_state(self) -> AdmissionSharedState:
        """Return the configured state that spawned workers must share."""
        with self._lock:
            return AdmissionSharedState(
                lock=self._lock,
                reserved_bytes=self._reserved_bytes,
                waiting=self._waiting,
                throttled=self._throttled,
                stats_active=self._stats_active,
                stats_waiting=self._stats_waiting,
                active_tiles=self._active_tiles,
                enabled=self.enabled,
                cgroup_root=self.cgroup_root,
                high_watermark=self.high_watermark,
                resume_watermark=self.resume_watermark,
                reservation_bytes=self.reservation_bytes,
                window_reservation_bytes=self.window_reservation_bytes,
                stats_reservation_bytes=self.stats_reservation_bytes,
                poll_seconds=self.poll_seconds,
            )

    def bind_shared_state(self, state: AdmissionSharedState) -> None:
        """Bind this worker-local controller to parent-owned shared state."""
        self._lock = state.lock
        self._reserved_bytes = state.reserved_bytes
        self._waiting = state.waiting
        self._throttled = state.throttled
        self._stats_active = state.stats_active
        self._stats_waiting = state.stats_waiting
        self._active_tiles = state.active_tiles
        self.enabled = state.enabled
        self.cgroup_root = state.cgroup_root
        self.high_watermark = state.high_watermark
        self.resume_watermark = state.resume_watermark
        self.reservation_bytes = state.reservation_bytes
        self.window_reservation_bytes = state.window_reservation_bytes
        self.stats_reservation_bytes = state.stats_reservation_bytes
        self.poll_seconds = state.poll_seconds
        # This is per-process bookkeeping (whether *this* process is
        # currently holding a startup reservation) and must never be copied
        # from another process's snapshot.
        self._local_reservation_held = False
        if self.enabled:
            LOGGER.info(
                "Memory admission shared state bound in worker pid %d: "
                "high=%.0f%% resume=%.0f%% reservation=%.1fGiB "
                "window_reservation=%.1fGiB stats_reservation=%.1fGiB",
                os.getpid(),
                self.high_watermark * 100,
                self.resume_watermark * 100,
                self.reservation_bytes / GIB,
                self.window_reservation_bytes / GIB,
                self.stats_reservation_bytes / GIB,
            )

    def _memory(self) -> tuple[Optional[int], Optional[int]]:
        """Return (working set, limit) for the job's cgroup.

        The working set excludes inactive page cache: raw memory.current
        counts file pages the kernel keeps until there is pressure, so in an
        I/O-heavy job it sits near the limit and admission would throttle on
        cache, possibly with nothing running to create the pressure that
        frees it.
        """
        memory = read_cgroup_memory(self.cgroup_root)
        return memory["working_set_bytes"], memory["limit_bytes"]

    def _warn_unavailable(self, what: str, tile_id: str) -> None:
        """Warn once per process that admission cannot read cgroup memory."""
        if self._unavailable_warned:
            return
        self._unavailable_warned = True
        LOGGER.warning(
            "Memory admission unavailable (first seen for %s of tile %s): cgroup "
            "memory usage/limit could not be read under %s, or no limit is set. "
            "Admitting all work without memory gating in this process.",
            what,
            tile_id,
            self.cgroup_root,
        )

    def _write_status_locked(self) -> None:
        payload = {
            "enabled": self.enabled,
            "waiting": int(self._waiting.value),
            "reserved_bytes": int(self._reserved_bytes.value),
            "throttled": bool(self._throttled.value),
            "stats_active": int(self._stats_active.value),
            "stats_waiting": int(self._stats_waiting.value),
            "active_tiles": int(self._active_tiles.value),
        }
        tmp = f"{STATUS_PATH}.{os.getpid()}.tmp"
        try:
            with open(tmp, "w") as f:
                json.dump(payload, f)
            os.replace(tmp, STATUS_PATH)
        except OSError:
            # Admission must never fail merely because diagnostic state cannot
            # be published for telemetry.
            try:
                os.remove(tmp)
            except OSError:
                pass

    def _set_throttled_locked(
        self, value: bool, current: int, limit: int, projected: int
    ) -> None:
        previous = bool(self._throttled.value)
        self._throttled.value = int(value)
        if previous == value:
            return
        self._write_status_locked()
        if value:
            LOGGER.warning(
                "Memory admission throttled: current=%.1fGiB reserved=%.1fGiB "
                "projected=%.1fGiB limit=%.1fGiB waiting=%d",
                current / GIB,
                self._reserved_bytes.value / GIB,
                projected / GIB,
                limit / GIB,
                self._waiting.value,
            )
        else:
            LOGGER.info(
                "Memory admission resumed: current=%.1fGiB reserved=%.1fGiB "
                "limit=%.1fGiB waiting=%d",
                current / GIB,
                self._reserved_bytes.value / GIB,
                limit / GIB,
                self._waiting.value,
            )

    def _log_forced_admission(
        self, what: str, tile_id: str, current: int, limit: int
    ) -> None:
        LOGGER.warning(
            "Memory admission: admitting %s for tile %s above the high "
            "watermark because no other work holds a reservation, so waiting "
            "could not free memory (current=%.1fGiB limit=%.1fGiB)",
            what,
            tile_id,
            current / GIB,
            limit / GIB,
        )

    def active_tile_count(self) -> Optional[int]:
        """Tiles currently inside tile_slot() in any process, or None when
        admission is disabled (and so not counting)."""
        if not self.enabled:
            return None
        return int(self._active_tiles.value)

    def held_startup_reservation_bytes(self) -> int:
        """Bytes of tile startup reservation this process currently holds."""
        if not self.enabled or not self._local_reservation_held:
            return 0
        return self.reservation_bytes

    def acquire_tile(self, tile_id: str) -> None:
        """Wait until another memory-intensive per-tile step can safely begin.

        A fixed reservation covers only startup, before the new worker's
        memory is visible in ``memory.current``. Callers that process a
        tile in sub-steps whose memory only becomes visible gradually (the
        raster transform stage, which reads a tile window by window)
        should call commit_tile_reservation() once real usage is
        observable, so actual cgroup memory becomes authoritative sooner
        rather than double-counting alongside the reservation. Callers
        that do the tile's memory-intensive work in one bounded step (the
        vector rasterize stage, a single gdal_rasterize subprocess call)
        can just hold the reservation for the whole step and let tile_slot
        release it on exit -- there is nothing gradual to commit early.
        """
        if not self.enabled:
            return

        waiting_registered = False
        while True:
            with self._lock:
                current, limit = self._memory()
                if current is None or limit is None or limit <= 0:
                    if waiting_registered:
                        self._waiting.value -= 1
                        self._write_status_locked()
                    self._warn_unavailable("admission", tile_id)
                    return

                reserved = int(self._reserved_bytes.value)
                projected = current + reserved + self.reservation_bytes
                high = int(limit * self.high_watermark)
                resume = int(limit * self.resume_watermark)

                throttled = bool(self._throttled.value)
                if throttled and current + reserved < resume:
                    self._set_throttled_locked(False, current, limit, projected)
                    throttled = False
                elif not throttled and projected >= high:
                    self._set_throttled_locked(True, current, limit, projected)
                    throttled = True

                # Progress guarantee: with no tile in flight and nothing
                # reserved, nothing can free memory for us, so waiting could
                # last forever (e.g. a reservation larger than the headroom).
                forced = throttled and reserved == 0 and self._active_tiles.value == 0
                if not throttled or forced:
                    if forced:
                        self._log_forced_admission("tile", tile_id, current, limit)
                    if waiting_registered:
                        self._waiting.value -= 1
                    self._reserved_bytes.value += self.reservation_bytes
                    self._local_reservation_held = True
                    self._write_status_locked()
                    return

                if not waiting_registered:
                    self._waiting.value += 1
                    waiting_registered = True
                    self._write_status_locked()

            time.sleep(self.poll_seconds)

    def commit_tile_reservation(self) -> None:
        """Release startup reservation once the working set is observable."""
        if not self.enabled or not self._local_reservation_held:
            return
        with self._lock:
            self._reserved_bytes.value = max(
                0, self._reserved_bytes.value - self.reservation_bytes
            )
            self._local_reservation_held = False
            self._write_status_locked()

    def release_tile(self) -> None:
        """Release a reservation if the tile step exited before committing it
        (or never needed to commit it early in the first place)."""
        self.commit_tile_reservation()

    @contextmanager
    def tile_slot(self, tile_id: str) -> Iterator[None]:
        self.acquire_tile(tile_id)
        if self.enabled:
            with self._lock:
                self._active_tiles.value += 1
        try:
            yield
        finally:
            self.release_tile()
            if self.enabled:
                with self._lock:
                    self._active_tiles.value = max(0, self._active_tiles.value - 1)
                    self._write_status_locked()

    def try_acquire_window(
        self,
        tile_id: str,
        window_index: int,
        reservation_bytes: Optional[int] = None,
    ) -> bool:
        """Atomically reserve memory for one window if headroom is available.

        ``memory.current`` alone is not sufficient because many
        transform workers can observe the same free memory and start
        together.  The shared ``_reserved_bytes`` value makes those
        decisions serial and immediately visible across spawned
        transform workers.

        ``reservation_bytes``: the actual size this specific window is
        expected to use (see RasterSrcTile._window_reservation_bytes()).
        Defaults to ``self.window_reservation_bytes``, the single fixed
        size configured for the whole run, only for callers that don't
        have a more specific number -- relying on that default for every
        window regardless of its real size is what let admission's view
        of reserved memory drift arbitrarily far from reality.
        """
        if not self.enabled:
            return True

        size = (
            self.window_reservation_bytes
            if reservation_bytes is None
            else reservation_bytes
        )
        if size <= 0:
            # Nothing to reserve (e.g. the tile's startup reservation already
            # covers this window).
            return True

        with self._lock:
            current, limit = self._memory()
            if current is None or limit is None or limit <= 0:
                self._warn_unavailable(f"window {window_index + 1}", tile_id)
                return True

            reserved = int(self._reserved_bytes.value)
            projected = current + reserved + size
            high = int(limit * self.high_watermark)
            if projected >= high:
                # Only reservations held by *other* work can be released while
                # we wait; our own startup reservation cannot.
                if reserved - self.held_startup_reservation_bytes() > 0:
                    return False
                self._log_forced_admission(
                    f"window {window_index + 1}", tile_id, current, limit
                )

            self._reserved_bytes.value += size
            self._write_status_locked()
            return True

    def acquire_window(
        self,
        tile_id: str,
        window_index: int,
        reservation_bytes: Optional[int] = None,
    ) -> None:
        """Wait until an atomic per-window memory reservation can be acquired.

        See try_acquire_window() for reservation_bytes.
        """
        if not self.enabled:
            return

        waiting_registered = False
        while True:
            if self.try_acquire_window(tile_id, window_index, reservation_bytes):
                if waiting_registered:
                    with self._lock:
                        self._waiting.value = max(0, self._waiting.value - 1)
                        self._write_status_locked()
                    LOGGER.info(
                        "Memory window admission resumed: tile=%s window=%d",
                        tile_id,
                        window_index + 1,
                    )
                return

            if not waiting_registered:
                with self._lock:
                    self._waiting.value += 1
                    self._write_status_locked()
                waiting_registered = True
                LOGGER.warning(
                    "Memory window admission waiting: tile=%s window=%d",
                    tile_id,
                    window_index + 1,
                )
            time.sleep(self.poll_seconds)

    def release_window(self, reservation_bytes: Optional[int] = None) -> None:
        """Release all or part of one executing-window reservation.

        The releases for a window must add up to what its acquire_window()
        call reserved (WindowReservation keeps count) -- defaults to
        ``self.window_reservation_bytes`` to match acquire_window()'s own
        default, for callers that don't pass a specific size.
        """
        if not self.enabled:
            return
        size = (
            self.window_reservation_bytes
            if reservation_bytes is None
            else reservation_bytes
        )
        with self._lock:
            self._reserved_bytes.value = max(0, self._reserved_bytes.value - size)
            self._write_status_locked()

    def try_acquire_stats(
        self, tile_id: str, reservation_bytes: Optional[int] = None
    ) -> bool:
        """Atomically reserve memory for one stats/histogram scan if headroom
        is available. See try_acquire_window() for why an atomic shared
        reservation is needed rather than checking memory.current alone.

        ``reservation_bytes`` defaults to ``self.stats_reservation_bytes``
        -- unlike windows, there's no per-tile sizing for stats scans (see
        GLOBALS.raster_stats_reservation_gib for how that default was
        derived), so this configured value is what every real call uses.
        """
        if not self.enabled:
            return True

        size = (
            self.stats_reservation_bytes
            if reservation_bytes is None
            else reservation_bytes
        )

        with self._lock:
            current, limit = self._memory()
            if current is None or limit is None or limit <= 0:
                self._warn_unavailable("stats scan", tile_id)
                return True

            reserved = int(self._reserved_bytes.value)
            projected = current + reserved + size
            high = int(limit * self.high_watermark)
            if projected >= high:
                # Only reservations held by *other* work can be released while
                # we wait; our own startup reservation cannot.
                if reserved - self.held_startup_reservation_bytes() > 0:
                    return False
                self._log_forced_admission("stats scan", tile_id, current, limit)

            self._reserved_bytes.value += size
            self._write_status_locked()
            return True

    def acquire_stats(
        self, tile_id: str, reservation_bytes: Optional[int] = None
    ) -> None:
        """Wait until an atomic per-scan memory reservation can be acquired.

        See try_acquire_stats() for reservation_bytes.
        """
        if not self.enabled:
            return

        waiting_registered = False
        while True:
            if self.try_acquire_stats(tile_id, reservation_bytes):
                if waiting_registered:
                    with self._lock:
                        self._waiting.value = max(0, self._waiting.value - 1)
                        self._write_status_locked()
                    LOGGER.info("Memory stats admission resumed: tile=%s", tile_id)
                return

            if not waiting_registered:
                with self._lock:
                    self._waiting.value += 1
                    self._write_status_locked()
                waiting_registered = True
                LOGGER.warning("Memory stats admission waiting: tile=%s", tile_id)
            time.sleep(self.poll_seconds)

    def release_stats(self, reservation_bytes: Optional[int] = None) -> None:
        """Release one stats-scan reservation.

        Must match what the
        corresponding acquire_stats() call actually reserved -- defaults
        to ``self.stats_reservation_bytes`` to match acquire_stats()'s own
        default.
        """
        if not self.enabled:
            return
        size = (
            self.stats_reservation_bytes
            if reservation_bytes is None
            else reservation_bytes
        )
        with self._lock:
            self._reserved_bytes.value = max(0, self._reserved_bytes.value - size)
            self._write_status_locked()

    @contextmanager
    def stats_slot(
        self, tile_id: str, reservation_bytes: Optional[int] = None
    ) -> Iterator[None]:
        """Gate one stats/histogram scan on an atomic memory reservation.

        Like windows and tiles, concurrency falls out of real memory
        headroom: the reservation is made atomically under the shared
        lock, so several scans cannot all observe the same headroom and
        start together before any of their memory shows up in
        ``memory.current``.
        """
        with self._lock:
            self._stats_waiting.value += 1
            self._write_status_locked()
        active = False
        try:
            self.acquire_stats(tile_id, reservation_bytes)
            with self._lock:
                self._stats_waiting.value = max(0, self._stats_waiting.value - 1)
                self._stats_active.value += 1
                active = True
                self._write_status_locked()
            yield
        finally:
            if active:
                with self._lock:
                    self._stats_active.value = max(0, self._stats_active.value - 1)
                    self._write_status_locked()
                self.release_stats(reservation_bytes)
            else:
                with self._lock:
                    self._stats_waiting.value = max(0, self._stats_waiting.value - 1)
                    self._write_status_locked()


@dataclasses.dataclass
class WindowReservation:
    """The part of a window's acquired reservation that is still held.

    Shrink it as the window's memory becomes resident: from then on the
    cgroup working set counts that memory, and holding the reservation
    too would count it twice.
    """

    controller: MemoryAdmissionController
    held_bytes: int

    def shrink(self, nbytes: int) -> None:
        """Release up to *nbytes*, never more than is still held."""
        released = min(nbytes, self.held_bytes)
        if released > 0:
            self.controller.release_window(released)
            self.held_bytes -= released

    def release(self) -> None:
        """Release whatever is still held.

        Safe to call repeatedly.
        """
        self.shrink(self.held_bytes)


MEMORY_ADMISSION = MemoryAdmissionController()


def remove_status_file(path: str = STATUS_PATH) -> None:
    """Delete this run's status file; call once the run is over."""
    try:
        os.remove(path)
    except OSError:
        pass


def read_admission_status(path: str = STATUS_PATH) -> Dict[str, object]:
    """Read the best-effort admission snapshot published for telemetry."""
    try:
        with open(path, "r") as f:
            value = json.load(f)
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError, json.JSONDecodeError):
        return {}
