import multiprocessing as mp
import os
import queue
import traceback
from math import floor, sqrt
from pathlib import Path
from time import perf_counter
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple, Union

import numpy as np
import rasterio
from rasterio.io import DatasetReader, DatasetWriter
from rasterio.vrt import WarpedVRT
from rasterio.warp import transform_bounds
from rasterio.windows import Window, bounds, from_bounds, union

from gfw_pixetl import get_module_logger
from gfw_pixetl.decorators import (
    SubprocessKilledError,
    exit_without_result_error,
    lazy_property,
    picklable_exception,
    with_child_traceback,
)
from gfw_pixetl.grids import Grid
from gfw_pixetl.layers import RasterSrcLayer
from gfw_pixetl.memory_admission import MEMORY_ADMISSION
from gfw_pixetl.models.enums import DstFormat
from gfw_pixetl.models.named_tuples import InputBandElement
from gfw_pixetl.models.types import Bounds
from gfw_pixetl.settings.gdal import GDAL_ENV
from gfw_pixetl.settings.globals import GLOBALS, default_gdal_threads_per_tile
from gfw_pixetl.sources import RasterSource
from gfw_pixetl.tiles import Tile
from gfw_pixetl.tiles.utils.named_tuples import Destination, Layer, Source
from gfw_pixetl.tiles.utils.transform import transform
from gfw_pixetl.utils import snapped_window
from gfw_pixetl.utils.gdal import create_multiband_vrt, gdal_cachemax_env
from gfw_pixetl.utils.utils import create_empty_file, fetch_metadata

LOGGER = get_module_logger(__name__)

Windows = Tuple[Window, Window]


def _gdal_cache_size(block_byte_size: int, max_blocks: int) -> int:
    """Return a GDAL cache size as a plain Python integer."""
    return int(block_byte_size * max_blocks)


def _persistent_window_worker(
    result_queue,
    command_queue,
    tile_bytes: bytes,
    windows: List[Window],
    gdal_threads: Optional[int] = None,
) -> None:
    """Process all windows for one tile in one spawned interpreter.

    The tile is serialized with dill by the parent so we do not depend
    on RasterSrcTile and all of its cached state being stdlib-
    pickleable. GDAL objects are created only after spawn, and the
    process exits when the tile is complete so native allocations are
    reclaimed at the tile boundary.

    *gdal_threads* is the GDAL thread count for the first window; the
    parent sends the count for each later window with its "continue"
    command, as ("continue", threads).
    """
    import dill

    from gfw_pixetl.logs import configure_worker_logging

    configure_worker_logging("INFO")
    tile = dill.loads(tile_bytes)
    if gdal_threads is not None:
        tile.gdal_threads = gdal_threads

    for window_index, window in enumerate(windows):

        def report_progress(phase: str, nbytes: int, index: int = window_index):
            result_queue.put(("progress", index, (phase, nbytes)))

        try:
            result = tile._transform_window_in_current_process(
                window, on_progress=report_progress
            )
        except Exception as exc:
            result_queue.put(
                (
                    "error",
                    window_index,
                    (picklable_exception(exc), traceback.format_exc()),
                )
            )
            return
        result_queue.put(("result", window_index, result))

        # The parent admits the next window before allowing us to continue.
        command = command_queue.get()
        if command == "stop":
            return
        if isinstance(command, tuple) and command[0] == "continue":
            tile.gdal_threads = command[1]
        elif command != "continue":
            raise RuntimeError(f"Unknown persistent-worker command: {command!r}")


class RasterSrcTile(Tile):
    def __init__(self, tile_id: str, grid: Grid, layer: RasterSrcLayer) -> None:
        super().__init__(tile_id, grid, layer)
        self.layer: RasterSrcLayer = layer
        # See GLOBALS.raster_gdal_cachemax_mb for why this is a separate
        # setting from raster_window_target_mb, and the reasoning behind
        # its current value.
        self.gdal_cachemax_mb: int = GLOBALS.raster_gdal_cachemax_mb
        # RasterPipe sets this from the transform stage's actual worker
        # count before transforming; this default assumes the full
        # PROCESS_WORKERS for tiles used outside the pipe.
        self.gdal_threads: int = (
            GLOBALS.raster_tile_gdal_threads
            or default_gdal_threads_per_tile(
                GLOBALS.process_workers,
                GLOBALS.allocated_vcpus,
                GLOBALS.raster_tile_gdal_threads_max,
            )
        )

    @lazy_property
    def src(self) -> RasterSource:
        LOGGER.debug(f"Finding input files for tile {self.tile_id}")

        input_bands: List[List[InputBandElement]] = list()

        for i, band in enumerate(self.layer.input_bands):
            input_elements: List[InputBandElement] = list()
            for f in band:
                # if self.dst[self.default_format].geom.intersects(
                #     f.geometry
                # ) and not self.dst[self.default_format].geom.touches(f.geometry):
                LOGGER.debug(
                    f"In src() Adding {f.uri} to input files for tile {self.tile_id}"
                )
                assert os.path.exists(f.uri), f"In src, {f.uri} does not exist!"

                uri = self.make_local_copy(f.uri)
                input_file = InputBandElement(uri=uri, geometry=f.geometry, band=f.band)

                input_elements.append(input_file)
            if band and not input_elements:
                LOGGER.debug(
                    f"No input files found for tile {self.tile_id} "
                    f"in band {i}, padding VRT with empty file"
                )
                # But we need to know the profile of the tile's siblings in this band.
                _, profile = fetch_metadata(band[0].uri)
                empty_file_uri = create_empty_file(self.work_dir, profile)
                empty_file_element = InputBandElement(
                    geometry=None, band=band[0].band, uri=empty_file_uri
                )
                input_elements.append(empty_file_element)
            input_bands.append(input_elements)

        if all([item.geometry is None for sublist in input_bands for item in sublist]):
            raise Exception(
                f"Did not find any intersecting files for tile {self.tile_id}"
            )
        return RasterSource(
            create_multiband_vrt(input_bands, vrt=self.tile_id + ".vrt")
        )

    @lazy_property
    def intersecting_window(self) -> Window:
        dst_left, dst_bottom, dst_right, dst_top = self.dst[self.default_format].bounds

        src_left, src_bottom, src_right, src_top = self.src.reproject_bounds(
            self.grid.crs
        )

        left = max(dst_left, src_left)
        bottom = max(dst_bottom, src_bottom)
        right = min(dst_right, src_right)
        top = min(dst_top, src_top)

        LOGGER.debug(
            f"Final bounds for window for tile {self.tile_id}: "
            f"Left: {left} Bottom: {bottom} Right: {right} Top: {top}"
        )

        try:
            window: Window = rasterio.windows.from_bounds(
                left,
                bottom,
                right,
                top,
                transform=self.dst[self.default_format].transform,
            )
        except rasterio.errors.WindowError:
            LOGGER.error(
                f"WindowError encountered for tile {self.tile_id} with "
                f"transform {self.dst[self.default_format].transform} "
                f"SRC bounds {src_left, src_bottom, src_right, src_top} "
                f"and DST bounds {dst_left, dst_bottom, dst_right, dst_top}"
            )
            raise

        return snapped_window(window)

    def within(self) -> bool:
        """Check if target tile extent intersects with source extent."""
        return (
            # must intersect, but we don't want geometries that only share an exterior point
            self.dst[self.default_format].geom.intersects(self.layer.geom)
            and not self.dst[self.default_format].geom.touches(self.layer.geom)
        )

    def transform(self) -> bool:
        """Write input data to output tile and report coarse phase timings."""
        LOGGER.debug(f"Transform tile {self.tile_id}")
        total_started = perf_counter()
        windows_seconds = 0.0
        postprocess_seconds = 0.0

        try:
            phase_started = perf_counter()
            has_data: bool = self._process_windows_with_kill_retries()
            windows_seconds = perf_counter() - phase_started

            # creating gdal-geotiff and computing stats here
            # instead of in a separate stage to assure we don't run out of memory
            # the transform stage uses all available memory for concurrent processes.
            # Having another stage which needs a lot of memory might cause the process to crash
            if has_data:
                phase_started = perf_counter()
                self.postprocessing()
                postprocess_seconds = perf_counter() - phase_started

        except SubprocessKilledError as e:
            LOGGER.exception(e)
            self.status = "failed - subprocess was killed"
            has_data = True
        except Exception as e:
            LOGGER.exception(e)
            self.status = "failed"
            has_data = True

        LOGGER.info(
            "PERF tile "
            f"tile={self.tile_id} windows_s={windows_seconds:.3f} "
            f"postprocess_s={postprocess_seconds:.3f} "
            f"total_s={perf_counter() - total_started:.3f} status={self.status}"
        )
        return has_data

    def _process_windows_with_kill_retries(self) -> bool:
        """Run _process_windows(), rerunning the tile if its window worker is
        killed by a signal (see GLOBALS.raster_tile_kill_retries).

        Outputs are recreated by windows() on every attempt, so a rerun
        starts from a clean slate.
        """
        attempts = GLOBALS.raster_tile_kill_retries + 1
        for attempt in range(1, attempts + 1):
            try:
                return self._process_windows()
            except SubprocessKilledError as e:
                if attempt == attempts:
                    raise
                LOGGER.warning(
                    f"{e}; rerunning tile {self.tile_id} "
                    f"(attempt {attempt + 1} of {attempts}) once memory "
                    "admission allows"
                )
        raise AssertionError("unreachable")

    def _src_to_vrt(self) -> Tuple[DatasetReader, WarpedVRT]:
        chunk_size = _gdal_cache_size(self._block_byte_size(), self._max_blocks)
        with rasterio.Env(
            **GDAL_ENV,
            # Bounds the general block cache (in bytes; see
            # gdal_cachemax_env()). VSI/curl caching below is sized
            # separately, per-file.
            **gdal_cachemax_env(self.gdal_cachemax_mb),
            VSI_CACHE_SIZE=chunk_size,  # Cache size for current file.
            CPL_VSIL_CURL_CHUNK_SIZE=chunk_size,  # Chunk size for partial downloads
        ):
            src: DatasetReader = rasterio.open(self.src.uri)

            transform, width, height = self._vrt_transform(
                *self.src.reproject_bounds(self.grid.crs)
            )
            vrt = WarpedVRT(
                src,
                crs=self.dst[self.default_format].crs,
                transform=transform,
                width=width,
                height=height,
                # Bounded by the same fixed per-window target used for
                # _max_blocks() (see GLOBALS.raster_window_target_mb), not
                # available memory divided by worker count -- a warp's
                # memory need is bounded by the window it's processing,
                # not by how many other workers happen to exist.
                warp_mem_limit=GLOBALS.raster_window_target_mb,
                resampling=self.layer.resampling,
                # Split each warp chunk's rows across threads sharing the same
                # buffers (memory stays within warp_mem_limit).
                NUM_THREADS=str(self.gdal_threads),
            )

        return src, vrt

    def _process_windows(self) -> bool:
        """Process windows sequentially within this tile worker.

        Tile-level parallelism belongs to the pipeline. Windows run in
        one spawned child per tile and are gated by shared memory
        admission.
        """
        return self._process_windows_sequential()

    def _process_windows_sequential(self) -> bool:
        """Process every window for this tile in one persistent spawned worker.

        The child isolates native GDAL/Rasterio state for the tile
        lifetime; window admission reserves memory before each window
        begins. The reservation covers memory the window has not allocated
        yet, so it shrinks as the child reports progress: by the bytes it
        read once the inputs are in memory, and to nothing once the calc
        (the window's peak) is done. Until then admission would count the
        window's resident memory twice, in the cgroup working set and in
        the reservation.
        """
        import dill

        windows = self.windows()
        if not windows:
            MEMORY_ADMISSION.commit_tile_reservation()
            return False

        LOGGER.info(
            f"Processing tile {self.tile_id} with one persistent window worker "
            f"({len(windows)} windows)"
        )

        ctx = mp.get_context("spawn")
        result_queue = ctx.Queue()
        command_queue = ctx.Queue()
        worker = ctx.Process(
            target=_persistent_window_worker,
            args=(
                result_queue,
                command_queue,
                dill.dumps(self),
                windows,
                self._window_gdal_threads(),
            ),
            name=f"window-worker-{self.tile_id}",
        )
        out_files = []
        first_window = True
        # Bytes this process currently has reserved for the executing window.
        window_reserved = 0
        # Same for every window of this tile (see _window_reservation_bytes():
        # it's derived from this tile's dtype/band count/target, none of
        # which vary window to window), computed once rather than
        # recomputed on every acquire/release call.
        reservation_bytes = self._window_reservation_bytes()

        LOGGER.debug(
            "PERF window_worker_start "
            f"tile={self.tile_id} window_start=1 window_end={len(windows)} "
            f"window_count={len(windows)}"
        )

        try:
            # The tile's startup reservation stays held until window 0 has
            # finished, so let it cover window 0 and only reserve any excess.
            # Asking for a full window reservation on top of it is a
            # hold-and-wait: once startup reservations fill the headroom,
            # every admitted tile waits on window 0 and none can release.
            window_reserved = max(
                0,
                reservation_bytes - MEMORY_ADMISSION.held_startup_reservation_bytes(),
            )
            MEMORY_ADMISSION.acquire_window(self.tile_id, 0, window_reserved)
            worker.start()

            received = 0
            while received < len(windows):
                while True:
                    try:
                        kind, window_index, payload = result_queue.get(timeout=1)
                        break
                    except queue.Empty:
                        if worker.is_alive():
                            continue
                        raise exit_without_result_error(
                            f"Window worker for tile {self.tile_id}", worker.exitcode
                        )

                if kind == "progress":
                    # The window's memory is now (partly) resident and so
                    # counted in the cgroup working set; holding the
                    # reservation for it as well would count it twice.
                    phase, nbytes = payload
                    if window_reserved:
                        if phase == "computed":
                            released = window_reserved
                        else:
                            released = min(int(nbytes), window_reserved)
                        MEMORY_ADMISSION.release_window(released)
                        window_reserved -= released
                    continue

                received += 1
                if window_reserved:
                    MEMORY_ADMISSION.release_window(window_reserved)
                    window_reserved = 0

                if kind == "error":
                    command_queue.put("stop")
                    exc, child_traceback = payload
                    # Re-raised for transform() to log once; the note carries
                    # the child's traceback, which the unpickled exception
                    # does not have.
                    raise with_child_traceback(exc, child_traceback)

                out_files.append(payload)
                if first_window:
                    MEMORY_ADMISSION.commit_tile_reservation()
                    first_window = False

                if received == len(windows):
                    command_queue.put("stop")
                    continue

                # Reuse the tile worker; admission may wait before the next window.
                MEMORY_ADMISSION.acquire_window(
                    self.tile_id, window_index + 1, reservation_bytes
                )
                window_reserved = reservation_bytes
                command_queue.put(("continue", self._window_gdal_threads()))

            worker.join(timeout=60)
            if worker.is_alive():
                worker.terminate()
                worker.join(timeout=10)
                raise SubprocessKilledError("Persistent window worker did not exit")
            if worker.exitcode != 0:
                raise exit_without_result_error(
                    f"Window worker for tile {self.tile_id}", worker.exitcode
                )
        finally:
            MEMORY_ADMISSION.commit_tile_reservation()
            if window_reserved:
                MEMORY_ADMISSION.release_window(window_reserved)
            if worker.is_alive():
                worker.terminate()
                worker.join(timeout=10)
            result_queue.close()
            result_queue.join_thread()
            command_queue.close()
            command_queue.join_thread()

        return any(value is not None for value in out_files)

    def _window_gdal_threads(self) -> int:
        """GDAL threads for this tile's next window.

        Spreads the job's vCPUs over the tiles transforming right now,
        not over the worker count fixed when the pipe started: once most
        tiles are done, the remaining ones use the idle cores (up to
        RASTER_TILE_GDAL_THREADS_MAX each). Chosen per window, so a tile
        started mid-run gives threads back as others start. A fixed
        RASTER_TILE_GDAL_THREADS, or admission being off (no count of
        active tiles), keeps the tile's own setting.
        """
        if GLOBALS.raster_tile_gdal_threads:
            return GLOBALS.raster_tile_gdal_threads
        active = MEMORY_ADMISSION.active_tile_count()
        if not active:
            return self.gdal_threads
        return default_gdal_threads_per_tile(
            active,
            GLOBALS.allocated_vcpus,
            GLOBALS.raster_tile_gdal_threads_max,
        )

    def _transform_window_in_current_process(
        self,
        window: Window,
        write_to_seperate_files=False,
        on_progress: Optional[Callable[[str, int], None]] = None,
    ) -> Optional[str]:
        """Transform one window in the current (already spawned) process."""
        # Create and close all GDAL-backed objects in the child process.  The
        # persistent worker calls this repeatedly, then exits after the tile so
        # native allocations are still bounded by one tile lifetime.
        setup_started = perf_counter()
        src, vrt = self._src_to_vrt()
        setup_seconds = perf_counter() - setup_started
        try:
            layer = Layer(
                input_bands=self.layer.input_bands, calc_string=self.layer.calc
            )

            source = Source(vrt=vrt, crs=self.src.crs)

            destination = self._window_destination(
                self.default_format, write_to_seperate_files
            )
            additional_destinations = [
                self._window_destination(dst_format, write_to_seperate_files)
                for dst_format in self._direct_output_formats()
                if dst_format != self.default_format
            ]

            # The window's reads, warps and writes happen here, after
            # _src_to_vrt()'s Env has exited, so the cache bound has to be in
            # force here too. Otherwise GDAL uses its default of 5% of host
            # RAM per process.
            with rasterio.Env(**self._window_gdal_env()):
                # transform() logs the window's single PERF record, including
                # the source setup time measured here.
                return transform(
                    self.tile_id,
                    window,
                    layer,
                    source,
                    destination,
                    additional_destinations=additional_destinations,
                    setup_seconds=setup_seconds,
                    on_progress=on_progress,
                )
        finally:
            vrt.close()
            src.close()

    def _window_gdal_env(self) -> Dict[str, Any]:
        """GDAL settings in force while a window is read, warped and written.

        GDAL_NUM_THREADS lets GeoTIFF compress (and decompress) blocks
        on several threads; the warp's own thread count is set on the
        VRT.
        """
        return {
            **gdal_cachemax_env(self.gdal_cachemax_mb),
            "GDAL_NUM_THREADS": str(self.gdal_threads),
        }

    def _direct_output_formats(self) -> Tuple[str, ...]:
        """Formats raster-source windows can produce without a full-raster
        copy."""
        return (DstFormat.geotiff, DstFormat.gdal_geotiff)

    def _window_destination(
        self, dst_format: str, write_to_separate_files: bool
    ) -> Destination:
        dst = self.dst[dst_format]
        return Destination(
            transform=dst.transform,
            crs=dst.crs,
            count=dst.profile["count"],
            no_data=dst.nodata,
            datatype=dst.dtype,
            profile=dst.profile,
            tmp_dir=self.tmp_dir,
            uri=self.local_dst[dst_format].uri,
            write_to_separate_files=write_to_separate_files,
        )

    def windows(self) -> List[Window]:
        """Create both final raster outputs and return optimized windows.

        Raster-source transforms write each block-aligned result
        directly to both final GeoTIFF profiles.
        """
        LOGGER.debug(f"Create local output files for tile {self.tile_id}")
        output_formats = self._direct_output_formats()
        with rasterio.Env(**GDAL_ENV, **gdal_cachemax_env(self.gdal_cachemax_mb)):
            # Generate windows from the default output; both profiles share the
            # same raster geometry and block dimensions.
            with rasterio.open(
                self.get_local_dst_uri(self.default_format),
                "w",
                **self.dst[self.default_format].profile,
            ) as dst:
                windows = [window for window in self._windows(dst)]

            for dst_format in output_formats:
                if dst_format == self.default_format:
                    continue
                with rasterio.open(
                    self.get_local_dst_uri(dst_format),
                    "w",
                    **self.dst[dst_format].profile,
                ):
                    pass

        for dst_format in output_formats:
            self.set_local_dst(dst_format)

        return windows

    def _windows(self, dst: DatasetWriter) -> Iterator[Window]:
        """Divides raster source into larger windows which will still fit into
        memory."""
        block_count: int = int(sqrt(self._max_blocks))
        x_blocks: int = int(dst.width / dst.block_shapes[0][0])
        y_blocks: int = int(dst.height / dst.block_shapes[0][1])

        for i in range(0, x_blocks, block_count):
            for j in range(0, y_blocks, block_count):
                max_i = min(i + block_count, x_blocks)
                max_j = min(j + block_count, y_blocks)
                window = self._union_blocks(dst, i, j, max_i, max_j)
                try:
                    yield snapped_window(window.intersection(self.intersecting_window))
                except rasterio.errors.WindowError as e:
                    e_str = str(e)
                    if "Bounds and transform are inconsistent" in e_str:
                        # The generated window should be transform-consistent; log
                        # enough context to diagnose violations of that invariant.
                        LOGGER.warning(
                            f"Bogus window generated for tile {self.tile_id}! "
                            f"i: {i} j: {j} max_i: {max_i} max_j: {max_j} window: {window}"
                        )
                    elif "Intersection is empty Window" in e_str:
                        # Empty intersections contain no pixels to process.
                        continue
                    elif "windows do not intersect" in e_str:
                        # Hmm, should this happen? Log for further investigation
                        LOGGER.warning(
                            f"Non-intersecting windows generated for tile {self.tile_id}! "
                            f"i: {i} j: {j} max_i: {max_i} max_j: {max_j} window: {window}"
                        )
                    else:
                        raise

    def _window_working_copies(self) -> int:
        """How many simultaneous copies of one window's data this tile's
        transform needs -- see GLOBALS.raster_window_working_copies /
        raster_window_calc_working_copies."""
        if self.layer.calc is not None:
            return GLOBALS.raster_window_calc_working_copies
        return GLOBALS.raster_window_working_copies

    @lazy_property
    def _max_blocks(self) -> int:
        """Calculate the maximum number of blocks one window can read at
        once, sized against a fixed target footprint (see
        GLOBALS.raster_window_target_mb) -- independent of worker count or
        total instance memory, unlike the old approach of dividing
        available memory by an assumed worker count. Every window, on any
        instance or worker-count configuration, aims for roughly the same
        footprint; MEMORY_ADMISSION's live cgroup-pressure gate decides how
        many can run concurrently (see _window_reservation_bytes()), not a
        static a-priori guess baked into the window size itself.

        dtype and band count are already correctly reflected in
        _block_byte_size() (it computes the actual byte size of one block
        for this tile's actual dtype/band count), so they are not
        adjusted for again here -- only working_copies, which accounts for
        something _block_byte_size() does not: needing more than one copy
        of a block's data in memory at once.

        A lazy_property (computed once per tile, cached), not a plain
        method: this is called once per tile from _windows() and
        _window_reservation_bytes(), but once per *window* from
        _src_to_vrt() (which sets up a fresh VRT for every window read).
        The three calls always compute the same, fully deterministic
        answer for a given tile -- caching avoids redoing that arithmetic
        dozens or hundreds of times per tile, and keeps the sizing log line
        below (DEBUG by default; raise the log level to see it) to one per
        tile instead of one per window when it is enabled.
        """
        working_copies = self._window_working_copies()
        target_bytes = GLOBALS.raster_window_target_mb * 1000000
        block_byte_size: int = self._block_byte_size()

        # make sure we get a number whose sqrt is a whole number
        max_blocks: int = max(
            1,
            floor(sqrt(target_bytes / (working_copies * block_byte_size))) ** 2,
        )

        LOGGER.debug(
            f"Target window size {target_bytes} B, working_copies={working_copies} "
            f"-> maximum number of blocks for tile {self.tile_id} to read at once: "
            f"{max_blocks}. Expected max chunk size: {max_blocks * block_byte_size} B."
        )

        return max_blocks

    def _window_reservation_bytes(self) -> int:
        """The memory to reserve with MEMORY_ADMISSION for one window of this
        tile, computed from the same numbers _max_blocks() used -- so admission
        reserves what a window is actually expected to use, not a single flat
        size applied identically regardless of dtype, band count, or how many
        blocks actually fit in the target."""
        return int(
            self._max_blocks * self._block_byte_size() * self._window_working_copies()
        )

    def _block_byte_size(self):
        shape = (
            len(self.layer.input_bands),
            self.dst[self.default_format].blockxsize,
            self.dst[self.default_format].blockysize,
        )

        dst_block_byte_size = np.dtype(
            self.dst[self.default_format].dtype
        ).itemsize * np.prod(shape)
        src_block_byte_size = np.dtype(self.src.dtype).itemsize * np.prod(shape)

        max_block_byte_size = max(dst_block_byte_size, src_block_byte_size)
        LOGGER.debug(f"Block byte size is {max_block_byte_size / 1000000} MB")

        return max_block_byte_size

    def _reproject_dst_window(self, dst_window: Window) -> Window:
        """Reproject window into same projection as source raster."""
        dst_bounds: Bounds = bounds(
            window=dst_window,
            transform=self.dst[self.default_format].transform,
            height=self.grid.blockysize,
            width=self.grid.blockxsize,
        )
        src_bounds: Bounds = transform_bounds(
            self.dst[self.default_format].crs, self.src.crs, *dst_bounds
        )

        src_window: Window = from_bounds(*src_bounds, transform=self.src.transform)
        LOGGER.debug(
            f"Source window for {dst_window} of tile {self.tile_id} is {src_window}"
        )
        return src_window

    def _vrt_transform(
        self, west: float, south: float, east: float, north: float
    ) -> Tuple[rasterio.Affine, float, float]:
        """Compute Affine transformation, width and height for WarpedVRT using
        output CRS and pixel size."""
        LOGGER.debug(f"Output Bounds {west, south, east, north}")
        north, west = self.grid.snap_coordinates(north, west)
        south, east = self.grid.snap_coordinates(south, east)

        transform: rasterio.Affine = rasterio.transform.from_origin(
            west, north, self.grid.xres, self.grid.yres
        )
        width = round((east - west) / self.grid.xres)
        height = round((north - south) / self.grid.yres)

        LOGGER.debug(f"Output Affine and dimensions {transform}, {width}, {height}")
        return transform, width, height

    @staticmethod
    def _union_blocks(
        dst: DatasetWriter, min_i: int, min_j: int, max_i: int, max_j: int
    ) -> Window:
        """Loops over selected blocks of data source and merges their windows
        into one."""
        windows: List[Window] = list()

        for i in range(min_i, max_i):
            for j in range(min_j, max_j):
                windows.append(dst.block_window(1, i, j))
        return union(*windows)

    def make_local_copy(self, path: Union[Path, str]) -> str:
        """Make a hardlink to a source file in this tile's work directory."""
        LOGGER.debug(f"In make_local_copy. Original file path: {path}")

        assert os.path.exists(path), f"In make_local_copy. {path} does not exist!"

        # Convert to Path object for cleaner manipulation
        path_obj = Path(path)

        # Source downloads live alongside tile work directories. Preserve the
        # source path relative to that workspace rather than assuming the
        # workspace itself is /tmp.
        if path_obj.is_absolute():
            workspace = Path(self.work_dir).parent
            try:
                relative_path = path_obj.relative_to(workspace)
            except ValueError:
                # Preserve the existing fallback for absolute paths outside the
                # PixETL workspace.
                relative_path = Path(*path_obj.parts[1:])  # Skip the root /
        else:
            relative_path = path_obj

        new_path = Path(self.work_dir) / relative_path
        LOGGER.debug(f"In make_local_copy. New path: {new_path}")

        # Create parent directory
        new_path.parent.mkdir(parents=True, exist_ok=True)

        # Check if link already exists (from a previous process/attempt)
        if new_path.exists():
            if new_path.samefile(path):
                LOGGER.debug(f"Link already exists: {new_path}")
                return str(new_path)
            else:
                LOGGER.warning(f"File exists but is not the same: {new_path}")
                new_path.unlink()  # Remove and recreate

        LOGGER.debug(f"Linking file {path} to {new_path}")
        os.link(path, new_path)

        return str(new_path)
