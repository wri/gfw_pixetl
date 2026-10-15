from typing import Iterator, List, Optional, Set, Tuple

from gfw_pixetl import get_module_logger
from gfw_pixetl.layers import RasterSrcLayer
from gfw_pixetl.memory_admission import GIB, MEMORY_ADMISSION, AdmissionSharedState
from gfw_pixetl.parallelpipe import Pipeline, Stage, stage
from gfw_pixetl.pipes import Pipe
from gfw_pixetl.settings.globals import GLOBALS
from gfw_pixetl.tiles import RasterSrcTile, Tile

LOGGER = get_module_logger(__name__)


class RasterPipe(Pipe):
    def get_grid_tiles(self) -> Set[RasterSrcTile]:  # type: ignore
        """Seed all available tiles within given grid.

        Use 1x1 degree tiles covering all land area as starting point.
        Then see in which target grid cell it would fall. Remove
        duplicated grid cells.
        """

        tiles: Set[RasterSrcTile] = set()
        for tile_id in self.grid.get_tile_ids():
            tiles.add(self._get_grid_tile(tile_id))

        tile_count: int = len(tiles)
        LOGGER.info(f"Found {tile_count} tile(s) inside grid")

        return tiles

    def _get_grid_tile(self, tile_id: str) -> RasterSrcTile:
        assert isinstance(self.layer, RasterSrcLayer)
        return RasterSrcTile(tile_id=tile_id, grid=self.grid, layer=self.layer)

    def _build_pipe(self, tiles: List[Tile], workers: int) -> Pipeline:
        """Construct the raster pipeline for a given tile list and worker
        count.

        ``workers`` controls the parallelism of the memory-intensive
        ``transform`` stage.  The upload/delete stages always run at
        ``GLOBALS.num_processes`` workers since they are I/O-bound and
        much lighter on memory.
        """
        # Configure the shared controller before ParallelPipe spawns the
        # transform workers.
        MEMORY_ADMISSION.configure(
            enabled=GLOBALS.memory_admission_enabled,
            high_watermark=GLOBALS.memory_admission_high_watermark,
            resume_watermark=GLOBALS.memory_admission_resume_watermark,
            reservation_bytes=int(GLOBALS.memory_admission_reservation_gib * GIB),
            window_reservation_bytes=int(
                GLOBALS.memory_admission_window_reservation_gib * GIB
            ),
            stats_reservation_bytes=int(GLOBALS.raster_stats_reservation_gib * GIB),
            poll_seconds=GLOBALS.memory_admission_poll_seconds,
        )

        # Spawned workers do not inherit the configured module singleton, so
        # pass its shared state explicitly and bind it in each transform worker.
        admission_state = MEMORY_ADMISSION.snapshot_shared_state()

        return (
            tiles
            | Stage(self.transform, admission_state).setup(workers=workers)
            | self.upload_file
            | self.delete_work_dir
        )

    def create_tiles(
        self, overwrite: bool
    ) -> Tuple[List[Tile], List[Tile], List[Tile], List[Tile]]:
        """Raster Pipe."""

        LOGGER.info("Start Raster Pipe")

        tiles = self.collect_tiles(overwrite=overwrite)

        # Start with as many workers as there are tiles to process, capped at
        # GLOBALS.workers.  The retry logic will halve this on each OOM kill.
        initial_workers = max(min(self.tiles_to_process, GLOBALS.workers), 1)
        GLOBALS.workers = initial_workers

        result = self._process_pipe_with_oom_retry(
            tiles=tiles,
            workers=initial_workers,
            build_pipe=self._build_pipe,
        )

        LOGGER.info("Finished Raster Pipe")
        return result

    @staticmethod
    @stage(workers=GLOBALS.num_processes)
    def filter_src_tiles(tiles: Iterator[RasterSrcTile]) -> Iterator[RasterSrcTile]:
        """Only process tiles which intersect with source raster."""
        for tile in tiles:
            if tile.status == "pending" and not tile.within():
                LOGGER.info(
                    f"Tile {tile.tile_id} does not intersect with source raster - skip"
                )
                tile.status = "skipped (does not intersect)"
            yield tile

    # We cannot use the @stage decorator here
    # but need to create a Stage instance directly in the pipe.
    # When using the decorator, number of workers get set during RasterPipe class instantiation
    # and cannot be changed anymore. The Stage class gives us more flexibility.
    @staticmethod
    def transform(
        tiles: Iterator[RasterSrcTile],
        admission_state: Optional[AdmissionSharedState] = None,
    ) -> Iterator[RasterSrcTile]:
        """Transform input raster to match new tile grid and projection."""
        # Bind the worker-local controller before any admission-gated work.
        if admission_state is not None:
            MEMORY_ADMISSION.bind_shared_state(admission_state)

        for tile in tiles:
            if tile.status == "pending":
                with MEMORY_ADMISSION.tile_slot(tile.tile_id):
                    if not tile.transform():
                        tile.status = "skipped (has no data)"
                        LOGGER.info(f"Tile {tile.tile_id} has no data - skip")
            yield tile
