from time import perf_counter
from typing import Callable, Optional, Sequence

import numpy as np
from numpy.ma import MaskedArray
from rasterio.windows import Window

from gfw_pixetl import get_module_logger
from gfw_pixetl.tiles.utils.array_utils import block_has_data, calc, set_datatype
from gfw_pixetl.tiles.utils.named_tuples import Destination, Layer, Source
from gfw_pixetl.tiles.utils.window_utils import read_window, write_window

LOGGER = get_module_logger(__name__)


def transform(
    tile_id,
    window: Window,
    layer: Layer,
    source: Source,
    destination: Destination,
    additional_destinations: Sequence[Destination] = (),
    setup_seconds: float = 0.0,
    on_progress: Optional[Callable[[str, int], None]] = None,
) -> Optional[str]:
    """Read, transform, and write one window, with coarse phase timings.

    Exactly one DEBUG record ("PERF window") is emitted per window, with
    the window's position and size, the array size as read, and the time
    spent opening the source (*setup_seconds*, measured by the caller),
    reading and reprojecting, checking for data, calculating, converting
    the data type and writing every output.

    *on_progress*, if given, is called as the window's memory becomes
    resident, so memory admission can stop reserving memory that is now
    visible in the cgroup's working set: ``("read", nbytes)`` once the
    input arrays (data and mask) are read, and ``("computed", 0)`` once
    the calc and data type conversion, the window's memory peak, are done.
    A window without data reports only "read".
    """
    total_started = perf_counter()
    out_file: Optional[str] = None

    def perf(has_data, read_mb, data_check_s, calc_s=0.0, dtype_s=0.0, write_s=0.0):
        LOGGER.debug(
            "PERF window "
            f"tile={tile_id} col_off={int(window.col_off)} "
            f"row_off={int(window.row_off)} width={int(window.width)} "
            f"height={int(window.height)} read_mb={read_mb:.1f} "
            f"setup_s={setup_seconds:.3f} read_s={read_seconds:.3f} "
            f"data_check_s={data_check_s:.3f} calc_s={calc_s:.3f} "
            f"dtype_s={dtype_s:.3f} write_s={write_s:.3f} "
            f"total_s={setup_seconds + perf_counter() - total_started:.3f} "
            f"has_data={'true' if has_data else 'false'}"
        )

    phase_started = perf_counter()
    masked_array: MaskedArray = read_window(
        source.vrt,
        window,
        destination.transform,
        source.crs,
        destination.crs,
        layer.input_bands,
        tile_id,
    )
    read_seconds = perf_counter() - phase_started
    read_mb = masked_array.nbytes / 1000000
    if on_progress is not None:
        on_progress("read", _resident_bytes(masked_array))

    phase_started = perf_counter()
    has_data = block_has_data(masked_array, tile_id)
    data_check_seconds = perf_counter() - phase_started
    if not has_data:
        del masked_array
        perf(False, read_mb, data_check_seconds)
        return out_file

    phase_started = perf_counter()
    masked_array = calc(
        masked_array, window, layer.calc_string, destination.count, tile_id
    )
    calc_seconds = perf_counter() - phase_started

    phase_started = perf_counter()
    array: np.ndarray = set_datatype(
        masked_array, window, destination.no_data, destination.datatype, tile_id
    )
    dtype_seconds = perf_counter() - phase_started
    del masked_array
    if on_progress is not None:
        on_progress("computed", 0)

    phase_started = perf_counter()
    out_file = write_window(
        tile_id,
        destination.tmp_dir,
        destination.uri,
        destination.profile,
        array,
        window,
        destination.write_to_separate_files,
    )
    for extra_destination in additional_destinations:
        write_window(
            tile_id,
            extra_destination.tmp_dir,
            extra_destination.uri,
            extra_destination.profile,
            array,
            window,
            extra_destination.write_to_separate_files,
        )
    write_seconds = perf_counter() - phase_started
    del array

    perf(True, read_mb, data_check_seconds, calc_seconds, dtype_seconds, write_seconds)
    return out_file


def _resident_bytes(masked_array: MaskedArray) -> int:
    """Bytes held by a masked array's data and, if it has one, its mask."""
    mask = np.ma.getmask(masked_array)
    mask_bytes = 0 if mask is np.ma.nomask else int(mask.nbytes)
    return int(masked_array.data.nbytes) + mask_bytes
