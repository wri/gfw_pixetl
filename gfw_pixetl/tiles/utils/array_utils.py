from typing import cast

import numpy as np
from numpy.ma import MaskedArray

from gfw_pixetl import get_module_logger
from gfw_pixetl.utils.utils import enumerate_bands

LOGGER = get_module_logger(__name__)


def set_datatype(
    array: MaskedArray,
    dst_window: str,
    nodata_value,
    datatype: str,
    tile_id: str,
) -> np.ndarray:
    """Update data type to desired output datatype Update nodata value to
    desired nodata value (current no data values will be updated and any values
    which already has new no data value will stay as is)"""
    if nodata_value is None:
        array = array.data.astype(datatype)
    elif isinstance(nodata_value, list):
        # make mypy happy. not sure why the isinstance check above alone doesn't do it
        nodata_list = cast(list, nodata_value)
        array = np.array(
            [np.ma.filled(array[i], nodata) for i, nodata in enumerate(nodata_list)]
        ).astype(datatype)

    else:
        array = np.ma.filled(array, nodata_value).astype(datatype)

    return array


def block_has_data(band_arrays: MaskedArray, tile_id) -> bool:
    """Check if current block has any data."""
    size = 0
    for masked_array in band_arrays:
        msk = np.invert(masked_array.mask.astype(bool))

        # Get the number of valid pixels using Advanced Boolean array indexing
        # https://numpy.org/doc/stable/user/basics.indexing.html#boolean-array-indexing
        data_pixels = msk[msk].size

        size += data_pixels
    return band_arrays.shape[1] > 0 and band_arrays.shape[2] > 0 and size != 0


def calc(array: MaskedArray, dst_window: str, calc, count, tile_id) -> MaskedArray:
    """Apply user defined calculation on array."""
    if calc:
        # Assign a variable name to each band
        band_names = ", ".join(enumerate_bands(len(array)))
        funcstr = f"def f({band_names}) -> MaskedArray:\n    return {calc}"
        exec(funcstr, globals())
        array = f(*array)  # type: ignore # noqa: F821

        # assign band index
        if len(array.shape) == 2:
            array = array.reshape(1, *array.shape)
        else:
            if array.shape[0] != count:
                raise RuntimeError(
                    "Output band count does not match desired count. Calc function must be wrong."
                )
    return array
