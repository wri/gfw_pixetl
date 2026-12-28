import json
import os
import subprocess as sp
import tempfile
from typing import Any, Dict, List, Optional, Tuple

import rasterio
from rasterio.shutil import copy as raster_copy
from retrying import retry

from gfw_pixetl import get_module_logger
from gfw_pixetl.data_type import DataTypeEnum, from_gdal_data_type
from gfw_pixetl.decorators import SubprocessKilledError, processify
from gfw_pixetl.errors import (
    GDALAWSConfigError,
    GDALError,
    GDALNoneTypeError,
    MissingGCSKeyError,
    PGConnectionInterruptedError,
    retry_if_missing_gcs_key_error,
    retry_on_gdal_errors,
)
from gfw_pixetl.models.named_tuples import InputBandElement
from gfw_pixetl.models.pydantic import Band, BandStats, Histogram, Metadata
from gfw_pixetl.models.types import Bounds
from gfw_pixetl.settings.gdal import get_gdal_env
from gfw_pixetl.settings.globals import GLOBALS

LOGGER = get_module_logger(__name__)


def create_multiband_vrt(
    bands: List[List[InputBandElement]],
    extent: Optional[Bounds] = None,
    vrt: str = "all.vrt",
):
    vrt_name = os.path.splitext(vrt)[0]
    input_vrts = [
        create_vrt(
            [element.uri for element in band],
            band[0].band,
            extent,
            f"{vrt_name}_band_{i+1}.vrt",
        )
        for i, band in enumerate(bands)
    ]

    _check_crs_equal(input_vrts)
    create_vrt(input_vrts, None, extent, vrt, separate=True)
    return vrt


@retry(
    retry_on_exception=retry_if_missing_gcs_key_error,
    stop_max_attempt_number=2,
)
def create_vrt(
    uris: List[str],
    src_file_band: Optional[int] = None,
    extent: Optional[Bounds] = None,
    vrt: str = "all.vrt",
    separate=False,
) -> str:
    """Create VRT file from input URI(s)

    ! Important this is not a parallelpipe Stage and must be run with
    only one worker per vrt file !
    """
    input_file_list_string = "\n".join(uris)

    with tempfile.TemporaryDirectory() as temp_dir_name:
        input_list_file_name = os.path.join(temp_dir_name, "input_file_list.txt")

        with open(input_list_file_name, "w") as input_file_list_file:
            input_file_list_file.write(input_file_list_string)

        cmd: List[str] = ["gdalbuildvrt"]

        cmd += ["-input_file_list", input_list_file_name]

        if src_file_band is not None:
            cmd += ["-b", str(src_file_band)]
        if separate:
            cmd += ["-separate"]
        if extent:
            cmd += ["-te"] + [str(v) for v in extent]
        cmd += ["-resolution", "highest"]
        cmd += [vrt]

        try:
            run_gdal_subcommand(cmd)
        except GDALError as e:
            LOGGER.error(f"Error creating VRT file: {e}")
            raise

    return vrt


RASTERIO_DATASET_PROFILE_KEYS = {
    "width",
    "height",
    "count",
    "transform",
    "crs",
    "dtype",
    "nodata",
}


def _copy_creation_profile(profile: Dict[str, Any]) -> Dict[str, Any]:
    """Return only driver creation options valid for copying a raster."""
    return {
        key: value
        for key, value in profile.items()
        if key not in RASTERIO_DATASET_PROFILE_KEYS
    }


def gdal_cachemax_env(cachemax_mb: Optional[int]) -> Dict[str, int]:
    """rasterio.Env keyword arguments that set GDAL's block cache to
    *cachemax_mb* MB (none if it is None).

    rasterio special-cases GDAL_CACHEMAX: it requires an int and passes it
    to GDALSetCacheMax64(), which takes **bytes**. GDAL's own convention
    (values below 100000 are MB) applies only to the config option, e.g.
    in a subprocess's environment. Passing the MB figure here set a cache
    of a few KB.
    """
    if cachemax_mb is None:
        return {}
    return {"GDAL_CACHEMAX": int(cachemax_mb) * 1024 * 1024}


@processify
def just_copy_geotiff(src_uri, dst_uri, profile, gdal_cachemax_mb=None):
    creation_profile = _copy_creation_profile(profile)
    env_options = {**get_gdal_env(), **gdal_cachemax_env(gdal_cachemax_mb)}
    with rasterio.Env(**env_options):
        raster_copy(
            src_uri,
            dst_uri,
            strict=False,
            **creation_profile,
        )


@retry(
    retry_on_exception=retry_on_gdal_errors,
    stop_max_attempt_number=7,
    wait_fixed=2000,
)
def run_gdal_subcommand(cmd: List[str], env: Optional[Dict] = None) -> Tuple[str, str]:
    """Run GDAL as sub command and catch common errors."""

    gdal_env = os.environ.copy()
    resolved_env = env if env is not None else get_gdal_env()
    if resolved_env:
        gdal_env.update(**resolved_env)

    LOGGER.debug(f"RUN subcommand {cmd}, using env {gdal_env}")
    p = sp.Popen(cmd, stdout=sp.PIPE, stderr=sp.PIPE, env=gdal_env)

    o_byte, e_byte = p.communicate()

    # somehow return type when running `gdalbuildvrt` is str but otherwise bytes
    try:
        o = o_byte.decode("utf-8")
        e = e_byte.decode("utf-8")
    except AttributeError:
        o = str(o_byte)
        e = str(e_byte)

    # Sometimes GDAL returns exit code 0 even though there was actually an error.
    # Raise a hard error if it is an SSL SYSCALL error, since that possibly means a
    # database connection was dropped (and so a tile rasterization might be
    # incomplete). Otherwise, log a warning, but don't raise an error.
    if p.returncode == 0:
        if "ERROR 1: SSL SYSCALL error" in e:
            raise PGConnectionInterruptedError(e)
        elif "error" in e.lower():
            LOGGER.warning(
                'Word "error" found in stderr but exit code was 0. '
                f"command: {cmd} "
                f"stderr: {e}"
            )
    # Raise an error if the exit code is non-zero.
    else:
        if p.returncode < 0:
            raise SubprocessKilledError()
        elif not e:
            raise GDALNoneTypeError(e)
        elif (
            e
            == "ERROR 15: AWS_SECRET_ACCESS_KEY and AWS_NO_SIGN_REQUEST configuration options not defined, and /root/.aws/credentials not filled\n"
        ):
            raise GDALAWSConfigError(e)
        elif "ERROR 3: Load json file" in e or "GOOGLE_APPLICATION_CREDENTIALS" in e:
            raise MissingGCSKeyError(e)
        elif "ERROR 1: SSL SYSCALL error" in e:
            raise PGConnectionInterruptedError(e)
        else:
            raise GDALError(e)

    return o, e


def get_metadata(
    uri: str, compute_stats: bool = False, compute_histogram: bool = False
) -> Metadata:
    """Compute statistics and histogram using gdalinfo.

    Parse statistics as Stats object.

    Statistics come from ``-stats`` alone: it computes exact minimum,
    maximum, mean and standard deviation in one pass. ``-mm`` would add a
    second full pass for "computed" min/max values that are not used.

    gdalinfo runs with a bounded block cache (GLOBALS.gdalinfo_cachemax_mb):
    a scan reads each block once, and GDAL's default cache (5% of RAM)
    would only add memory.
    """

    cmd: List[str] = ["gdalinfo", "-json"]

    if compute_stats:
        cmd += ["-stats"]

    if compute_histogram:
        cmd += ["-hist"]

    cmd += [uri]

    env = get_gdal_env()
    # A subprocess reads GDAL_CACHEMAX as a config option: a plain number
    # below 100000 is MB.
    env["GDAL_CACHEMAX"] = str(GLOBALS.gdalinfo_cachemax_mb)
    o, e = run_gdal_subcommand(cmd, env=env)

    meta: Dict[str, Any] = json.loads(o)
    metadata = Metadata(
        extent=(
            meta["cornerCoordinates"]["lowerLeft"][0],
            meta["cornerCoordinates"]["lowerLeft"][1],
            meta["cornerCoordinates"]["upperRight"][0],
            meta["cornerCoordinates"]["upperRight"][1],
        ),
        width=meta["size"][0],
        height=meta["size"][1],
        pixelxsize=abs(meta["geoTransform"][0]),
        pixelysize=abs(meta["geoTransform"][5]),
        crs=meta["coordinateSystem"]["wkt"],
        driver=meta["driverShortName"],
        compression=meta["metadata"]["IMAGE_STRUCTURE"].get("COMPRESSION", None),
    )

    for band in meta["bands"]:
        band_metadata = Band(
            no_data=band.get("noDataValue", None),
            data_type=DataTypeEnum(from_gdal_data_type(band["type"])),
            nbits=band["metadata"].get("IMAGE_STRUCTURE", dict()).get("NBITS", None),
            blockxsize=band["block"][0],
            blockysize=band["block"][1],
        )

        if compute_stats:
            # For some empty tiles generating stats fails
            try:
                band_metadata.stats = BandStats(
                    min=band["minimum"],
                    max=band["maximum"],
                    mean=band["mean"],
                    std_dev=band["stdDev"],
                )
            except KeyError:
                pass

        if compute_histogram:
            # For some empty tiles generating histogram fails
            try:
                band_metadata.histogram = Histogram(**band["histogram"])
            except KeyError:
                pass

        metadata.bands.append(band_metadata)

    return metadata


def _check_crs_equal(input_vrts: List[str]) -> None:
    other_crs = None
    for i, vrt in enumerate(input_vrts):
        with rasterio.open(vrt, "r") as src:
            crs = src.profile["crs"]
        if i > 0:
            assert (
                crs == other_crs
            ), f"Input layers must have same coordinate reference system. {crs} != {other_crs}"
        other_crs = crs
