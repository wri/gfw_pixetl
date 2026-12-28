import os
from copy import deepcopy
from math import isclose

import numpy as np
import pytest
import rasterio
from rasterio.enums import ColorInterp

from gfw_pixetl import get_module_logger, layers
from gfw_pixetl.layers import layer_factory
from gfw_pixetl.models.enums import PhotometricType
from gfw_pixetl.models.pydantic import LayerModel
from gfw_pixetl.settings.gdal import GDAL_ENV
from gfw_pixetl.tiles import RasterSrcTile
from tests.conftest import BUCKET, GEOJSON_2_NAME, LAYER_DICT

LOGGER = get_module_logger(__name__)


def test_src_tile_intersects(LAYER):
    assert isinstance(LAYER, layers.RasterSrcLayer)

    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    assert tile.within()


def test_src_tile_intersects_wm(LAYER_WM):
    assert isinstance(LAYER_WM, layers.RasterSrcLayer)

    tile = RasterSrcTile("030R_034C", LAYER_WM.grid, LAYER_WM)
    assert tile.within()

    tile = RasterSrcTile("010R_014C", LAYER_WM.grid, LAYER_WM)
    assert not tile.within()


def test_transform_final(LAYER):
    assert isinstance(LAYER, layers.RasterSrcLayer)
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    assert tile.dst[tile.default_format].crs == tile.grid.crs

    with rasterio.Env(**GDAL_ENV), rasterio.open(tile.src.uri) as tile_src:
        window = rasterio.windows.from_bounds(
            10, 9, 11, 10, transform=tile_src.transform
        )
        input = tile_src.read(1, window=window)

    tile.transform()

    LOGGER.debug(tile.local_dst[tile.default_format].uri)
    with (
        rasterio.Env(**GDAL_ENV),
        rasterio.open(tile.local_dst[tile.default_format].uri) as src,
    ):
        src_profile = src.profile
        output = src.read(1)

    LOGGER.debug(src_profile)

    assert input.shape == output.shape
    np.testing.assert_array_equal(input, output)

    assert src_profile["blockxsize"] == LAYER.grid.blockxsize
    assert src_profile["blockysize"] == LAYER.grid.blockysize
    assert src_profile["compress"].lower() == LAYER.dst_profile["compress"].lower()
    assert src_profile["count"] == 1
    assert src_profile["crs"].to_epsg() == LAYER.grid.crs.to_epsg()
    assert src_profile["driver"] == "GTiff"
    assert src_profile["dtype"] == LAYER.dst_profile["dtype"]
    assert src_profile["height"] == LAYER.grid.cols
    assert src_profile["interleave"] == "band"
    assert src_profile["nodata"] == LAYER.dst_profile["nodata"]
    assert src_profile["tiled"] is True
    assert src_profile["width"] == LAYER.grid.rows
    # assert src_profile["nbits"] == nbits # Not exposed in rasterio API

    assert not hasattr(src_profile, "compress")

    os.remove(tile.local_dst[tile.default_format].uri)


def test_transform_writes_both_geotiff_formats_directly(LAYER, monkeypatch):
    """Raster source windows produce both final TIFFs without CreateCopy."""
    assert isinstance(LAYER, layers.RasterSrcLayer)
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)

    def fail_if_copied(*args, **kwargs):
        raise AssertionError(
            "raster-source transform must not run full-raster CreateCopy"
        )

    monkeypatch.setattr("gfw_pixetl.tiles.tile._copy_geotiff_spawned", fail_if_copied)

    tile.transform()

    assert set(tile.local_dst) == {"geotiff", "gdal-geotiff"}
    geotiff_uri = tile.local_dst["geotiff"].uri
    gdal_geotiff_uri = tile.local_dst["gdal-geotiff"].uri

    with (
        rasterio.Env(**GDAL_ENV),
        rasterio.open(geotiff_uri) as geotiff,
        rasterio.open(gdal_geotiff_uri) as gdal_geotiff,
    ):
        np.testing.assert_array_equal(geotiff.read(), gdal_geotiff.read())
        assert geotiff.crs == gdal_geotiff.crs
        assert geotiff.transform == gdal_geotiff.transform
        assert geotiff.width == gdal_geotiff.width
        assert geotiff.height == gdal_geotiff.height
        assert geotiff.count == gdal_geotiff.count
        assert geotiff.dtypes == gdal_geotiff.dtypes
        assert geotiff.nodatavals == gdal_geotiff.nodatavals
        assert geotiff.block_shapes == gdal_geotiff.block_shapes
        assert geotiff.compression.value.lower() == "deflate"
        assert (
            gdal_geotiff.compression.value.lower()
            == LAYER.dst_profile["compress"].lower()
        )
        assert gdal_geotiff.profile["interleave"] == "band"

    os.remove(geotiff_uri)
    os.remove(gdal_geotiff_uri)


def test_transform_final_wm():
    layer_dict_wm = deepcopy(LAYER_DICT)
    layer_dict_wm["grid"] = "zoom_0"
    layer_dict_wm["source_uri"] = [f"s3://{BUCKET}/{GEOJSON_2_NAME}"]

    layer_wm = layers.layer_factory(LayerModel(**layer_dict_wm))

    assert isinstance(layer_wm, layers.RasterSrcLayer)
    tile = RasterSrcTile("000R_000C", layer_wm.grid, layer_wm)

    assert tile.dst[tile.default_format].crs == tile.grid.crs
    tile.transform()

    LOGGER.debug(tile.local_dst[tile.default_format].uri)
    with (
        rasterio.Env(**GDAL_ENV),
        rasterio.open(tile.local_dst[tile.default_format].uri) as src,
    ):
        src_profile = src.profile
        output = src.read(1)

    LOGGER.debug(src_profile)

    assert output.shape == (256, 256)

    assert src_profile["blockxsize"] == layer_wm.grid.blockxsize
    assert src_profile["blockysize"] == layer_wm.grid.blockysize
    assert src_profile["compress"].lower() == layer_wm.dst_profile["compress"].lower()
    assert src_profile["count"] == 1
    assert src_profile["crs"].to_epsg() == layer_wm.grid.crs.to_epsg()
    assert src_profile["driver"] == "GTiff"
    assert src_profile["dtype"] == layer_wm.dst_profile["dtype"]
    assert src_profile["height"] == layer_wm.grid.cols
    assert src_profile["interleave"] == "band"
    assert src_profile["nodata"] == layer_wm.dst_profile["nodata"]
    assert src_profile.get("tiled") or (
        src_profile["blockxsize"] == layer_wm.grid.blockxsize
        and src_profile["blockysize"] == layer_wm.grid.blockysize
    )
    assert src_profile["width"] == layer_wm.grid.rows
    # assert src_profile["nbits"] == nbits # Not exposed in rasterio API

    assert not hasattr(src_profile, "compress")

    os.remove(tile.local_dst[tile.default_format].uri)


def test_transform_final_multi_in(LAYER_MULTI, LAYER):
    assert isinstance(LAYER_MULTI, layers.RasterSrcLayer)
    tile = RasterSrcTile("10N_010E", LAYER_MULTI.grid, LAYER_MULTI)
    assert tile.dst[tile.default_format].crs == tile.grid.crs

    with rasterio.Env(**GDAL_ENV), rasterio.open(tile.src.uri) as tile_src:
        assert tile_src.profile["count"] == 2
        window = rasterio.windows.from_bounds(
            10, 9, 11, 10, transform=tile_src.transform
        )
        input = tile_src.read(window=window)

    assert input.shape == (2, 4000, 4000)

    tile.transform()

    LOGGER.debug(tile.local_dst[tile.default_format].uri)

    with (
        rasterio.Env(**GDAL_ENV),
        rasterio.open(tile.local_dst[tile.default_format].uri) as src,
    ):
        src_profile = src.profile
        output = src.read()

    LOGGER.debug(src_profile)

    assert output.shape == (1, 4000, 4000)

    np.testing.assert_array_equal(input[0] + input[1], output[0])

    assert src_profile["blockxsize"] == LAYER.grid.blockxsize
    assert src_profile["blockysize"] == LAYER.grid.blockysize
    assert src_profile["compress"].lower() == LAYER.dst_profile["compress"].lower()
    assert src_profile["count"] == 1
    assert src_profile["crs"].to_epsg() == LAYER.grid.crs.to_epsg()
    assert src_profile["driver"] == "GTiff"
    assert src_profile["dtype"] == LAYER.dst_profile["dtype"]
    assert src_profile["height"] == LAYER.grid.cols
    assert src_profile["interleave"] == "band"
    assert src_profile["nodata"] == LAYER.dst_profile["nodata"]
    assert src_profile["tiled"] is True
    assert src_profile["width"] == LAYER.grid.rows
    # assert src_profile["nbits"] == nbits # Not exposed in rasterio API

    assert not hasattr(src_profile, "compress")

    os.remove(tile.local_dst[tile.default_format].uri)


def test_transform_final_multi_out(LAYER_MULTI, LAYER):
    assert isinstance(LAYER_MULTI, layers.RasterSrcLayer)
    LAYER_MULTI.calc = "np.ma.array([A, B, A+B])"
    LAYER_MULTI.band_count = 3
    LAYER_MULTI.photometric = PhotometricType.rgb

    tile = RasterSrcTile("10N_010E", LAYER_MULTI.grid, LAYER_MULTI)
    assert tile.dst[tile.default_format].crs == tile.grid.crs

    with rasterio.Env(**GDAL_ENV), rasterio.open(tile.src.uri) as tile_src:
        assert tile_src.profile["count"] == 2
        window = rasterio.windows.from_bounds(
            10, 9, 11, 10, transform=tile_src.transform
        )
        input = tile_src.read(window=window)
    assert input.shape == (2, 4000, 4000)

    tile.transform()

    LOGGER.debug(tile.local_dst[tile.default_format].uri)
    with (
        rasterio.Env(**GDAL_ENV),
        rasterio.open(tile.local_dst[tile.default_format].uri) as src,
    ):
        src_profile = src.profile
        output = src.read()
        colorinterp = src.colorinterp

    LOGGER.debug(src_profile)

    assert output.shape == (3, 4000, 4000)
    np.testing.assert_array_equal(input[0], output[0])
    np.testing.assert_array_equal(input[1], output[1])
    np.testing.assert_array_equal(input[0] + input[1], output[2])

    assert src_profile["blockxsize"] == LAYER.grid.blockxsize
    assert src_profile["blockysize"] == LAYER.grid.blockysize
    assert src_profile["compress"].lower() == LAYER.dst_profile["compress"].lower()
    assert src_profile["count"] == 3
    assert src_profile["crs"].to_epsg() == LAYER.grid.crs.to_epsg()
    assert src_profile["driver"] == "GTiff"
    assert src_profile["dtype"] == LAYER.dst_profile["dtype"]
    assert src_profile["height"] == LAYER.grid.cols
    assert src_profile["interleave"] == "pixel"
    assert src_profile["nodata"] == LAYER.dst_profile["nodata"]
    assert src_profile["tiled"] is True
    assert src_profile["width"] == LAYER.grid.rows
    assert colorinterp == (ColorInterp.red, ColorInterp.green, ColorInterp.blue)
    # assert src_profile["nbits"] == nbits # Not exposed in rasterio API

    assert not hasattr(src_profile, "compress")

    os.remove(tile.local_dst[tile.default_format].uri)


def test__snap_coordinates(LAYER):
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)

    lat = 9.777
    lng = 10.111
    top, left = tile.grid.snap_coordinates(lat, lng)
    assert isclose(top, lat)
    assert isclose(left, lng)

    lat = 9.7777
    lng = 10.1117
    top, left = tile.grid.snap_coordinates(lat, lng)
    assert isclose(top, 9.77775)
    assert isclose(left, 10.1115)


def test__vrt_transform(LAYER):
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)

    transform, width, height = tile._vrt_transform(9.1, 9.1, 9.2, 9.2)

    assert transform.almost_equals(rasterio.Affine(0.00025, 0, 9.1, 0, -0.00025, 9.2))
    assert isclose(width, 400)
    assert isclose(height, 400)


def test_download_files():
    expected_source_file_location = os.path.join(
        os.getcwd(), "input", "source0", "gfw-data-lake-test", "10N_010E.tif"
    )
    try:
        os.remove(expected_source_file_location)
    except FileNotFoundError:
        pass

    assert not os.path.isfile(expected_source_file_location)

    layer_def = LayerModel.parse_obj(LAYER_DICT)
    layer = layer_factory(layer_def)

    assert os.path.isfile(expected_source_file_location)

    expected_link_location = os.path.join(
        os.getcwd(),
        "10N_010E",
        "input",
        "source0",
        "gfw-data-lake-test",
        "10N_010E.tif",
    )
    assert not os.path.isfile(expected_link_location)

    rst = RasterSrcTile("10N_010E", layer.grid, layer)
    print(f"Here's src! {rst.src}")

    assert os.path.isfile(expected_link_location)


def test__block_byte_size_single(LAYER):
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    assert tile._block_byte_size() == 1 * 2 * 400 * 400


def test__block_byte_size_multi(LAYER_MULTI):
    tile = RasterSrcTile("10N_010E", LAYER_MULTI.grid, LAYER_MULTI)
    assert tile._block_byte_size() == 2 * 2 * 400 * 400


class _UnpicklableWindowError(Exception):
    def __reduce__(self):
        raise TypeError("cannot pickle this exception")


class _FailingWindowTile:
    def _transform_window_in_current_process(self, window, on_progress=None):
        raise _UnpicklableWindowError("window exploded")


def test_window_worker_reports_unpicklable_errors_with_traceback():
    import queue as queue_module

    import dill
    from rasterio.windows import Window

    from gfw_pixetl.decorators import WorkerProcessError
    from gfw_pixetl.tiles.raster_src_tile import _persistent_window_worker

    results = queue_module.Queue()
    commands = queue_module.Queue()
    _persistent_window_worker(
        results, commands, dill.dumps(_FailingWindowTile()), [Window(0, 0, 1, 1)]
    )

    kind, window_index, (exc, child_traceback) = results.get_nowait()
    assert (kind, window_index) == ("error", 0)
    assert isinstance(exc, WorkerProcessError)
    assert "window exploded" in str(exc)
    assert "_transform_window_in_current_process" in child_traceback


def test_tile_is_rerun_when_window_worker_is_killed(LAYER, monkeypatch):
    from gfw_pixetl.decorators import SubprocessKilledError
    from gfw_pixetl.settings.globals import GLOBALS

    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    outcomes = [SubprocessKilledError("killed by SIGKILL"), True]

    def fake_process_windows():
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(tile, "_process_windows", fake_process_windows)
    monkeypatch.setattr(GLOBALS, "raster_tile_kill_retries", 1)
    assert tile._process_windows_with_kill_retries() is True

    outcomes[:] = [SubprocessKilledError("killed by SIGKILL")] * 2
    with pytest.raises(SubprocessKilledError):
        tile._process_windows_with_kill_retries()


def _gdal_cache_max_bytes():
    """GDAL's current block-cache limit, from the libgdal rasterio loaded."""
    import ctypes
    import glob

    libdir = os.path.join(os.path.dirname(rasterio.__file__), "..", "rasterio.libs")
    candidates = glob.glob(os.path.join(libdir, "libgdal*.so*"))
    if not candidates:
        pytest.skip("rasterio's bundled libgdal not found")
    gdal = ctypes.CDLL(candidates[0])
    gdal.GDALGetCacheMax64.restype = ctypes.c_int64
    return gdal.GDALGetCacheMax64()


def test_gdal_cachemax_env_is_in_bytes():
    from gfw_pixetl.utils.gdal import gdal_cachemax_env

    assert gdal_cachemax_env(None) == {}
    assert gdal_cachemax_env(512) == {"GDAL_CACHEMAX": 512 * 1024 * 1024}
    with rasterio.Env(**gdal_cachemax_env(512)):
        assert _gdal_cache_max_bytes() == 512 * 1024 * 1024


def test_window_work_runs_under_the_cache_bound(LAYER, monkeypatch):
    import gfw_pixetl.tiles.raster_src_tile as raster_src_tile

    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    tile.gdal_cachemax_mb = 768
    window = tile.windows()[0]
    seen = {}

    def fake_transform(*args, **kwargs):
        seen["cache"] = _gdal_cache_max_bytes()

    monkeypatch.setattr(raster_src_tile, "transform", fake_transform)
    tile._transform_window_in_current_process(window)

    assert seen["cache"] == 768 * 1024 * 1024


def test_window_worker_uses_configured_gdal_threads(LAYER, monkeypatch):
    import gfw_pixetl.tiles.raster_src_tile as raster_src_tile
    from gfw_pixetl.settings.globals import GLOBALS

    monkeypatch.setattr(GLOBALS, "raster_tile_gdal_threads", 3)
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    window = tile.windows()[0]

    src, vrt = tile._src_to_vrt()
    try:
        assert vrt.warp_extras["NUM_THREADS"] == "3"
    finally:
        vrt.close()
        src.close()

    seen = {}

    def fake_transform(*args, **kwargs):
        seen["threads"] = rasterio.env.getenv().get("GDAL_NUM_THREADS")

    monkeypatch.setattr(raster_src_tile, "transform", fake_transform)
    tile._transform_window_in_current_process(window)
    assert seen["threads"] == "3"


def test_threaded_transform_matches_single_threaded(LAYER, monkeypatch):
    # Same pixels whichever thread count GDAL uses.
    from gfw_pixetl.settings.globals import GLOBALS

    outputs = {}
    for threads in (1, 2):
        monkeypatch.setattr(GLOBALS, "raster_tile_gdal_threads", threads)
        tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
        for window in tile.windows():
            tile._transform_window_in_current_process(window)
        with rasterio.open(tile.get_local_dst_uri(tile.default_format)) as dst:
            outputs[threads] = dst.read()
        tile.remove_work_dir()

    np.testing.assert_array_equal(outputs[1], outputs[2])


def test_postprocessing_scans_stats_once_for_all_formats(LAYER, monkeypatch):
    """Both output formats hold the same pixels: one stats scan serves both."""
    import gfw_pixetl.sources as sources
    from gfw_pixetl.utils.gdal import get_metadata

    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    monkeypatch.setattr(tile.layer, "compute_stats", True)
    scans = []

    def spy(uri, compute_stats=False, compute_histogram=False):
        if compute_stats or compute_histogram:
            scans.append(uri)
        return get_metadata(uri, compute_stats, compute_histogram)

    monkeypatch.setattr(sources, "get_metadata", spy)

    tile.transform()

    assert scans == [tile.local_dst[tile.default_format].uri]
    geotiff_band = tile.metadata["geotiff"]["bands"][0]
    gdal_geotiff_band = tile.metadata["gdal-geotiff"]["bands"][0]
    assert geotiff_band["stats"] is not None
    assert gdal_geotiff_band["stats"] == geotiff_band["stats"]
    # The copied statistics are what a scan of the other file would give.
    direct = get_metadata(tile.local_dst["gdal-geotiff"].uri, True).dict()
    assert direct["bands"][0]["stats"] == gdal_geotiff_band["stats"]
    # Structural metadata still comes from each file.
    assert tile.metadata["gdal-geotiff"]["compression"] == direct["compression"]

    for dst_format in tile.local_dst:
        os.remove(tile.local_dst[dst_format].uri)


def test_copy_band_summaries_copies_stats_and_histogram_per_band():
    from gfw_pixetl.tiles.tile import copy_band_summaries

    structural = {"compression": "LZW", "bands": [{"stats": None}, {"stats": None}]}
    scanned = {
        "compression": "DEFLATE",
        "bands": [
            {"stats": {"min": 1}, "histogram": {"count": 2}},
            {"stats": {"min": 5}, "histogram": None},
        ],
    }

    result = copy_band_summaries(structural, scanned)

    assert result["compression"] == "LZW"
    assert result["bands"][0] == {"stats": {"min": 1}, "histogram": {"count": 2}}
    assert result["bands"][1] == {"stats": {"min": 5}}


def test_window_reports_progress_as_its_memory_becomes_resident(LAYER):
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    window = tile.windows()[0]
    events = []

    tile._transform_window_in_current_process(
        window, on_progress=lambda phase, nbytes=0: events.append((phase, nbytes))
    )

    assert [phase for phase, _ in events] == ["read", "computed"]
    read_bytes = events[0][1]
    # At least the data array of every input band, as read.
    pixels = int(window.width) * int(window.height)
    assert read_bytes >= pixels * len(LAYER.input_bands)

    for dst_format in tile.local_dst:
        os.remove(tile.local_dst[dst_format].uri)


def test_window_reservation_is_released_as_the_window_progresses(LAYER, monkeypatch):
    """A window's reservation shrinks while it runs, instead of being held on
    top of the memory it has already allocated."""
    from gfw_pixetl.memory_admission import MEMORY_ADMISSION

    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    reservation = tile._window_reservation_bytes()
    log = []
    monkeypatch.setattr(
        MEMORY_ADMISSION,
        "acquire_window",
        lambda tile_id, index, size=None: log.append(("acquire", index, size)),
    )
    monkeypatch.setattr(
        MEMORY_ADMISSION,
        "release_window",
        lambda size=None: log.append(("release", size)),
    )

    assert tile._process_windows_sequential() is True

    acquired = sum(entry[2] for entry in log if entry[0] == "acquire")
    released = sum(entry[1] for entry in log if entry[0] == "release")
    assert acquired == released
    windows = sum(1 for entry in log if entry[0] == "acquire")
    assert windows == len(tile.windows())
    # Each window with data releases in two steps (after its read, then
    # after its calc), not in one lump when it finishes.
    releases = [entry[1] for entry in log if entry[0] == "release"]
    assert len(releases) > windows
    assert all(0 < size <= reservation for size in releases)

    for dst_format in tile.local_dst:
        os.remove(tile.local_dst[dst_format].uri)


class _ThreadReportingTile:
    gdal_threads = 1

    def _transform_window_in_current_process(self, window, on_progress=None):
        # The window's "result" is the thread count it ran with.
        return self.gdal_threads


def test_window_worker_applies_thread_count_sent_with_each_window():
    import queue as queue_module

    import dill
    from rasterio.windows import Window

    from gfw_pixetl.tiles.raster_src_tile import _persistent_window_worker

    results = queue_module.Queue()
    commands = queue_module.Queue()
    commands.put(("continue", 3))
    commands.put(("continue", 1))
    commands.put("stop")

    _persistent_window_worker(
        results,
        commands,
        dill.dumps(_ThreadReportingTile()),
        [Window(0, 0, 1, 1)] * 3,
        4,
    )

    seen = [results.get_nowait()[2] for _ in range(3)]
    assert seen == [4, 3, 1]


@pytest.mark.parametrize(
    "active, expected", [(48, 1), (24, 2), (20, 2), (12, 4), (3, 4), (1, 4)]
)
def test_window_gdal_threads_spread_vcpus_over_active_tiles(
    LAYER, monkeypatch, active, expected
):
    import gfw_pixetl.settings.globals as globals_module
    from gfw_pixetl.memory_admission import MEMORY_ADMISSION
    from gfw_pixetl.settings.globals import GLOBALS

    monkeypatch.setattr(globals_module, "available_cpu_count", lambda: 48)
    monkeypatch.setattr(GLOBALS, "raster_tile_gdal_threads", None)
    monkeypatch.setattr(GLOBALS, "raster_tile_gdal_threads_max", 4)
    monkeypatch.setattr(GLOBALS, "allocated_vcpus", None)
    monkeypatch.setattr(MEMORY_ADMISSION, "active_tile_count", lambda: active)
    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)

    assert tile._window_gdal_threads() == expected


def test_window_gdal_threads_keeps_fixed_or_static_setting(LAYER, monkeypatch):
    from gfw_pixetl.memory_admission import MEMORY_ADMISSION
    from gfw_pixetl.settings.globals import GLOBALS

    tile = RasterSrcTile("10N_010E", LAYER.grid, LAYER)
    tile.gdal_threads = 2

    # Admission off: no live count, so the pipe's static choice stands.
    monkeypatch.setattr(GLOBALS, "raster_tile_gdal_threads", None)
    monkeypatch.setattr(MEMORY_ADMISSION, "active_tile_count", lambda: None)
    assert tile._window_gdal_threads() == 2

    # An explicit RASTER_TILE_GDAL_THREADS always wins.
    monkeypatch.setattr(GLOBALS, "raster_tile_gdal_threads", 3)
    monkeypatch.setattr(MEMORY_ADMISSION, "active_tile_count", lambda: 1)
    assert tile._window_gdal_threads() == 3
