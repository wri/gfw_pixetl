from typing import List
from unittest import mock

from gfw_pixetl.grids import LatLngGrid, grid_factory
from gfw_pixetl.layers import VectorSrcLayer, layer_factory
from gfw_pixetl.memory_admission import GIB
from gfw_pixetl.models.pydantic import LayerModel
from gfw_pixetl.pipes import VectorPipe
from gfw_pixetl.settings.globals import GLOBALS
from gfw_pixetl.tiles import VectorSrcTile
from tests.utils import get_subset_tile_ids

base_vector_layer_dict = {
    "dataset": "some_dataset",
    "version": "v4",
    "grid": "1/4000",
    "pixel_meaning": "gfw_fid",
    "source_type": "vector",
    "no_data": 0,
    "data_type": "uint32",
}

layer: VectorSrcLayer = layer_factory(LayerModel.parse_obj(base_vector_layer_dict))
some_grid: LatLngGrid = grid_factory("1/4000")

SUBSET_1x1_IDS: List[str] = get_subset_tile_ids(some_grid, 10, 55, 5)
SUBSET_1x1_TILES: List[VectorSrcTile] = [
    VectorSrcTile(tile_id, some_grid, layer) for tile_id in SUBSET_1x1_IDS
]


def test_create_tiles_with_data(sample_vector_data, in_process_pipeline):
    # Mock get_grid_tiles (not collect_tiles) so collect_tiles() actually
    # runs its real filtering -- including the DB intersects check -- against
    # a small, manageable subset instead of generating the zillion tiles in
    # this grid. _build_pipe() must not repeat that filtering (see
    # vector_pipe.py), so this exercises the real end-to-end classification.
    with mock.patch.object(
        VectorPipe, "get_grid_tiles", return_value=set(SUBSET_1x1_TILES)
    ):
        pipe: VectorPipe = VectorPipe(layer, SUBSET_1x1_IDS)

        tiles, skipped_tiles, failed_tiles, existing_tiles = pipe.create_tiles(
            overwrite=False
        )
    assert len(tiles) == 1
    assert len(skipped_tiles) == 24  # 25 in subset, minus 1 with data
    assert len(failed_tiles) == 0
    assert len(existing_tiles) == 0


def test_rasterize_reservation_is_affine_in_raw_array_size():
    pipe = VectorPipe(layer)
    raw_bytes = some_grid.cols * some_grid.rows * 4  # uint32, one band

    expected = int(
        GLOBALS.vector_rasterize_reservation_base_gib * GIB
        + raw_bytes * GLOBALS.vector_rasterize_reservation_scale_factor
    )

    assert pipe._rasterize_reservation_bytes() == expected


def test_rasterize_reservation_manual_override(monkeypatch):
    monkeypatch.setattr(GLOBALS, "vector_rasterize_reservation_gib", 3.0)

    assert VectorPipe(layer)._rasterize_reservation_bytes() == 3 * GIB


def test_rasterize_reservation_never_below_floor(monkeypatch):
    monkeypatch.setattr(GLOBALS, "vector_rasterize_reservation_base_gib", 0.0)
    monkeypatch.setattr(GLOBALS, "vector_rasterize_reservation_scale_factor", 0.0)
    monkeypatch.setattr(GLOBALS, "vector_rasterize_reservation_floor_gib", 0.5)

    assert VectorPipe(layer)._rasterize_reservation_bytes() == GIB // 2


def test_create_tiles_front_loads_complex_tiles():
    simple, complex_, medium = (
        VectorSrcTile(tile_id, some_grid, layer) for tile_id in SUBSET_1x1_IDS[:3]
    )
    simple.complexity_score = 1
    complex_.complexity_score = 100
    medium.complexity_score = 10
    pipe = VectorPipe(layer)
    pipe.tiles_to_process = 3
    built = []

    def build_pipe(tiles, workers):
        built.extend(tiles)

    with (
        mock.patch.object(
            VectorPipe, "collect_tiles", return_value=[simple, complex_, medium]
        ),
        mock.patch.object(VectorPipe, "_build_pipe", side_effect=build_pipe),
        mock.patch.object(VectorPipe, "_process_pipe", return_value=([], [], [], [])),
    ):
        pipe.create_tiles(overwrite=False)

    assert built == [complex_, medium, simple]


def test_statement_timeout_fails_only_that_tile():
    import pytest
    from psycopg2.errors import QueryCanceled
    from sqlalchemy.exc import OperationalError

    from gfw_pixetl.pipes.vector_pipe import _fail_tile_on_statement_timeout

    tile = VectorSrcTile(SUBSET_1x1_IDS[0], some_grid, layer)
    timeout = OperationalError(
        "select ...", {}, QueryCanceled("canceling statement due to statement timeout")
    )
    _fail_tile_on_statement_timeout(tile, timeout, "source check")
    assert tile.status == "failed (source check timed out)"

    other = VectorSrcTile(SUBSET_1x1_IDS[1], some_grid, layer)
    refused = OperationalError("select ...", {}, Exception("Connection refused"))
    with pytest.raises(OperationalError):
        _fail_tile_on_statement_timeout(other, refused, "source check")
    assert other.status == "pending"


def test_vector_admission_uses_configured_stats_reservation(monkeypatch):
    monkeypatch.setattr(GLOBALS, "raster_stats_reservation_gib", 6.0)
    configured = {}

    def fake_configure(**kwargs):
        configured.update(kwargs)

    with mock.patch(
        "gfw_pixetl.pipes.vector_pipe.MEMORY_ADMISSION.configure",
        side_effect=fake_configure,
    ):
        VectorPipe(layer)._build_pipe([], 1)

    assert configured["stats_reservation_bytes"] == 6 * GIB


def test_rasterize_releases_reservation_before_postprocessing(monkeypatch):
    tile = VectorSrcTile(SUBSET_1x1_IDS[0], some_grid, layer)
    calls = []

    monkeypatch.setattr(
        "gfw_pixetl.tiles.vector_src_tile.run_gdal_subcommand",
        lambda cmd, env=None: calls.append("rasterize"),
    )
    monkeypatch.setattr(
        "gfw_pixetl.tiles.vector_src_tile.MEMORY_ADMISSION.release_tile",
        lambda: calls.append("release"),
    )
    monkeypatch.setattr(tile, "set_local_dst", lambda fmt: None)
    monkeypatch.setattr(tile, "postprocessing", lambda: calls.append("postprocess"))

    tile.rasterize()

    assert calls == ["rasterize", "release", "postprocess"]
