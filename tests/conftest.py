import os
import shutil
import subprocess
from copy import deepcopy

import numpy as np
import pytest
import rasterio
from affine import Affine
from rasterio.crs import CRS
from sqlalchemy.engine import create_engine
from sqlalchemy.engine.url import URL
from sqlalchemy.sql import text

from gfw_pixetl.layers import layer_factory
from gfw_pixetl.models.pydantic import LayerModel
from gfw_pixetl.parallelpipe import Pipeline
from gfw_pixetl.pipes import RasterPipe
from gfw_pixetl.settings.globals import GLOBALS
from gfw_pixetl.tiles import Tile
from gfw_pixetl.utils.aws import get_s3_client

BUCKET = "gfw-data-lake-test"
GEOJSON_NAME = "tiles.geojson"
GEOJSON_PATH = os.path.join(os.path.dirname(__file__), "fixtures", GEOJSON_NAME)
GEOJSON_2_NAME = "world.geojson"
GEOJSON_2_PATH = os.path.join(os.path.dirname(__file__), "fixtures", GEOJSON_2_NAME)
TILE_1_NAME = "10N_010E.tif"
TILE_1_PATH = os.path.join(os.path.dirname(__file__), "fixtures", TILE_1_NAME)
TILE_2_NAME = "10N_010W.tif"
TILE_2_PATH = os.path.join(os.path.dirname(__file__), "fixtures", TILE_2_NAME)
TILE_3_NAME = "world.tif"
TILE_3_PATH = os.path.join(os.path.dirname(__file__), "fixtures", TILE_3_NAME)
TILE_4_NAME = "01N_001E.tif"
TILE_4_PATH = os.path.join(os.path.dirname(__file__), "fixtures", TILE_4_NAME)


@pytest.fixture
def in_process_pipeline(monkeypatch):
    """Execute mock-heavy pipeline unit tests in the parent process.

    Spawned workers intentionally do not inherit parent-process mocks.
    These tests exercise stage/status logic rather than multiprocessing
    itself.
    """

    def results(self):
        result = None
        for index, stage in enumerate(self):
            if index == 0:
                result = stage._target(*stage._args, **stage._kwargs)
            else:
                result = stage._target(result, *stage._args, **stage._kwargs)
        if result is not None:
            yield from result

    monkeypatch.setattr(Pipeline, "results", results)


########### World.tif
geotransform = (-180.0, 1.0, 0.0, 90.0, 0.0, -1.0)
data = np.random.randint(20, size=(180, 360)).astype("uint8")
profile = {
    "driver": "GTiff",
    "height": 180,
    "width": 360,
    "count": 1,
    "dtype": "uint8",
    "crs": CRS.from_epsg(4326),
    "transform": Affine.from_gdal(*geotransform),
}

with rasterio.open(TILE_3_PATH, "w", **profile) as dst:
    dst.write(data, 1)

############ 01N_001E.tif
geotransform = (1.0, 0.00025, 0.0, 1.0, 0.0, -0.00025)
data = np.random.randint(5, size=(4000, 4000)).astype("uint8")
profile = {
    "driver": "GTiff",
    "height": 4000,
    "width": 4000,
    "count": 1,
    "dtype": "uint8",
    "crs": CRS.from_epsg(4326),
    "transform": Affine.from_gdal(*geotransform),
    "nodata": 0,
}

with rasterio.open(TILE_4_PATH, "w", **profile) as dst:
    dst.write(data, 1)


@pytest.fixture(autouse=True, scope="session")
def copy_fixtures():
    # Upload file to mocked S3 bucket
    s3_client = get_s3_client()

    s3_client.create_bucket(Bucket=BUCKET)
    s3_client.upload_file(GEOJSON_PATH, BUCKET, GEOJSON_NAME)
    s3_client.upload_file(GEOJSON_2_PATH, BUCKET, GEOJSON_2_NAME)
    s3_client.upload_file(TILE_1_PATH, BUCKET, TILE_1_NAME)
    s3_client.upload_file(TILE_2_PATH, BUCKET, TILE_2_NAME)
    s3_client.upload_file(TILE_3_PATH, BUCKET, TILE_3_NAME)
    s3_client.upload_file(TILE_1_PATH, BUCKET, f"folder/{TILE_1_NAME}")
    s3_client.upload_file(TILE_2_PATH, BUCKET, f"folder/{TILE_2_NAME}")
    s3_client.upload_file(
        TILE_1_PATH,
        BUCKET,
        f"whrc_aboveground_biomass_stock_2000/v201911/raster/epsg-4326/10/40000/Mg_ha-1/geotiff/{TILE_1_NAME}",
    )
    s3_client.upload_file(
        TILE_1_PATH,
        BUCKET,
        f"aqueduct_erosion_risk/v201911/raster/epsg-4326/1/4000/level/geotiff/{TILE_1_NAME}",
    )

    yield

    # Delete intermediate files
    try:
        shutil.rmtree(
            os.path.join(
                os.path.dirname(__file__),
                "fixtures",
                "tmp",
                "whrc_aboveground_biomass_stock_2000",
            )
        )
    except FileNotFoundError:
        pass


@pytest.fixture(autouse=True)
def isolated_work_dir(tmp_path, monkeypatch):
    """Run each test in a pytest-owned temporary working directory.

    PixETL creates tile and source work directories relative to the
    current working directory. Isolating the cwd gives every test its
    own workspace without deleting unrelated files from the system
    temporary directory. Pytest owns the lifetime and cleanup of
    ``tmp_path``.
    """
    monkeypatch.chdir(tmp_path)
    yield tmp_path


minimal_layer_dict = {
    "dataset": "whrc_aboveground_biomass_stock_2000",
    "version": "v4",
    "pixel_meaning": "Mg_ha-1",
    "data_type": "uint16",
    "grid": "10/40000",
    "source_type": "raster",
    # "no_data": 0,
    "source_uri": [f"s3://{BUCKET}/{GEOJSON_NAME}"],
}

LAYER_DICT = {
    **minimal_layer_dict,
    "dataset": "aqueduct_erosion_risk",
    "version": "v201911",
    "pixel_meaning": "level",
    "grid": "1/4000",
    "no_data": 0,
}

SUBSET_1x1 = ["10N_010E", "11N_010E", "11N_011E"]
SUBSET_10x10 = ["10N_010E", "20N_010E", "30N_010E"]


@pytest.fixture()
def LAYER():
    layer_def = LayerModel.parse_obj(LAYER_DICT)
    yield layer_factory(layer_def)


@pytest.fixture()
def LAYER_WM():
    layer_dict_wm = deepcopy(LAYER_DICT)
    layer_dict_wm["grid"] = "zoom_14"

    yield layer_factory(LayerModel(**layer_dict_wm))


@pytest.fixture()
def LAYER_MULTI():
    layer_dict_multi = deepcopy(LAYER_DICT)
    layer_dict_multi["source_uri"] = [
        f"s3://{BUCKET}/{GEOJSON_NAME}",
        f"s3://{BUCKET}/{GEOJSON_NAME}",
    ]
    layer_dict_multi["calc"] = "A + B"

    yield layer_factory(LayerModel(**layer_dict_multi))


@pytest.fixture()
def PIPE(LAYER):
    yield RasterPipe(LAYER, SUBSET_1x1)


@pytest.fixture()
def PIPE_10x10(LAYER):
    yield RasterPipe(LAYER, SUBSET_10x10)


@pytest.fixture()
def TILE(LAYER):
    yield Tile("10N_010E", LAYER.grid, LAYER)


@pytest.fixture(scope="module")
def sample_vector_data():
    dataset = "some_dataset"
    version = "v4"

    db_url = URL.create(
        "postgresql+psycopg2",
        host=GLOBALS.db_host,
        port=GLOBALS.db_port,
        username=GLOBALS.db_username,
        password=str(GLOBALS.db_password) if GLOBALS.db_password else None,
        database=GLOBALS.db_name,
    )

    sql = text(f"CREATE SCHEMA IF NOT EXISTS {dataset};")
    with create_engine(db_url).begin() as conn:
        conn.execute(sql)

    proc_args = [
        "ogr2ogr",
        "-f",
        "PostgreSQL",
        f"PG:password={GLOBALS.db_password} host={GLOBALS.db_host} port={GLOBALS.db_port} dbname={GLOBALS.db_name} user={GLOBALS.db_username}",
        os.path.join(os.path.dirname(__file__), "fixtures", "sample_data.csv"),
        "-nln",
        f"{dataset}.{version}",
        "-t_srs",
        "EPSG:4326",
        "-s_srs",
        "EPSG:4326",
    ]
    p = subprocess.run(proc_args, capture_output=True, check=True)
    assert p.stderr == b""

    # The CSV fixture stores geom as EWKB hex, which ogr2ogr imports as text.
    # Match the production vector-table contract by converting it to a native
    # PostGIS geometry column before exercising spatial queries.
    with create_engine(db_url).begin() as conn:
        conn.execute(text(f"""
                ALTER TABLE {dataset}.{version}
                ALTER COLUMN geom
                TYPE geometry(MultiPolygon, 4326)
                USING ST_GeomFromEWKB(decode(geom, 'hex'))
                """))
        geometry_type, srid = conn.execute(text(f"""
                SELECT GeometryType(geom), ST_SRID(geom)
                FROM {dataset}.{version}
                LIMIT 1
                """)).fetchone()
        assert geometry_type == "MULTIPOLYGON"
        assert srid == 4326

    yield dataset, version

    sql = text(f"DROP TABLE IF EXISTS {dataset}.{version};")
    with create_engine(db_url).begin() as conn:
        conn.execute(sql)

    sql = text(f"DROP SCHEMA IF EXISTS {dataset};")
    with create_engine(db_url).begin() as conn:
        conn.execute(sql)
