import logging

import numpy as np
import pytest
from rasterio.windows import Window

from gfw_pixetl.tiles.utils import transform as transform_module
from gfw_pixetl.tiles.utils.named_tuples import Destination, Layer, Source


@pytest.fixture
def fake_io(monkeypatch):
    array = np.ma.array(np.ones((1, 4, 4), dtype="uint8"))
    monkeypatch.setattr(transform_module, "read_window", lambda *a, **k: array)
    monkeypatch.setattr(transform_module, "calc", lambda arr, *a, **k: arr)
    monkeypatch.setattr(
        transform_module, "set_datatype", lambda arr, *a, **k: np.asarray(arr)
    )
    written = []
    monkeypatch.setattr(
        transform_module,
        "write_window",
        lambda tile_id, tmp_dir, uri, *a, **k: written.append(uri) or uri,
    )
    return written


def _call(**kwargs):
    destination = Destination(
        transform=None,
        crs=None,
        count=1,
        no_data=0,
        datatype="uint8",
        profile={},
        tmp_dir="tmp",
        uri="out.tif",
        write_to_separate_files=False,
    )
    extra = destination._replace(uri="extra.tif")
    return transform_module.transform(
        "10N_010E",
        Window(0, 0, 4, 4),
        Layer(input_bands=[[1]], calc_string=None),
        Source(vrt=None, crs=None),
        destination,
        additional_destinations=[extra],
        setup_seconds=0.25,
        **kwargs,
    )


def _debug_records(caplog):
    return [r for r in caplog.records if r.levelno == logging.DEBUG]


def test_one_perf_record_per_window_with_data(fake_io, monkeypatch, caplog):
    monkeypatch.setattr(transform_module, "block_has_data", lambda *a: True)
    caplog.set_level(logging.DEBUG, logger="gfw_pixetl")

    assert _call() == "out.tif"
    assert fake_io == ["out.tif", "extra.tif"]

    records = _debug_records(caplog)
    assert len(records) == 1
    message = records[0].getMessage()
    assert message.startswith("PERF window tile=10N_010E col_off=0 row_off=0")
    assert "setup_s=0.250" in message and "has_data=true" in message


def test_one_perf_record_per_empty_window(fake_io, monkeypatch, caplog):
    monkeypatch.setattr(transform_module, "block_has_data", lambda *a: False)
    caplog.set_level(logging.DEBUG, logger="gfw_pixetl")

    assert _call() is None
    assert fake_io == []
    records = _debug_records(caplog)
    assert len(records) == 1
    assert "has_data=false" in records[0].getMessage()
