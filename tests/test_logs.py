import json
import logging
from datetime import datetime
from unittest import mock

from click.testing import CliRunner

from gfw_pixetl.logs import configure_worker_logging, setup_logging


def test_setup_logging_is_idempotent_and_emits_json(monkeypatch, capsys):
    monkeypatch.setenv("PIXETL_LOG_JSON", "1")

    first = setup_logging("INFO")
    second = setup_logging("INFO")

    root = logging.getLogger()
    pixetl_handlers = [
        handler
        for handler in root.handlers
        if getattr(handler, "_pixetl_handler", False)
    ]
    assert pixetl_handlers == [second]
    assert first is not second

    logging.getLogger("pixetl.test").info("hello")
    payload = json.loads(capsys.readouterr().out.strip())

    assert payload["level"] == "INFO"
    assert payload["logger"] == "pixetl.test"
    assert payload["msg"] == "hello"
    assert payload["process"]["pid"] > 0
    # ISO 8601 with milliseconds and a UTC offset, e.g. 2026-01-01T00:00:00.123+00:00
    assert datetime.fromisoformat(payload["time"]).tzinfo is not None
    assert len(payload["time"].split("T")[1].split(".")[1]) == 3 + 6


def test_configure_worker_logging_needs_no_parent_handler():
    handler = configure_worker_logging("WARNING")

    assert isinstance(handler, logging.StreamHandler)
    assert handler in logging.getLogger().handlers
    assert getattr(handler, "_pixetl_handler") is True
    assert logging.getLogger().level == logging.WARNING


def test_setup_logging_quiets_expected_rasterio_errors():
    setup_logging()

    assert logging.getLogger("rasterio._env").level == logging.WARNING


def test_setup_logging_quiets_noisy_third_party_loggers():
    setup_logging()

    for name in ("boto3", "botocore", "s3transfer", "urllib3", "fiona", "google"):
        assert logging.getLogger(name).level == logging.WARNING


def test_pixetl_prep_configures_logging(monkeypatch):
    import gfw_pixetl.pixetl_prep as prep

    setup = mock.Mock()
    monkeypatch.setattr(prep, "setup_logging", setup)
    monkeypatch.setattr(prep, "create_geojsons", mock.Mock())

    result = CliRunner().invoke(
        prep.cli, ["s3://bucket/key", "--dataset", "d", "--version", "v1"]
    )

    assert result.exit_code == 0, result.output
    setup.assert_called_once()


def test_pixetl_loggers_follow_root_level_unless_configured(monkeypatch):
    monkeypatch.delenv("PIXETL_LOG_LEVEL", raising=False)
    monkeypatch.setenv("ENV", "dev")  # no longer implies DEBUG
    setup_logging("INFO")
    assert logging.getLogger("gfw_pixetl").level == logging.NOTSET
    assert logging.getLogger("gfw_pixetl.tiles").getEffectiveLevel() == logging.INFO
    assert logging.getLogger("boto3").getEffectiveLevel() == logging.WARNING

    monkeypatch.setenv("PIXETL_LOG_LEVEL", "debug")
    setup_logging("INFO")
    assert logging.getLogger("gfw_pixetl.tiles").isEnabledFor(logging.DEBUG)
    assert not logging.getLogger("rasterio").isEnabledFor(logging.DEBUG)

    monkeypatch.setenv("PIXETL_LOG_LEVEL", "chatty")
    setup_logging("INFO")
    assert logging.getLogger("gfw_pixetl").level == logging.NOTSET
