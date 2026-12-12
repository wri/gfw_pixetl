import json
import logging
import os
import sys
from datetime import datetime
from typing import Union

QUIET_LOGGERS = (
    "boto3",
    "botocore",
    "fiona",
    "google",
    "rasterio._env",
    "s3transfer",
    "urllib3",
)


def pixetl_log_level() -> int:
    """Level for pixetl's own loggers, from PIXETL_LOG_LEVEL.

    NOTSET (inherit the root level) when unset or not a level name.
    Spawned workers and the telemetry subprocess inherit the variable,
    so every process logs at the same level.
    """
    name = os.getenv("PIXETL_LOG_LEVEL", "").strip().upper()
    level = logging.getLevelName(name) if name else logging.NOTSET
    if not isinstance(level, int):
        print(
            f"Ignoring PIXETL_LOG_LEVEL={name!r}: not a logging level",
            file=sys.stderr,
        )
        return logging.NOTSET
    return level


class JsonOrTextFormatter(logging.Formatter):
    """CloudWatch-friendly JSON in containers, readable text when requested."""

    def __init__(self) -> None:
        super().__init__("%(asctime)s %(levelname)s %(name)s: %(message)s")

    def format(self, record: logging.LogRecord) -> str:
        if os.getenv("PIXETL_LOG_JSON", "1") == "1":
            payload = {
                "time": datetime.fromtimestamp(record.created)
                .astimezone()
                .isoformat(timespec="milliseconds"),
                "level": record.levelname,
                "logger": record.name,
                "msg": record.getMessage(),
                "process": {
                    "pid": record.process,
                    "name": record.processName,
                },
            }
            if record.exc_info:
                payload["exc_info"] = self.formatException(record.exc_info)
            return json.dumps(payload, ensure_ascii=False)
        return super().format(record)


def setup_logging(level: Union[str, int] = "INFO") -> logging.StreamHandler:
    """Configure direct stdout logging for the current process.

    Batch/CloudWatch already aggregates stdout from the container, so pixetl does
    not need a QueueListener thread in the parent process. Spawned workers call
    ``configure_worker_logging`` to install the same direct handler in their fresh
    interpreters.

    Calling this function repeatedly is idempotent: pixetl replaces only the
    handler it owns, rather than accumulating duplicates or background threads.
    Existing handlers installed by an embedding application or test runner are
    left alone.
    """
    root = logging.getLogger()

    for handler in list(root.handlers):
        if not getattr(handler, "_pixetl_handler", False):
            continue
        root.removeHandler(handler)
        try:
            handler.flush()
        except Exception:
            pass
        handler.close()

    stream = logging.StreamHandler(stream=sys.stdout)
    stream._pixetl_handler = True  # type: ignore[attr-defined]
    stream.setFormatter(JsonOrTextFormatter())
    root.addHandler(stream)
    root.setLevel(level)

    # pixetl's own modules follow the root level (INFO) unless
    # PIXETL_LOG_LEVEL says otherwise, e.g. PIXETL_LOG_LEVEL=DEBUG for one
    # run. This used to be DEBUG whenever ENV was not "production", which
    # made dev and staging logs many times larger than production's.
    # Third-party libraries stay at the root level either way.
    logging.getLogger("gfw_pixetl").setLevel(pixetl_log_level())

    # Libraries whose INFO output is per-request noise now that their
    # records reach stdout through the root logger.
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)

    return stream


def configure_worker_logging(level: Union[str, int] = "INFO") -> logging.StreamHandler:
    """Configure stdout logging in a child process that uses a fresh
    interpreter.

    Spawned pixetl workers start with a fresh interpreter and do not
    inherit the parent's logging handlers. This helper installs the
    standard pixetl stdout handler in those child entrypoints.
    """
    return setup_logging(level)
