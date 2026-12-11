import json
import subprocess
import sys
from logging import Logger
from typing import List, Optional

from gfw_pixetl import get_module_logger
from gfw_pixetl.telemetry import ReporterConfig


class ReporterManager:
    """Own the lifecycle of the dedicated telemetry subprocess.

    The reporter runs as ``python -m gfw_pixetl.telemetry`` rather than
    as a multiprocessing child. A multiprocessing ``spawn`` child re-runs
    the parent's main script (here the ``pixetl`` console-script
    wrapper), which would import the whole pixetl stack -- rasterio/GDAL,
    settings and their side effects -- into a process whose only job is
    to measure memory. A plain subprocess imports only the telemetry
    module and its small dependencies.

    Shutdown is cooperative first (SIGTERM, which the reporter handles by
    flushing and exiting), then escalates to SIGKILL if it is stuck.
    """

    def __init__(self, cfg: ReporterConfig, logger: Optional[Logger] = None):
        self.cfg = cfg
        self.log = logger or get_module_logger(__name__)
        self.proc: Optional[subprocess.Popen] = None

    def _command(self, parent_pid: int) -> List[str]:
        return [
            sys.executable,
            "-m",
            "gfw_pixetl.telemetry",
            "--parent-pid",
            str(parent_pid),
            "--config",
            json.dumps(self.cfg.__dict__),
        ]

    def start(self, parent_pid: int) -> None:
        """Start telemetry for *parent_pid*; repeated starts are idempotent.

        *parent_pid* must be this process: the reporter exits when its
        parent process changes.
        """
        if self.proc is not None and self.proc.poll() is None:
            return

        try:
            # stdout/stderr are inherited so records reach the container log.
            proc = subprocess.Popen(
                self._command(parent_pid), stdin=subprocess.DEVNULL
            )
        except Exception:
            self.proc = None
            self.log.exception("Failed to start telemetry process")
            raise

        self.proc = proc
        self.log.info("Started telemetry process with PID %s", proc.pid)

    def stop(self, timeout: float = 10.0, kill_timeout: float = 1.0) -> None:
        """Stop telemetry, escalating to SIGKILL only if SIGTERM is not
        honoured."""
        proc = self.proc
        if proc is None:
            return

        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.log.warning(
                    "Telemetry process did not stop within %.1fs; sending SIGKILL",
                    timeout,
                )
                proc.kill()
                try:
                    proc.wait(timeout=kill_timeout)
                except subprocess.TimeoutExpired:
                    self.log.error(
                        "Telemetry process is still alive after SIGKILL and "
                        "%.1fs wait",
                        kill_timeout,
                    )
                    # Keep the reference so callers can observe/retry cleanup
                    # rather than losing track of a live process.
                    return

        self.proc = None
