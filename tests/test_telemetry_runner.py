import json
import os
import subprocess
import sys
import time
from unittest import mock

import pytest

from gfw_pixetl.telemetry import ReporterConfig
from gfw_pixetl.telemetry_runner import ReporterManager


class FakePopen:
    def __init__(self, wait_results=None, start_error=None):
        # Each entry is either None (exited) or "timeout" (still running).
        self._wait_results = list(wait_results or [None])
        self.start_error = start_error
        self.pid = 4321
        self.returncode = None
        self.args = None
        self.kwargs = None
        self.wait_calls = []
        self.terminate_calls = 0
        self.kill_calls = 0

    def __call__(self, args, **kwargs):
        if self.start_error is not None:
            raise self.start_error
        self.args = args
        self.kwargs = kwargs
        return self

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        self.wait_calls.append(timeout)
        result = self._wait_results.pop(0) if self._wait_results else None
        if result == "timeout":
            raise subprocess.TimeoutExpired("telemetry", timeout)
        self.returncode = -15
        return self.returncode

    def terminate(self):
        self.terminate_calls += 1

    def kill(self):
        self.kill_calls += 1


def make_manager(monkeypatch, *popens):
    queue = list(popens)

    def fake_popen(args, **kwargs):
        return queue.pop(0)(args, **kwargs)

    monkeypatch.setattr("gfw_pixetl.telemetry_runner.subprocess.Popen", fake_popen)
    logger = mock.Mock()
    manager = ReporterManager(ReporterConfig(emit_emf=False), logger=logger)
    return manager, logger


def test_start_runs_telemetry_module_with_parent_pid_and_config(monkeypatch):
    proc = FakePopen()
    manager, _ = make_manager(monkeypatch, proc)

    manager.start(parent_pid=1234)

    assert manager.proc is proc
    assert proc.args[:3] == [sys.executable, "-m", "gfw_pixetl.telemetry"]
    assert proc.args[proc.args.index("--parent-pid") + 1] == "1234"
    cfg = json.loads(proc.args[proc.args.index("--config") + 1])
    assert cfg["emit_emf"] is False
    assert proc.kwargs["stdin"] == subprocess.DEVNULL


def test_repeated_start_is_idempotent_while_alive(monkeypatch):
    proc = FakePopen()
    manager, _ = make_manager(monkeypatch, proc)

    manager.start(parent_pid=1234)
    manager.start(parent_pid=5678)

    assert proc.args[proc.args.index("--parent-pid") + 1] == "1234"


def test_stop_is_cooperative_when_process_exits(monkeypatch):
    proc = FakePopen(wait_results=[None])
    manager, _ = make_manager(monkeypatch, proc)
    manager.start(parent_pid=1234)

    manager.stop(timeout=7.0)

    assert proc.terminate_calls == 1
    assert proc.wait_calls == [7.0]
    assert proc.kill_calls == 0
    assert manager.proc is None


def test_stop_escalates_to_sigkill(monkeypatch):
    proc = FakePopen(wait_results=["timeout", None])
    manager, logger = make_manager(monkeypatch, proc)
    manager.start(parent_pid=1234)

    manager.stop(timeout=7.0, kill_timeout=0.5)

    assert proc.wait_calls == [7.0, 0.5]
    assert proc.terminate_calls == 1
    assert proc.kill_calls == 1
    assert manager.proc is None
    logger.warning.assert_called_once()


def test_manager_can_restart_after_stop(monkeypatch):
    first = FakePopen()
    second = FakePopen()
    manager, _ = make_manager(monkeypatch, first, second)

    manager.start(parent_pid=1234)
    manager.stop()
    manager.start(parent_pid=1234)

    assert manager.proc is second


def test_start_failure_does_not_leave_process_registered(monkeypatch):
    proc = FakePopen(start_error=OSError("exec failed"))
    manager, logger = make_manager(monkeypatch, proc)

    with pytest.raises(OSError, match="exec failed"):
        manager.start(parent_pid=1234)

    assert manager.proc is None
    logger.exception.assert_called_once()


def test_stop_retains_reference_if_process_survives_sigkill(monkeypatch):
    proc = FakePopen(wait_results=["timeout", "timeout"])
    manager, logger = make_manager(monkeypatch, proc)
    manager.start(parent_pid=1234)

    manager.stop(timeout=1.0, kill_timeout=1.0)

    assert manager.proc is proc
    logger.error.assert_called_once()


def test_telemetry_module_does_not_import_the_pixetl_stack():
    """The reporter process must stay small: no GDAL, settings or
    pipeline."""
    result = subprocess.run(
        [sys.executable, "-X", "importtime", "-m", "gfw_pixetl.telemetry", "--help"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    imported = {
        line.split("|")[-1].strip()
        for line in result.stderr.splitlines()
        if line.startswith("import time:")
    }
    for heavy in ("rasterio", "pyproj", "gfw_pixetl.settings", "gfw_pixetl.pixetl"):
        assert not any(name.startswith(heavy) for name in imported), heavy


def test_real_reporter_process_starts_and_stops_on_sigterm():
    manager = ReporterManager(ReporterConfig(interval=0.2, emit_emf=False))
    manager.start(parent_pid=os.getpid())
    proc = manager.proc
    assert proc is not None
    time.sleep(1.0)
    assert proc.poll() is None

    manager.stop(timeout=10.0)

    assert manager.proc is None
    assert proc.returncode == 0
