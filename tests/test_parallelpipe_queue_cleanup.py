import os
import signal
import threading

import pytest

from gfw_pixetl.parallelpipe import OomKillException, stage


@stage()
def _producer():
    yield 1


@stage()
def _killed_producer():
    # Looks like an OOM kill to the watchdog, which then puts EXIT sentinels
    # and an OomKillEvent from the parent: the case that starts feeder threads.
    os.kill(os.getpid(), signal.SIGKILL)
    yield 1


def _feeder_threads():
    return [t for t in threading.enumerate() if t.name == "QueueFeederThread"]


def test_pipeline_reaps_queue_feeder_threads():
    assert list(_producer.results()) == [1]
    assert not _feeder_threads()


def test_pipeline_reaps_feeder_threads_after_watchdog_puts():
    with pytest.raises(OomKillException):
        list(_killed_producer.results())
    assert not _feeder_threads()
