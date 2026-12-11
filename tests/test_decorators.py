import os
import signal
from concurrent.futures import ProcessPoolExecutor
from time import sleep

import pytest

from gfw_pixetl.decorators import SubprocessKilledError, processify


class SomeException(Exception):
    pass


@processify
def sleeper_proc(seconds):
    # print("Hi! I'm a sleeper process!")
    sleep(seconds)
    # print("I ran to completion!")
    return 42


@processify
def exception_proc():
    # print("Hi! I'm an exception-raising process!")
    raise SomeException("Boom!")


@processify
def terminating_proc():
    # print("Hi! I'm a self-terminating process!")
    os.kill(os.getpid(), signal.SIGTERM)


def test_normal_exit():
    ret_val = sleeper_proc(3)
    assert ret_val == 42


def test_exception_proc():
    with pytest.raises(SomeException):
        _ = exception_proc()


def test_terminating_proc():
    # Test in a future so if it DOESN'T work we don't have to
    # wait forever (i.e. pytest's timeout) to find out
    with ProcessPoolExecutor(max_workers=1) as executor:
        future = executor.submit(terminating_proc)
        try:
            _ = future.result(timeout=2)
        except SubprocessKilledError:
            pass
        else:
            pytest.fail("Processify never returned")


def test_processify_reaps_queue_feeder_thread():
    import threading

    assert sleeper_proc(0) == 42
    assert not any(t.name == "QueueFeederThread" for t in threading.enumerate())


class UnpicklableError(Exception):
    def __init__(self, message, handle):
        super().__init__(message)
        self.handle = handle

    def __reduce__(self):
        raise TypeError("cannot pickle this exception")


@processify
def unpicklable_exception_proc():
    raise UnpicklableError("bad thing", object())


@processify
def big_result_proc():
    return "x" * (1024 * 1024)


@processify
def exit_nonzero_proc():
    os._exit(3)


def test_exception_carries_child_traceback():
    with pytest.raises(SomeException) as excinfo:
        exception_proc()
    notes = "".join(getattr(excinfo.value, "__notes__", []))
    assert "Traceback from child process" in notes
    assert "exception_proc" in notes


def test_unpicklable_exception_is_reported():
    from gfw_pixetl.decorators import WorkerProcessError

    with pytest.raises(WorkerProcessError, match="UnpicklableError: bad thing"):
        unpicklable_exception_proc()


def test_result_larger_than_pipe_buffer():
    assert len(big_result_proc()) == 1024 * 1024


def test_nonzero_exit_is_not_reported_as_killed():
    from gfw_pixetl.decorators import WorkerProcessError

    with pytest.raises(WorkerProcessError, match="exited with code 3"):
        exit_nonzero_proc()
