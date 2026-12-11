import multiprocessing as mp
import pickle
import signal
import traceback
from functools import cached_property, wraps
from multiprocessing.connection import wait

import dill


class SubprocessKilledError(Exception):
    """A child process was killed by a signal (typically the OOM killer)."""


class WorkerProcessError(Exception):
    """A child process failed without a usable exception of its own.

    Raised when the child exits non-zero without reporting a result, or
    when the exception it raised cannot be pickled back to the parent.
    """


def picklable_exception(exc: BaseException) -> BaseException:
    """Return *exc* if it survives a pickle round trip, else a stand-in.

    ``multiprocessing`` queues pickle items in a background feeder
    thread; an exception that cannot be pickled is dropped there with
    only a message on stderr, and the parent never hears about it.
    Checking here keeps the failure reportable.
    """
    try:
        pickle.loads(pickle.dumps(exc))
        return exc
    except Exception:
        return WorkerProcessError(f"{type(exc).__qualname__}: {exc}")


def with_child_traceback(exc: BaseException, child_traceback: str) -> BaseException:
    """Attach the child's formatted traceback to *exc* as a note.

    An exception unpickled in the parent has no traceback of its own;
    the note makes ``LOGGER.exception`` in the parent print where the
    error actually happened.
    """
    if child_traceback and hasattr(exc, "add_note"):
        exc.add_note("Traceback from child process:\n" + child_traceback.rstrip())
    return exc


def exit_without_result_error(what: str, exitcode) -> Exception:
    """Describe a child that ended without reporting a result or error."""
    if exitcode is not None and exitcode < 0:
        try:
            name = signal.Signals(-exitcode).name
        except ValueError:
            name = f"signal {-exitcode}"
        return SubprocessKilledError(f"{what} was killed by {name}")
    return WorkerProcessError(
        f"{what} exited with code {exitcode} without reporting a result"
    )


def lazy_property(fn):
    """Return a cached property that can be invalidated with ``del
    obj.attr``."""
    return cached_property(fn)


def _processify_target(conn, func_bytes, args, kwargs):
    """Run a processified callable in a spawned child process."""
    # Spawned children configure logging independently of the parent.
    from gfw_pixetl.logs import configure_worker_logging

    configure_worker_logging("INFO")
    func = dill.loads(func_bytes)
    try:
        ret = func(*args, **kwargs)
    except Exception as exc:
        error = (picklable_exception(exc), traceback.format_exc())
        ret = None
    else:
        error = None

    try:
        conn.send((ret, error))
    finally:
        conn.close()


def processify(func):
    """Decorator to run a function synchronously in a spawned process.

    Arguments and return values must be picklable.  ``spawn`` is used
    explicitly so this helper remains safe when native libraries have
    created threads in the parent process.
    """

    @wraps(func)
    def wrapper(*args, **kwargs):
        ctx = mp.get_context("spawn")
        recv_conn, send_conn = ctx.Pipe(duplex=False)
        p = ctx.Process(
            target=_processify_target,
            args=(send_conn, dill.dumps(func), args, kwargs),
        )

        p.start()
        send_conn.close()

        # A pipe rather than a Queue: no feeder thread, and we read the result
        # as soon as it is readable instead of joining first (a child blocked
        # writing a result larger than the pipe buffer would never exit).
        result = None
        try:
            wait([recv_conn, p.sentinel])
            if recv_conn.poll():
                try:
                    result = recv_conn.recv()
                except EOFError:
                    result = None
            p.join()
        finally:
            recv_conn.close()
            if p.is_alive():
                p.terminate()
                p.join()

        if result is None:
            raise exit_without_result_error("Processified child", p.exitcode)

        ret, error = result
        if error:
            exc, child_traceback = error
            raise with_child_traceback(exc, child_traceback)
        return ret

    return wrapper
