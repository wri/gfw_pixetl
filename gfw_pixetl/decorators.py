import multiprocessing as mp
import sys
import traceback
from functools import cached_property, wraps

import dill


class SubprocessKilledError(Exception):
    pass


def lazy_property(fn):
    """Return a cached property that can be invalidated with ``del
    obj.attr``."""
    return cached_property(fn)


def _processify_target(q, func_bytes, args, kwargs):
    """Run a processified callable in a spawned child process."""
    # Spawned children configure logging independently of the parent.
    from gfw_pixetl.logs import configure_worker_logging

    configure_worker_logging("INFO")
    func = dill.loads(func_bytes)
    try:
        ret = func(*args, **kwargs)
    except Exception:
        ex_type, ex_value, tb = sys.exc_info()
        error = ex_type, ex_value, "".join(traceback.format_tb(tb))
        ret = None
    else:
        error = None

    q.put((ret, error))


def processify(func):
    """Decorator to run a function synchronously in a spawned process.

    Arguments and return values must be picklable.  ``spawn`` is used
    explicitly so this helper remains safe when native libraries have
    created threads in the parent process.
    """

    @wraps(func)
    def wrapper(*args, **kwargs):
        ctx = mp.get_context("spawn")
        q = ctx.Queue()
        p = ctx.Process(
            target=_processify_target,
            args=(q, dill.dumps(func), args, kwargs),
        )

        error = None
        ret = None
        untimely_death = False

        p.start()

        while p.is_alive():
            p.join(timeout=60)  # TODO: Make configurable
            exit_code = p.exitcode
            if exit_code is None:
                continue
            if exit_code < 0:
                untimely_death = True
                break

        if not untimely_death and p.exitcode not in (0, None):
            untimely_death = True

        if not untimely_death:
            # Timeout for the improbable case that exception/result delivery
            # itself fails.
            ret, error = q.get(timeout=60)

        q.close()
        q.join_thread()

        if untimely_death:
            raise SubprocessKilledError("Process was killed")
        if error:
            _, ex_value, _ = error
            raise ex_value
        return ret

    return wrapper
