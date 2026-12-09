"""kosut: run heavy work from asyncio without blocking the event loop.

    await kosut.pool(fn, *args)      CPU work on a warm worker process
    await kosut.process(fn, *args)   a job in a process of its own
    await kosut.thread(fn, *args)    a call that waits (a file, a socket), on a thread of its own
    await kosut.map(fn, items)       pool work over many items, order kept
    kosut.threads(fn, items)         the same over threads, from sync code
    kosut.background(coro)           start a coroutine without waiting; a failure is logged

Cancel a call, or time it out with asyncio.timeout(), and the OS ends the job with every process it started:
SIGTERM on Linux and macOS (a job may catch it to clean up; SIGKILL 5 s later), at once on Windows. No call waits
forever on a dead worker. Another pool: Kosut(workers=2); the default pool's size: $KOSUT_WORKERS.
"""
import asyncio
import atexit
import concurrent.futures
import contextlib
import contextvars
import logging
import multiprocessing
import multiprocessing.util  # registers the stdlib's exit hook now, so kosut's below runs before it
import os
import pickle
import queue
import signal
import sys
import threading
import time
import traceback
from collections.abc import Callable, Coroutine, Iterable
from typing import Any

if os.name == "nt":
    import ctypes
    from ctypes import wintypes

__all__ = ["Kosut", "WorkerDied", "background", "map", "pool", "process", "thread", "threads"]
log = logging.getLogger("kosut")
_GRACE = 5  # seconds a stopped job gets to clean up after SIGTERM before SIGKILL (Linux and macOS)


class _OS:
    """Everything that differs by OS. A worker and every process its job starts form one tree that a single call
    ends: on Windows a job object (kill-on-close, so the caller dying ends it too), on Linux and macOS the worker's
    own process group, with a guard thread that ends it when the caller goes."""
    windows = os.name == "nt"
    if windows:
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.CreateJobObjectW.restype = k32.OpenProcess.restype = wintypes.HANDLE
        k32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        k32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
        k32.CloseHandle.argtypes = [wintypes.HANDLE]

        class Limits(ctypes.Structure):  # JOBOBJECT_EXTENDED_LIMIT_INFORMATION
            _fields_ = [("user_time", ctypes.c_int64 * 2), ("flags", wintypes.DWORD),
                        ("working_set", ctypes.c_size_t * 2), ("processes", wintypes.DWORD),
                        ("affinity", ctypes.c_size_t), ("priority", wintypes.DWORD * 2), ("io", ctypes.c_uint64 * 6),
                        ("memory", ctypes.c_size_t * 4)]

    @staticmethod
    def cpus() -> int:
        """Usable CPUs: the affinity mask, capped by a container's CPU limit (os.process_cpu_count() misses that)."""
        cpus = os.process_cpu_count() or 1
        try:
            with open("/sys/fs/cgroup/cpu.max") as f:
                quota, period = f.read().split()  # "200000 100000", or "max 100000"
            return max(1, min(cpus, int(quota) // int(period)))
        except (OSError, ValueError):  # not Linux, or no limit
            return cpus

    @staticmethod
    def enter_worker(lifeline):
        """In a new worker: its own process group and the guard (Linux and macOS)."""
        if not _OS.windows:
            os.setsid()  # its own process group, so a stop reaches the job's children too
            threading.Thread(target=_OS._guard, args=(lifeline,), daemon=True).start()

    @staticmethod
    def _guard(lifeline):
        # ponytail: in-worker, so best effort when the caller dies hard: a leader that dies of the SIGTERM takes this
        # thread with it, and C code holding the GIL keeps it from running. A normal close does not need it.
        with contextlib.suppress(EOFError, OSError):
            lifeline.recv()  # nothing is ever sent: this returns when the caller closes the worker or dies
        os.killpg(0, signal.SIGTERM)
        time.sleep(_GRACE)  # still here: the job caught SIGTERM, and the caller may be gone
        os.killpg(0, signal.SIGKILL)

    @staticmethod
    def hold(pid):
        """The handle that holds a new worker's tree: a job object on Windows, None elsewhere (the group is the tree)."""
        if not _OS.windows:
            return None
        k32 = _OS.k32
        job = k32.CreateJobObjectW(None, None)
        limits = _OS.Limits(flags=0x2000)  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        proc = k32.OpenProcess(0x0101, False, pid)  # PROCESS_TERMINATE | PROCESS_SET_QUOTA
        ok = (job and proc and k32.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits))
              and k32.AssignProcessToJobObject(job, proc))  # 9: extended limits
        error = ctypes.get_last_error()
        k32.CloseHandle(proc)
        if not ok:  # an uncontained worker would outlive its caller: refuse it
            k32.CloseHandle(job)
            raise ctypes.WinError(error)
        return job

    @staticmethod
    def stop(proc, job):
        """End the tree: at once on Windows; on Linux and macOS SIGTERM to the group (a job may catch it)."""
        if job:
            _OS.k32.TerminateJobObject(job, 1)
        elif _OS.windows:
            proc.terminate()  # no job object (its setup failed): the worker alone
        else:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except OSError:  # still starting (no group yet), or only a dead leader left (macOS says EPERM)
                with contextlib.suppress(OSError):
                    proc.terminate()  # through the Process: it never signals a pid it already reaped

    @staticmethod
    def release(job):
        """Let the tree go: closing the job object ends it (Linux and macOS: closing the lifeline does)."""
        if job:
            _OS.k32.CloseHandle(job)


# MARK: inside a worker process
_GUARD = ('kosut: this worker was importing your main file, and the file started an event loop: your program would '
          'run a second time. Put the code that runs it under `if __name__ == "__main__":`.')


def _trap(code, offset):
    """A worker still importing the caller's main file starts an event loop: a main file without the guard. The
    stdlib refuses a new process there (spawn._check_not_importing_main); this refuses a loop."""
    if not getattr(multiprocessing.current_process(), "_inheriting", False):
        return sys.monitoring.DISABLE  # the worker serves now: a job may run its own loop
    if threading.current_thread() is threading.main_thread():  # a library's loop on a side thread is fine
        print(_GUARD, file=sys.stderr, flush=True)
        os._exit(1)  # not an exception: a program that retries on errors would swallow it


_me = multiprocessing.current_process()
if _me.name == "kosut-worker" and getattr(_me, "_inheriting", False):  # imported in a worker that is starting
    with contextlib.suppress(ValueError):  # the tool id is taken: no trap; WorkerDied(.starting) still tells
        sys.monitoring.use_tool_id(4, "kosut")  # 0, 1, 2 and 5 belong to debuggers, coverage, profilers
        sys.monitoring.register_callback(4, sys.monitoring.events.PY_START, _trap)
        for _fn in (asyncio.BaseEventLoop.run_forever, asyncio.Runner.run):  # Runner.run: the C loop's way in
            sys.monitoring.set_local_events(4, _fn.__code__, sys.monitoring.events.PY_START)


def _raise(error):
    raise error


def _serve(jobs, lifeline):
    """A worker's loop: one job at a time until the caller closes the pipe."""
    _OS.enter_worker(lifeline)
    with contextlib.suppress(Exception):  # no stdout (pythonw)
        sys.stdout.reconfigure(line_buffering=True)  # a stopped worker never flushes: each printed line goes out now
    try:
        jobs.send(None)  # the first word: the main file is imported and this worker serves
    except (EOFError, OSError):
        return
    while True:
        try:
            fn, args, kwargs = jobs.recv()
        except (EOFError, OSError):
            return
        except Exception as e:  # the job did not unpickle: send that back as its error
            fn, args, kwargs = _raise, (e,), {}
        try:
            reply = (True, fn(*args, **kwargs), None)
        except BaseException as e:
            tb = traceback.format_exc()
            try:
                pickle.loads(pickle.dumps(e))
            except Exception:  # an error that won't unpickle (say, two required arguments) goes as text
                e = RuntimeError(f"{type(e).__name__}: {e}")
            reply = (False, e, tb)
        try:
            jobs.send(reply)
        except (EOFError, OSError):  # the caller is gone
            return
        except Exception as e:  # the result did not pickle
            jobs.send((False, RuntimeError(f"kosut: the job's result did not pickle: {e!r}"), None))
        fn = args = kwargs = reply = None  # an idle worker keeps nothing of its last job


# MARK: the caller's side
class WorkerDied(RuntimeError):
    """A worker died during a job (a crash, out of memory, killed). Only that job fails."""

    def __init__(self, pid, exitcode, starting=False):
        super().__init__(f"kosut worker {pid} died while starting, exit code {exitcode}. Workers import your main "
                         f'file: the code that runs your program belongs under `if __name__ == "__main__":`. The '
                         f"worker's own error is printed above." if starting
                         else f"kosut worker {pid} died, exit code {exitcode}")
        self.pid, self.exitcode, self.starting = pid, exitcode, starting

    def __reduce__(self):  # so it can cross a pipe, from a nested kosut
        return WorkerDied, (self.pid, self.exitcode, self.starting)


class _RemoteTraceback(Exception):
    """A worker's traceback, attached as the cause of the job's error."""

    def __str__(self):
        return self.args[0]


def _error(e):
    """e as an error a future accepts: a SystemExit must not stop the loop, a StopIteration is refused by asyncio."""
    if isinstance(e, Exception) and not isinstance(e, StopIteration):
        return e
    try:
        text = repr(e)
    except Exception:  # a repr that raises must not leave the call waiting
        text = type(e).__name__
    return RuntimeError(f"the job raised {text}")


_live: set = set()  # every worker, closed at exit


@atexit.register  # before the stdlib's hook, which would wait for its children: exit never waits on a job
def _close_all():
    """At exit: end every worker within one grace, so the stdlib's join of its children never waits on a job."""
    workers = list(_live)
    for w in workers:
        w.close()
    for w in workers:
        w.sweep()


class _Worker:
    def __init__(self):
        """Make a worker; its own waiter thread starts the process, so nothing waits here or on a shared pool."""
        ctx = multiprocessing.get_context("spawn")  # the same on every OS
        self.jobs, theirs = ctx.Pipe()
        their_lifeline, self.lifeline = ctx.Pipe(duplex=False)
        self.proc = ctx.Process(target=_serve, args=(theirs, their_lifeline), name="kosut-worker")
        self.job, self.error, self.closed = None, None, False
        self.stopped, self.ready = 0.0, False
        # one waiter thread per worker: starting a thread per job cost ~120 us
        self.inbox: queue.SimpleQueue = queue.SimpleQueue()
        threading.Thread(target=self._wait, args=(theirs, their_lifeline), name="kosut-wait", daemon=True).start()
        _live.add(self)

    def _start(self, theirs, their_lifeline):
        try:
            self.proc.start()  # blocks during spawn, which is why it runs here
            self.job = _OS.hold(self.proc.pid)
        except Exception as e:  # every job sent to this worker fails with it
            self.error, self.stopped = e, time.monotonic()
        finally:
            theirs.close()
            their_lifeline.close()
        if self.stopped and self.proc.pid is not None:  # stopped or closed while it was starting
            self._end()
        if self.closed:
            _OS.release(self.job)
            self.job = None

    def _wait(self, theirs, their_lifeline):
        """Start the worker, then send each job and wait for its reply, off the event loop."""
        self._start(theirs, their_lifeline)
        while (job := self.inbox.get()) is not None:
            message, loop, finish = job
            if self.error:
                reply = self.error
            else:
                try:
                    self.jobs.send(message)
                    reply = self.jobs.recv()
                    if reply is None:  # the worker's first word
                        self.ready = True
                        reply = self.jobs.recv()
                except BaseException as e:  # the worker died, or the job or result did not pickle
                    if isinstance(e, (EOFError, OSError)):  # the worker is gone or unusable: end what its job started
                        self.proc.join(5)  # the exit code follows a pipe error; read before the stop's sweep reaps
                        self.stop()
                    code = self.proc.exitcode
                    reply = _error(e) if code is None else WorkerDied(self.proc.pid, code, not self.ready)
            try:
                loop.call_soon_threadsafe(finish, reply)
            except RuntimeError:  # the loop closed; nobody will take the worker back
                self.close()
            del job, message, loop, finish, reply  # an idle worker keeps nothing of its last job

    def stop(self):
        """End the running job and every process it started: SIGTERM now, SIGKILL to what is left after the grace."""
        if not self.stopped:
            self.stopped = time.monotonic()  # set before reading pid: the waiter reads it after the start
            if self.proc.pid is not None:  # no pid yet: the waiter stops it right after the start
                self._end()

    def _end(self):
        _OS.stop(self.proc, self.job)
        if not _OS.windows:  # on a thread of its own: the loop may close, the waiter may be stuck in a send
            threading.Thread(target=self.sweep, name="kosut-stop", daemon=True).start()

    def sweep(self):
        """Reap the stopped worker, then SIGKILL what is left of its group once the grace is over."""
        if self.proc.pid is None:  # it never started
            return
        until = self.stopped + _GRACE
        self.proc.join(max(0, until - time.monotonic()))  # reaps it: no zombie
        if _OS.windows:  # the job object ended the tree at once
            return
        with contextlib.suppress(OSError):  # the group is empty (a group id outlives its leader)
            while time.monotonic() < until:
                os.killpg(self.proc.pid, 0)
                time.sleep(0.1)
            os.killpg(self.proc.pid, signal.SIGKILL)

    def close(self):
        """End the worker and anything its jobs left running."""
        _live.discard(self)
        self.closed = True
        self.stop()  # not left to the guard: a worker that leaves on the closed pipe first would skip it
        self.inbox.put(None)  # stops the waiter thread
        self.jobs.close()
        self.lifeline.close()  # Linux and macOS: the worker's guard ends its group
        _OS.release(self.job)  # Windows: kill-on-close does the same
        self.job = None


async def _call(w, fn, args, kwargs, done):
    """Run one job on w. done(w, alive) runs once, when the worker is free or dead, even if the caller left."""
    loop = asyncio.get_running_loop()
    fut, busy = loop.create_future(), True

    def finish(reply):
        nonlocal busy
        if not busy:  # the 1 s check reported first
            return
        busy = False
        done(w, not isinstance(reply, WorkerDied) and not w.stopped)
        if fut.done():  # the caller is gone
            return
        if isinstance(reply, BaseException):
            fut.set_exception(reply)
            return
        ok, value, tb = reply
        if ok:
            fut.set_result(value)
            return
        value = _error(value)
        with contextlib.suppress(Exception):  # an error that refuses it still fails the job, without the traceback
            value.__cause__ = _RemoteTraceback(tb) if tb else None
        fut.set_exception(value)

    def watch(watch):  # once a second while the job runs: a dead worker the waiter cannot see (a send blocked on it)
        if not busy:
            return
        if w.proc.pid is not None and not w.proc.is_alive():
            w.stop()
            finish(WorkerDied(w.proc.pid, w.proc.exitcode, not w.ready))
        else:
            loop.call_later(1, watch, watch)  # itself as the argument: a closure on itself would keep the result alive

    w.inbox.put(((fn, args, kwargs), loop, finish))
    loop.call_later(1, watch, watch)
    try:
        return await fut
    except BaseException:  # a cancel, an asyncio.timeout() running out, or the coroutine closed
        if busy:
            w.stop()
            if w.proc.pid is None:  # stopped before its process exists; the waiter ends it if it ever starts
                finish(WorkerDied(None, None, True))
        raise


def _chunk(fn, items):
    return [fn(x) for x in items]


class Kosut:
    """A pool of worker processes. The module-level calls use a default one."""

    def __init__(self, *, workers: int | None = None):
        """workers: pool jobs and threads at once (default: $KOSUT_WORKERS, else all CPUs but one, left for the
        event loop)."""
        if workers is None:
            workers = int(os.environ.get("KOSUT_WORKERS") or 0) or max(1, _OS.cpus() - 1)
        if workers < 1:
            raise ValueError("workers must be at least 1")
        self.workers = workers
        self._idle: list[_Worker] = []
        self._loop = self._slots = None  # set per event loop by _enter
        self._closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        self.close()

    def close(self):
        """Stop idle workers and refuse new jobs. Busy workers stop after their job."""
        self._closed = True
        while self._idle:
            self._idle.pop().close()

    def _enter(self):
        """Follow the running loop: a new one (a second asyncio.run) needs a new semaphore, which binds to one loop."""
        if self._closed:
            raise RuntimeError("this Kosut is closed")
        loop = asyncio.get_running_loop()
        if loop is not self._loop:
            # extra jobs wait here, not in a worker, so a cancelled one never starts
            self._loop, self._slots = loop, asyncio.Semaphore(self.workers)

    async def pool[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run fn(*args, **kwargs) on a warm worker. Cancelled while waiting, it never starts."""
        self._enter()
        await self._slots.acquire()
        try:
            w = self._take()
        except BaseException:
            self._slots.release()
            raise
        return await _call(w, fn, args, kwargs, self._back_to_pool)

    async def map[T, R](self, fn: Callable[[T], R], items: Iterable[T], /) -> list[R]:
        """[fn(x) for x in items] on the pool. One failure cancels the rest. items is read in full first."""
        items = list(items)
        # 16 chunks per worker: 10000 tiny items 42x faster than one per job, uneven items as balanced (measured)
        size = max(1, len(items) // (16 * self.workers))
        tasks = [asyncio.ensure_future(self.pool(_chunk, fn, items[i:i + size])) for i in range(0, len(items), size)]
        try:
            results = await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                t.cancel()
                t.add_done_callback(lambda t: t.cancelled() or t.exception())  # read it, so asyncio does not warn
            raise
        return [x for chunk in results for x in chunk]

    def threads[T, R](self, fn: Callable[[T], R], items: Iterable[T], /) -> list[R]:
        """[fn(x) for x in items] on up to `workers` threads, order kept, for sync code such as a job. From async
        code, await kosut.thread instead."""
        items = list(items)
        with concurrent.futures.ThreadPoolExecutor(max(1, min(len(items), self.workers))) as ex:
            return list(ex.map(fn, items))

    async def process[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run fn(*args, **kwargs) in a fresh process, so its crash or memory stays its own. Not capped."""
        self._enter()
        return await _call(_Worker(), fn, args, kwargs, lambda w, alive: w.close())

    def _take(self):
        if self._closed:  # closed while this job waited for a slot
            raise RuntimeError("this Kosut is closed")
        while self._idle:
            w = self._idle.pop()  # most recently used first
            if w.proc.pid is None or w.proc.is_alive():  # no pid yet: a replacement still starting
                return w
            w.close()
        return _Worker()

    def _back_to_pool(self, w, alive):
        """A pool job ended: keep the worker unless it died or was stopped, and free the slot."""
        if alive and not self._closed and len(self._idle) < self.workers:
            self._idle.append(w)
        else:
            w.close()
            if not alive and not self._closed and not self._idle:  # one spare starts now, not on the next job
                self._idle.append(_Worker())  # (0.28 s saved, measured); one, so a mass cancel starts no storm
        self._slots.release()


async def thread[**P, R](fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    """Run fn(*args, **kwargs) on a thread of its own: never queued behind other calls, and your program's exit does
    not wait for it. A thread cannot be stopped: a cancel returns at once and fn runs on, its result dropped."""
    fut = concurrent.futures.Future()
    fut.set_running_or_notify_cancel()  # so a cancelled await cannot make the thread's set_result raise

    def run():
        try:
            fut.set_result(fn(*args, **kwargs))
        except BaseException as e:
            fut.set_exception(_error(e))
    threading.Thread(target=run, name="kosut-thread", daemon=True, context=contextvars.copy_context()).start()
    return await asyncio.wrap_future(fut)


_unawaited: set[asyncio.Task] = set()  # the loop holds tasks weakly; keep them alive


def background(coro: Coroutine[Any, Any, Any]) -> None:
    """Run coro without waiting for it. Nobody reads its result, so a failure is logged."""
    task = asyncio.create_task(coro)
    _unawaited.add(task)
    task.add_done_callback(_finished)


def _finished(task):
    _unawaited.discard(task)
    if not task.cancelled() and task.exception() is not None:
        log.error("kosut.background: %r failed", task.get_coro(), exc_info=task.exception())


# module-level calls use a default Kosut, so they need no setup
_default = Kosut()
pool = _default.pool
map = _default.map  # shadows the builtin on purpose: kosut.map
process = _default.process
threads = _default.threads
