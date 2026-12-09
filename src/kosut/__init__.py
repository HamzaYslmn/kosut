"""kosut: run heavy work from asyncio without blocking the event loop.

    await kosut.pool(fn, *args)      CPU work on a warm worker process
    await kosut.map(fn, items)       the same over many items, order kept
    await kosut.process(fn, *args)   a job in a process of its own
    kosut.threads(fn, items)         sync code: map over threads (waiting calls, or free-threaded Python)
    kosut.background(coro)           start a coroutine without waiting; a failure is logged

Cancel a call, or time it out with asyncio.timeout(), and the OS ends the job with every process it started:
SIGTERM on Linux and macOS (a job may catch it to clean up), at once on Windows. Another pool: Kosut(workers=2);
the default pool's size: $KOSUT_WORKERS.
"""
import asyncio
import atexit
import contextlib
import logging
import multiprocessing
import os
import pickle
import queue
import signal
import threading
import time
import traceback
from collections.abc import Callable, Coroutine, Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

if os.name == "nt":
    import ctypes
    from ctypes import wintypes

__all__ = ["Kosut", "WorkerDied", "background", "map", "pool", "process", "threads"]
log = logging.getLogger("kosut")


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
        """In a new worker: its own process group, a lower priority, and the guard (Linux and macOS)."""
        if not _OS.windows:
            os.setsid()  # its own process group, so a stop reaches the job's children too
            os.nice(10)  # below the caller, so the event loop gets the CPU first
            threading.Thread(target=_OS._guard, args=(lifeline,), daemon=True).start()

    @staticmethod
    def _guard(lifeline):
        with contextlib.suppress(EOFError, OSError):
            lifeline.recv()  # nothing is ever sent: this returns when the caller closes the worker or dies
        os.killpg(0, signal.SIGTERM)

    @staticmethod
    def hold(pid):
        """The handle that holds a new worker's tree: a job object on Windows, None elsewhere (the group is the tree)."""
        if not _OS.windows:
            return None
        k32 = _OS.k32
        job = k32.CreateJobObjectW(None, None)
        limits = _OS.Limits(flags=0x2000)  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        k32.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits))  # 9: extended
        proc = k32.OpenProcess(0x0101, False, pid)  # PROCESS_TERMINATE | PROCESS_SET_QUOTA
        ok = k32.AssignProcessToJobObject(job, proc)
        k32.CloseHandle(proc)
        if not ok:
            raise ctypes.WinError(ctypes.get_last_error())
        return job

    @staticmethod
    def stop(pid, job):
        """End the tree: at once on Windows, SIGTERM to the group on Linux and macOS (a job may catch it)."""
        if job:
            _OS.k32.TerminateJobObject(job, 1)
        elif not _OS.windows:
            try:
                os.killpg(pid, signal.SIGTERM)
            except OSError:  # still starting (no group yet), or only a dead leader left (macOS says EPERM)
                with contextlib.suppress(OSError):
                    os.kill(pid, signal.SIGTERM)  # before its setsid a worker has started nothing

    @staticmethod
    def release(job):
        """Let the tree go: closing the job object ends it (Linux and macOS: closing the lifeline does)."""
        if job:
            _OS.k32.CloseHandle(job)


# MARK: inside a worker process
def _raise(error):
    raise error


def _serve(jobs, lifeline):
    """A worker's loop: one job at a time until the caller closes the pipe."""
    _OS.enter_worker(lifeline)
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

    def __init__(self, pid, exitcode):
        super().__init__(f"kosut worker {pid} died, exit code {exitcode}")
        self.pid, self.exitcode = pid, exitcode

    def __reduce__(self):  # so it can cross a pipe, from a nested kosut
        return WorkerDied, (self.pid, self.exitcode)


class _RemoteTraceback(Exception):
    """A worker's traceback, attached as the cause of the job's error."""

    def __str__(self):
        return self.args[0]


_live: set = set()  # every worker, closed at exit
_exit_hook = False


def _close_all():
    for w in list(_live):
        w.close()


class _Worker:
    def __init__(self):
        """Start the worker process. This blocks during spawn and imports, so call it from a thread."""
        global _exit_hook
        ctx = multiprocessing.get_context("spawn")  # the same on every OS
        self.jobs, theirs = ctx.Pipe()
        their_lifeline, self.lifeline = ctx.Pipe(duplex=False)
        self.proc = ctx.Process(target=_serve, args=(theirs, their_lifeline), name="kosut-worker")
        self.proc.start()
        theirs.close()
        their_lifeline.close()
        self.job = _OS.hold(self.proc.pid)
        self.tasks, self.idle_since, self.stopped = 0, 0.0, False
        # one waiter thread per worker: starting a thread per job cost ~120 us
        self.inbox: queue.SimpleQueue = queue.SimpleQueue()
        threading.Thread(target=self._wait, name="kosut-wait", daemon=True).start()
        _live.add(self)
        if not _exit_hook:  # after multiprocessing's hook, so ours runs first and exit does not wait on workers
            _exit_hook = True
            atexit.register(_close_all)

    def _wait(self):
        """Send each job and wait for its reply, off the event loop."""
        while (job := self.inbox.get()) is not None:
            message, loop, finish = job
            try:
                self.jobs.send(message)
                reply = self.jobs.recv()
            except Exception as e:  # the worker died, or the job or result did not pickle
                if isinstance(e, (EOFError, OSError)):  # the worker is gone or unusable: end what its job started
                    self.stop()
                    self.proc.join(5)  # the exit code follows a pipe error
                reply = e if self.proc.exitcode is None else WorkerDied(self.proc.pid, self.proc.exitcode)
            try:
                loop.call_soon_threadsafe(finish, reply)
            except RuntimeError:  # the loop closed; nobody will take the worker back
                self.close()
            del job, message, loop, finish, reply  # an idle worker keeps nothing of its last job

    def stop(self):
        """End the running job and every process it started."""
        self.stopped = True
        _OS.stop(self.proc.pid, self.job)

    def close(self):
        """End the worker and anything its jobs left running."""
        _live.discard(self)
        self.inbox.put(None)  # stops the waiter thread
        self.jobs.close()
        self.lifeline.close()  # Linux and macOS: the worker's guard ends its group
        _OS.release(self.job)  # Windows: kill-on-close does the same
        self.job = None


async def _call(w, fn, args, kwargs, done):
    """Run one job on w. done(w, alive) runs when the worker is free, even if the caller left."""
    loop = asyncio.get_running_loop()
    fut, busy = loop.create_future(), True
    w.tasks += 1

    def finish(reply):
        nonlocal busy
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
        if not isinstance(value, Exception):  # a job's SystemExit must not stop the loop
            value = RuntimeError(f"the job raised {value!r}")
        with contextlib.suppress(Exception):  # an error that refuses it still fails the job, without the traceback
            value.__cause__ = _RemoteTraceback(tb) if tb else None
        fut.set_exception(value)

    def watch():  # Windows: a send to a dead worker never returns; closing the pipe ends it
        if busy:
            if w.proc.is_alive():
                loop.call_later(1, watch)
            else:
                w.stop()
                w.jobs.close()

    w.inbox.put(((fn, args, kwargs), loop, finish))
    loop.call_later(1, watch)
    try:
        return await fut
    except asyncio.CancelledError:  # a cancel, or an asyncio.timeout() running out
        if busy:
            w.stop()
        raise


def _chunk(fn, items):
    return [fn(x) for x in items]


class Kosut:
    """A pool of worker processes. The module-level calls use a default one."""

    def __init__(self, *, workers: int | None = None, max_tasks: int = 0, idle_timeout: float = 0):
        """workers: jobs and threads at once (default: $KOSUT_WORKERS, else all CPUs but one, left for the event
        loop). max_tasks: replace a worker after this many jobs. idle_timeout: stop a worker idle this many seconds,
        to free its memory. 0 is off."""
        if workers is None:
            workers = int(os.environ.get("KOSUT_WORKERS") or 0) or max(1, _OS.cpus() - 1)
        self.workers = workers
        self.max_tasks, self.idle_timeout = max_tasks, idle_timeout
        if self.workers < 1 or max_tasks < 0 or idle_timeout < 0:
            raise ValueError("workers must be at least 1, and max_tasks and idle_timeout not negative")
        self._idle: list[_Worker] = []
        self._loop = self._slots = self._cull_timer = None  # set per event loop by _enter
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
            self._loop, self._slots, self._cull_timer = loop, asyncio.Semaphore(self.workers), None

    async def pool[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run fn(*args, **kwargs) on a warm worker. Cancelled while waiting, it never starts."""
        self._enter()
        await self._slots.acquire()
        try:
            w = await self._take()
        except BaseException:
            self._slots.release()
            raise
        return await _call(w, fn, args, kwargs, self._back_to_pool)

    async def map[T, R](self, fn: Callable[[T], R], items: Iterable[T], /) -> list[R]:
        """[fn(x) for x in items] on the pool. One failure cancels the rest."""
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
        """[fn(x) for x in items] on up to `workers` threads, order kept, for sync code: calls that wait (I/O, a
        subprocess), or CPU work on free-threaded Python. From async code, await asyncio.to_thread instead."""
        items = list(items)
        if len(items) < 2:
            return [fn(x) for x in items]
        with ThreadPoolExecutor(min(len(items), self.workers)) as ex:
            return list(ex.map(fn, items))

    async def process[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run fn(*args, **kwargs) in a fresh process, so its crash or memory stays its own."""
        self._enter()
        w = await self._spawn()
        return await _call(w, fn, args, kwargs, lambda w, alive: w.close())

    async def _spawn(self):
        """Start a worker. If the caller is cancelled meanwhile, the worker goes to the pool instead of leaking."""
        task = asyncio.ensure_future(asyncio.to_thread(_Worker))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            task.add_done_callback(lambda t: t.cancelled() or t.exception() or self._park(t.result()))
            raise

    async def _take(self):
        while self._idle:
            w = self._idle.pop()  # most recently used first, so the oldest time out
            if w.proc.is_alive():
                return w
            w.close()
        return await self._spawn()

    def _park(self, w):
        if self._closed or len(self._idle) >= self.workers:
            w.close()
            return
        w.idle_since = time.monotonic()
        self._idle.append(w)
        if self.idle_timeout and self._cull_timer is None:  # one timer per Kosut, not per job
            self._cull_timer = asyncio.get_running_loop().call_later(self.idle_timeout + 0.05, self._cull)

    def _cull(self):
        now = time.monotonic()
        for w in [w for w in self._idle if now - w.idle_since >= self.idle_timeout]:
            self._idle.remove(w)
            w.close()
        self._cull_timer = None
        if self._idle:  # wake for the next worker to time out
            wait = min(w.idle_since for w in self._idle) + self.idle_timeout - now + 0.05
            self._cull_timer = asyncio.get_running_loop().call_later(wait, self._cull)

    def _back_to_pool(self, w, alive):
        """A pool job ended: keep the worker unless it died, was stopped or wore out, and free the slot."""
        if alive and not (self.max_tasks and w.tasks >= self.max_tasks):
            self._park(w)
        else:
            w.close()
        self._slots.release()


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
