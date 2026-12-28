"""kosut: run heavy work from asyncio without blocking the event loop.

    await kosut.pool(fn, *args)      CPU work on a warm worker process
    await kosut.process(fn, *args)   a job in a process of its own
    await kosut.thread(fn, *args)    a call that waits (a file, a socket), on a thread of its own
    await kosut.map(fn, items)       pool work over many items, order kept
    async for r in kosut.stream(fn, items)   the same, one result at a time: neither side has to fit in memory
    kosut.threads(fn, items)         the same over threads, from sync code
    kosut.background(coro)           start a coroutine without waiting; a failure is logged

Cancel a call, or time it out with asyncio.timeout(), and the OS ends the job with every process it started:
SIGTERM on Linux and macOS (a job may catch it to clean up; SIGKILL 5 s later), at once on Windows. No call waits
forever on a dead worker. Another pool: Kosut(workers=2); the default pool's size: $KOSUT_WORKERS.
Heavy jobs that give way to everything else: kosut.low.process(fn, *args), and .pool, .map and .stream alike.
"""
import asyncio
import atexit
import collections
import concurrent.futures
import contextlib
import contextvars
import logging
import multiprocessing
import multiprocessing.connection
import multiprocessing.util  # registers the stdlib's exit hook now, so kosut's below runs before it
import os
import pickle
import queue
import signal
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import AsyncGenerator, Callable, Coroutine, Iterable
from multiprocessing.reduction import ForkingPickler
from typing import Any, Literal

__all__ = ["Kosut", "WorkerDied", "background", "low", "map", "pool", "process", "stream", "thread", "threads"]
log = logging.getLogger("kosut")
_GRACE = 5  # seconds a stopped job gets to clean up after SIGTERM before SIGKILL (Linux and macOS)


_WINDOWS = os.name == "nt"
# what each level is to the OS: a priority class on Windows, a nice value on Linux and macOS; None: left as it is
_PRIORITY = {"normal": None, "low": 0x4000, "lowest": 0x40} if _WINDOWS else {"normal": None, "low": 10, "lowest": 19}

# A worker and every process its job starts form one tree that a single call ends: a job object on Windows, the
# worker's own process group on Linux and macOS.
if _WINDOWS:
    import ctypes
    from ctypes import wintypes

    _k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _k32.CreateJobObjectW.restype = wintypes.HANDLE
    _k32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    _k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    _k32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]

    class _Limits(ctypes.Structure):  # JOBOBJECT_EXTENDED_LIMIT_INFORMATION
        _fields_ = [("user_time", ctypes.c_int64 * 2), ("flags", wintypes.DWORD),
                    ("working_set", ctypes.c_size_t * 2), ("processes", wintypes.DWORD),
                    ("affinity", ctypes.c_size_t), ("priority", wintypes.DWORD * 2), ("io", ctypes.c_uint64 * 6),
                    ("memory", ctypes.c_size_t * 4)]

    class _ForWorker:
        """A pipe end for a new worker, put straight into its process. multiprocessing would park a copy in the caller
        for the worker to fetch: one that ends before that leaves it there for good, and the pipe open."""

        def __init__(self, pipe):
            self.pipe = pipe

        def __reduce__(self):
            starting = multiprocessing.context.get_spawning_popen()
            return multiprocessing.connection.PipeConnection, (starting.duplicate_for_child(self.pipe.fileno()),)

    def _hold(proc, priority):
        """Put a new worker in a job object of its own; it is kill-on-close, so the caller dying ends the tree too."""
        job = _k32.CreateJobObjectW(None, None)
        job = job and subprocess.Handle(job)  # closes itself with its last user, so never while a stop uses it
        limits = _Limits(flags=0x2000)  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if level := _PRIORITY[priority]:  # inside a job of a lower level, the lower one holds
            limits.flags |= 0x20  # JOB_OBJECT_LIMIT_PRIORITY_CLASS
            limits.priority[0] = level
        if not (job and _k32.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits))  # 9: extended
                and _k32.AssignProcessToJobObject(job, proc.sentinel)):  # the sentinel is the process handle
            raise ctypes.WinError(ctypes.get_last_error())  # an uncontained worker would outlive its caller: refuse it
        return job


def _cpus():
    """Usable CPUs: the affinity mask, capped by a container's CPU limit (os.process_cpu_count() misses that)."""
    cpus = os.process_cpu_count() or 1
    try:
        with open("/sys/fs/cgroup/cpu.max") as f:
            quota, period = f.read().split()  # "200000 100000", or "max 100000"
        return min(cpus, int(quota) // int(period))
    except (OSError, ValueError):  # not Linux, or no limit
        return cpus


# MARK: inside a worker process
def _trap(code, offset):
    """An event loop starts while this worker still imports the caller's main file: a main file without the guard,
    which would run the whole program again. The stdlib refuses only a new process there."""
    if (multiprocessing.parent_process() is None  # set once the import is over: a job may run a loop
            and threading.current_thread() is threading.main_thread()):  # a library's loop on a side thread is fine
        print("kosut: your main file started an event loop while a worker imported it", file=sys.stderr, flush=True)
        os._exit(1)  # not an exception: a program that retries on errors would swallow it


if multiprocessing.current_process().name == "kosut-worker":
    with contextlib.suppress(Exception):  # no trap (say, the tool id is taken); WorkerDied(.starting) still tells
        sys.monitoring.use_tool_id(4, "kosut")  # 0, 1, 2 and 5 belong to debuggers, coverage, profilers
        sys.monitoring.register_callback(4, sys.monitoring.events.PY_START, _trap)
        for _fn in (asyncio.BaseEventLoop.run_forever, asyncio.Runner.run):  # Runner.run: the C loop's way in
            sys.monitoring.set_local_events(4, _fn.__code__, sys.monitoring.events.PY_START)


def _end_with_caller():
    # ponytail: in-worker, so best effort when the caller dies hard: a leader that dies of the SIGTERM takes this
    # thread with it, and C code holding the GIL keeps it from running. A normal close does not need it.
    multiprocessing.parent_process().join()
    os.killpg(0, signal.SIGTERM)
    time.sleep(_GRACE)  # still here: the job caught SIGTERM
    os.killpg(0, signal.SIGKILL)


def _text(e):
    """e as a traceback's last line: unlike its own str or repr, this never raises."""
    return "".join(traceback.format_exception_only(e)).strip()


def _serve(jobs, priority):
    """A worker's loop: one job at a time until the caller closes the pipe."""
    if _WINDOWS:
        signal.signal(signal.SIGINT, signal.SIG_IGN)  # a console sends Ctrl+C to workers too; it is the caller's
    else:
        if level := _PRIORITY[priority]:  # what the job starts inherits both lines
            os.setpriority(os.PRIO_PROCESS, 0, max(level, os.getpriority(os.PRIO_PROCESS, 0)))  # never up: not allowed
            with contextlib.suppress(OSError), open("/proc/self/oom_score_adj", "w") as f:  # Linux only
                f.write("1000")  # when memory runs out this one goes, not the caller
        os.setsid()  # its own process group: a stop reaches the job's children too, Ctrl+C reaches none of them
        if signal.SIGINT in signal.sigpending():  # a Ctrl+C from before that, blocked by _wait
            signal.sigwait({signal.SIGINT})
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})  # a job may use it with its own children
        os.register_at_fork(after_in_child=jobs.close)  # a job's fork that returns must not answer for the worker
        threading.Thread(target=_end_with_caller, daemon=True).start()
    with contextlib.suppress(Exception):  # no stdout (pythonw)
        sys.stdout.reconfigure(line_buffering=True)  # a stopped worker never flushes: each printed line goes out now
    with contextlib.suppress(EOFError, OSError):  # the caller closed the pipe or is gone; _job keeps a job's own errors
        jobs.send_bytes(b"ready")  # the first word: the main file is imported and this worker serves
        while True:
            jobs.send_bytes(_job(jobs.recv_bytes()))


def _job(data):
    """Run one pickled job; its pickled reply is (result, error, traceback). Its locals go with it: an idle worker
    keeps nothing of its last job."""
    try:
        fn, args, kwargs = pickle.loads(data)
        del data  # not a second copy of the arguments while the job runs
        reply = fn(*args, **kwargs), None, None
        del args, kwargs  # nor beside the pickled reply
    except BaseException as e:
        tb = traceback.format_exc()
        try:
            pickle.loads(pickle.dumps(e))
        except BaseException:  # an error that won't unpickle (say, two required arguments) goes as text
            e = RuntimeError(f"the job raised an error that does not unpickle: {_text(e)}")
        reply = None, e.with_traceback(None), tb  # its traceback would keep the arguments alive until gc runs
    try:
        return ForkingPickler.dumps(reply)
    except BaseException as e:
        return ForkingPickler.dumps((None, RuntimeError(f"kosut: the job's result did not pickle: {_text(e)}"),
                                     traceback.format_exc()))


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


def _error(e):
    """e as an error a future accepts: a SystemExit must not stop the loop, a StopIteration is refused by asyncio."""
    if isinstance(e, Exception) and not isinstance(e, StopIteration):
        return e
    return RuntimeError(f"the job raised {_text(e)}")


_live: set = set()  # every worker that may still have processes, ended at exit
_exiting = False


def _forget():
    """In a fork of the caller: the workers are the parent's. This copy must not use them, or end them at its exit."""
    for w in _live:
        w.stopped = time.monotonic()
    _live.clear()


if not _WINDOWS:
    os.register_at_fork(after_in_child=_forget)


@atexit.register  # before the stdlib's hook, which would wait for its children: exit never waits on a job
def _close_all():
    """At exit: end every worker within one grace."""
    global _exiting
    _exiting = True  # a loop on a daemon thread runs on during exit, and would start more
    workers = list(_live)
    for w in workers:
        w.stop()
    for w in workers:
        w.waiter.join(max(0, w.stopped + _GRACE - time.monotonic()))  # it may be starting the process right now
        w.sweep()


class _Worker:
    def __init__(self, priority):
        """Make a worker; its own waiter thread starts the process, so nothing waits here or on a shared pool."""
        ctx = multiprocessing.get_context("spawn")  # the same on every OS
        self.jobs, theirs = ctx.Pipe()
        self.priority = priority
        self.proc = ctx.Process(target=_serve, args=(_ForWorker(theirs) if _WINDOWS else theirs, priority),
                                name="kosut-worker")
        self.job, self.stopped, self.ready = None, 0.0, False
        self.reply = None  # the running job's future
        # one waiter thread per worker: starting a thread per job cost ~120 us
        self.inbox: queue.SimpleQueue = queue.SimpleQueue()
        self.waiter = threading.Thread(target=self._wait, args=(theirs,), name="kosut-wait", daemon=True)
        self.waiter.start()

    async def call(self, done, *message):
        """Run one job, (fn, args, kwargs). done(self) runs once, when the worker is free or stopped, even if the
        caller left."""
        self.done, self.loop = done, asyncio.get_running_loop()
        reply = self.reply = self.loop.create_future()
        self.timer = self.loop.call_later(1, self._check)
        self.inbox.put(message)
        try:
            return await reply
        finally:
            if self.reply is reply:  # no answer yet: a cancel, a timeout, or the coroutine closed
                self.stop()
                if self.proc.pid is None:  # its process does not exist yet; the waiter ends it if it ever starts
                    self._answer(None, None)
            del reply  # an error holds this frame: this frees the arguments now, not when gc runs

    def _answer(self, value, error):
        """On the loop: end the running job."""
        reply, self.reply = self.reply, None
        if reply is None:  # answered already, by the 1 s check or a cancel
            return
        self.timer.cancel()
        if not reply.done():  # else the caller is gone
            reply.set_result(value) if error is None else reply.set_exception(error)
        self.done(self)  # after the answer: whatever goes wrong here, the call returns

    def _check(self):
        """Once a second while a job runs: a dead worker the waiter cannot see (a send blocked on it)."""
        if self.proc.exitcode is None:
            self.timer = self.loop.call_later(1, self._check)
        else:
            self.stop()
            self._answer(None, WorkerDied(self.proc.pid, self.proc.exitcode, not self.ready))

    def _wait(self, theirs):
        """Off the event loop: start the process, then send each job and wait for its reply. Only this thread closes
        the pipe: another could close it twice, or under a read."""
        _live.add(self)  # before it looks at _exiting: _close_all finds this worker, or this sees the flag
        if not _WINDOWS:  # the worker inherits it: a Ctrl+C must not end one that is still starting
            signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})
        error = None
        with self.jobs:
            with theirs:  # the worker gets a copy of its own
                try:
                    if _exiting:
                        raise RuntimeError("kosut: the program is exiting")
                    self.proc.start()  # blocks during spawn, which is why it runs here
                    if _WINDOWS:
                        self.job = _hold(self.proc, self.priority)
                except Exception as e:  # every job sent to this worker fails with it
                    error, self.stopped = e, time.monotonic()
            if self.stopped:  # while it was starting
                self._end()
            while (message := self.inbox.get()) is not None:
                reply = (None, error) if error else self._run(message)
                try:
                    self.loop.call_soon_threadsafe(self._answer, *reply)
                except RuntimeError:  # the loop closed; nobody will take the worker back
                    self.stop()
                del message, reply  # an idle worker keeps nothing of its last job
        if self.proc.pid is None:
            _live.discard(self)

    def _run(self, message):
        """One job on the worker: (its result, None) or (None, the error)."""
        try:
            data = ForkingPickler.dumps(message)
        except BaseException as e:  # the job did not pickle: the worker never saw it
            return None, _error(e)
        try:
            if not self.ready:
                self.jobs.recv_bytes()  # its first word
                if self.stopped:  # while it was starting: it must not get the job
                    raise EOFError
                self.ready = True
            self.jobs.send_bytes(data)
            del data  # not a second copy of the arguments while the job runs
            data = self.jobs.recv_bytes()
        except BaseException as e:  # the worker is gone or unusable: end what its job started
            self.proc.join(5)  # the exit code follows a pipe error; read before the stop's sweep reaps
            self.stop()
            if isinstance(e, (EOFError, OSError)):  # its exit code is None if someone else reaped it (SIGCHLD ignored)
                return None, WorkerDied(self.proc.pid, self.proc.exitcode, not self.ready)
            return None, _error(e)
        try:
            value, error, tb = pickle.loads(data)
        except BaseException as e:  # the result does not unpickle here
            return None, _error(e)
        if error is not None:
            error = _error(error)
            with contextlib.suppress(Exception):  # an error that refuses it still fails the job, without the traceback
                error.__cause__ = _RemoteTraceback(tb)
        return value, error

    def stop(self):
        """End the worker and every process its jobs started: SIGTERM now, SIGKILL to what is left after the grace."""
        if not self.stopped:
            self.stopped = time.monotonic()  # set before _end reads pid: the waiter reads it after the start
            self._end()
        self.inbox.put(None)  # the waiter thread ends after its current job

    def _end(self):
        if self.proc.pid is None:  # still starting: the waiter comes back here right after the start
            return
        if _WINDOWS:
            _k32.TerminateJobObject(self.job, 1) if self.job else self.proc.terminate()  # no job object: it alone
            _live.discard(self)
            return
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
        except OSError:  # still starting (no group yet), or only a dead leader left (macOS says EPERM)
            with contextlib.suppress(OSError):
                self.proc.terminate()  # through the Process: it never signals a pid it already reaped
        # on a thread of its own: the loop may close, the waiter may be stuck in a send
        threading.Thread(target=self.sweep, name="kosut-stop", daemon=True).start()

    def sweep(self):
        """Linux and macOS: reap the stopped worker, then SIGKILL what is left of its group once the grace is over."""
        if self.proc.pid is None or _WINDOWS:  # it never started, or its tree ended at once
            return
        until = self.stopped + _GRACE
        try:
            self.proc.join(max(0, until - time.monotonic()))  # reaps it: no zombie
            while time.monotonic() < until:
                os.killpg(self.proc.pid, 0)
                time.sleep(0.1)
            os.killpg(self.proc.pid, signal.SIGKILL)
        except OSError:  # the group is empty (a group id outlives its leader)
            pass
        finally:
            _live.discard(self)


def _chunk(fn, items):
    return [fn(x) for x in items]


class Kosut:
    """A pool of worker processes. The module-level calls use a default one."""

    def __init__(self, *, workers: int | None = None, priority: Literal["normal", "low", "lowest"] = "normal"):
        """workers: pool jobs and threads at once (default: $KOSUT_WORKERS, else all CPUs but one, left for the
        event loop). priority: of its worker processes and what they start; a lower one gives way on a busy CPU."""
        if workers is None:
            workers = int(os.environ.get("KOSUT_WORKERS") or 0) or max(1, _cpus() - 1)
        if workers < 1:
            raise ValueError("workers must be at least 1")
        if priority not in _PRIORITY:
            raise ValueError(f"priority must be one of {', '.join(_PRIORITY)}")
        self.workers = workers
        self.priority = priority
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
            self._idle.pop().stop()

    def _enter(self):
        """Follow the running loop: a new one (a second asyncio.run) needs a new semaphore, which binds to one loop."""
        if self._closed:
            raise RuntimeError("this Kosut is closed")
        loop = asyncio.get_running_loop()
        if loop is not self._loop:
            if self._loop and self._loop.is_running():  # their jobs would wait on each other's semaphore forever
                raise RuntimeError("this Kosut is in use by another running event loop: send the job to that loop with "
                                   "asyncio.run_coroutine_threadsafe(), or give each loop its own Kosut()")
            # extra jobs wait here, not in a worker, so a cancelled one never starts
            self._loop, self._slots = loop, asyncio.Semaphore(self.workers)
        return self._slots

    async def pool[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run fn(*args, **kwargs) on a warm worker. Cancelled while waiting, it never starts."""
        slots = self._enter()  # kept: another loop may use this Kosut, with slots of its own, before the job ends
        await slots.acquire()
        try:
            w = self._take()
        except BaseException:
            slots.release()
            raise
        return await w.call(lambda w: self._back_to_pool(w, slots), fn, args, kwargs)

    async def map[T, R](self, fn: Callable[[T], R], items: Iterable[T], /) -> list[R]:
        """[fn(x) for x in items] on the pool. One failure cancels the rest. items is read in full first."""
        items = list(items)
        # 16 chunks per worker: 10000 tiny items 42x faster than one per job, uneven items as balanced (measured)
        size = max(1, len(items) // (16 * self.workers))
        tasks = [asyncio.ensure_future(self.pool(_chunk, fn, items[i:i + size])) for i in range(0, len(items), size)]
        try:
            return [x for chunk in await asyncio.gather(*tasks) for x in chunk]
        finally:
            for t in tasks:
                t.cancel()  # after a failure; gather reads their late errors, so asyncio does not warn

    async def stream[T, R](self, fn: Callable[[T], R], items: Iterable[T], /) -> AsyncGenerator[R]:
        """map, one result at a time, order kept: async for r in stream(fn, items). items is read as the results are
        taken, so neither has to fit in memory. Leaving the loop early cancels the rest."""
        ahead: collections.deque[asyncio.Task[R]] = collections.deque()
        try:
            for x in items:
                ahead.append(asyncio.ensure_future(self.pool(fn, x)))
                if len(ahead) >= 2 * self.workers:  # as many wait as run: no worker idles while the caller is busy
                    yield await ahead.popleft()
            while ahead:
                yield await ahead.popleft()
        finally:
            for t in ahead:
                t.cancel()

    def threads[T, R](self, fn: Callable[[T], R], items: Iterable[T], /) -> list[R]:
        """[fn(x) for x in items] on up to `workers` threads, order kept, for sync code such as a job. It blocks:
        in async code, await kosut.thread per item instead."""
        with concurrent.futures.ThreadPoolExecutor(self.workers) as ex:
            return list(ex.map(fn, items))

    async def process[**P, R](self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        """Run fn(*args, **kwargs) in a fresh process, so its crash or memory stays its own. Not capped."""
        if self._closed:
            raise RuntimeError("this Kosut is closed")
        return await _Worker(self.priority).call(_Worker.stop, fn, args, kwargs)

    def _take(self):
        if self._closed:  # closed while this job waited for a slot
            raise RuntimeError("this Kosut is closed")
        while self._idle:
            w = self._idle.pop()  # most recently used first
            if not w.stopped and w.proc.exitcode is None:
                return w
            w.stop()
        return _Worker(self.priority)

    def _back_to_pool(self, w, slots):
        """A pool job ended: free the slot, and keep the worker unless it died or was stopped."""
        slots.release()  # first, so that nothing below can keep it
        if w.stopped or self._closed or len(self._idle) >= self.workers:  # more: two loops took turns
            w.stop()
        else:
            self._idle.append(w)
        if not self._idle and not self._closed:  # it was stopped: one spare starts now, not on the next job
            with contextlib.suppress(Exception):  # out of handles or threads: the next job tries again, and reports it
                self._idle.append(_Worker(self.priority))  # (0.28 s saved, measured); one: a mass cancel starts no storm


async def thread[**P, R](fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    """Run fn(*args, **kwargs) on a thread of its own: never queued behind other calls, and your program's exit does
    not wait for it. A thread cannot be stopped: a cancel returns at once and fn runs on, its result dropped."""
    fut = concurrent.futures.Future()
    fut.set_running_or_notify_cancel()  # so a cancelled await cannot make the thread's set_result raise

    def run(fut):
        try:
            fut.set_result(fn(*args, **kwargs))
        except BaseException as e:
            fut.set_exception(_error(e))
        del fut  # here and below: an error holds this frame, and would keep the arguments alive until gc runs
    threading.Thread(target=run, args=(fut,), name="kosut-thread", daemon=True,
                     context=contextvars.copy_context()).start()
    try:
        return await asyncio.wrap_future(fut)
    finally:
        del fut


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
stream = _default.stream
threads = _default.threads
low = Kosut(priority="low")  # a pool of its own, so low jobs never take a normal job's place; no process until used
