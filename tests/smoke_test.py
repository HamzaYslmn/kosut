"""What kosut promises, one case each: `python tests/smoke_test.py [case ...]`, run against an installed kosut.

`uv run --isolated --no-project --with dist/*.whl tests/smoke_test.py` runs it against the built wheel.
"""
import asyncio
import contextlib
import ctypes
import faulthandler
import gc
import logging
import multiprocessing.util
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import weakref
from unittest import mock

import kosut
from harness import (KILLED, LIMIT, POSIX, PROMPT, Port, alone, full, hold, main, raises, square, start_child, together,
                     with_child)

start = asyncio.ensure_future
GRACE = kosut._GRACE

if __name__ == "__mp_main__" and os.getenv("KOSUT_TEST_GATE"):  # a worker with slow imports: it starts when let go
    hold(int(os.environ["KOSUT_TEST_GATE"]))


# MARK: jobs (module level, so they pickle)
class TwoArgs(Exception):  # does not unpickle
    def __init__(self, a, b):
        super().__init__(f"{a} {b}")


class BadStr(TwoArgs):  # does not unpickle, so it goes as text, and its text raises
    def __str__(self):
        raise ValueError("a str that raises")


class BadRepr(StopIteration):
    def __repr__(self):
        raise ValueError("a repr that raises")


class NoCause(Exception):
    def __setattr__(self, name, value):  # refuses the traceback kosut attaches
        if name == "__cause__":
            raise AttributeError(name)
        super().__setattr__(name, value)


class FailsToLoad:
    def __reduce__(self):  # unpickling it opens a missing file, like a module that reads its config on import
        return open, ("no such file",)


class FailsToDump:
    def __init__(self, error=FileNotFoundError):
        self.error = error

    def __reduce__(self):
        raise self.error("no such file")


class Traveler:
    """Notes the threads that pickle it, and unpickles as the name of the thread that did."""
    dumped_on = []

    def __reduce__(self):
        self.dumped_on.append(threading.current_thread().name)
        return thread_name, ()


class Blob:
    pass


def childs_priority():
    """The OS priority of a process that a job starts."""
    if sys.platform == "linux" and os.nice(0) >= kosut._PRIORITY["low"]:  # out of memory: it goes before its caller
        with open("/proc/self/oom_score_adj") as f:
            assert f.read().strip() == "1000"
    code = ("import os; print(os.nice(0))" if POSIX else
            "import ctypes; print(ctypes.windll.kernel32.GetPriorityClass(ctypes.c_void_p(-1)))")  # -1: itself
    return int(subprocess.run([sys.executable, "-c", code], capture_output=True, check=True).stdout)


def starts_low():
    return asyncio.run(kosut.Kosut(priority="low").process(childs_priority))


def thread_name():
    return threading.current_thread().name


def fail(error, *args):
    raise error(*args)


def fail_with(blob):
    raise ValueError("with an argument")


def fail_from_two(x):
    return x if x < 2 else fail(ValueError, x)


def fail_or_hold(port):
    return hold(port) if port else fail(ValueError, "first")


def pass_or_hold(port):
    return port and hold(port)


def leave_child(child, me, stubborn=False, crash=False):
    """Starts a child on port `child`, waits on port `me`, then ends without its child."""
    start_child(child, stubborn)
    hold(me)
    if crash:
        os._exit(3)


def cleans_up(port):
    """Catches SIGTERM to clean up, as any Unix program may, in two steps the test can see."""
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())
    try:
        hold(port)
    finally:
        hold(port)
        hold(port)


def forks():
    """The copy leaves by sys.exit, up through the worker's own code."""
    if os.fork() == 0:
        sys.exit()
    os.wait()
    return "the parent"


def nested(fn, *args):
    assert kosut.threads(abs, [-1, -2]) == [1, 2]
    return asyncio.run(kosut.pool(fn, *args))  # a job that runs kosut itself


# MARK: calls
@together
async def module_level_calls():
    assert await kosut.pool(square, 3, times=2) == 18 and await kosut.process(square, 5) == 25
    assert await kosut.map(square, range(1000)) == [i * i for i in range(1000)] and await kosut.map(square, []) == []


@together
async def a_job_may_run_kosut_itself():
    assert await kosut.process(nested, square, 4) == 16
    assert (await raises(kosut.WorkerDied, kosut.process(nested, os._exit, 3))).exitcode == 3  # it crosses a pipe


@together
async def workers_setting():
    with mock.patch.dict(os.environ, KOSUT_WORKERS="3"):
        assert kosut.Kosut().workers == 3
    try:
        kosut.Kosut(workers=0)
    except ValueError:
        return
    raise AssertionError("workers=0 must be refused")


@together
async def priority_reaches_what_a_job_starts():
    assert await kosut.process(childs_priority) == childs_priority(), "normal must change nothing"
    assert await kosut.low.process(childs_priority) == kosut._PRIORITY["low"]
    for level in "low", "lowest":
        async with kosut.Kosut(workers=1, priority=level) as k:
            own = kosut._PRIORITY[level]
            assert {await k.pool(childs_priority), await k.process(childs_priority)} == {own}
            assert await k.process(starts_low) == own, "a job never starts anything above itself, or lowers it twice"


@together
async def workers_are_warm_and_capped():
    """`workers` jobs run at once, never more, on the same processes; process() is not capped."""
    async with kosut.Kosut(workers=2) as k, Port() as port:
        pids = await full(k)
        assert len(pids) == 2 and await full(k) == pids, "a warm worker was not reused"
        assert set(await asyncio.gather(*(k.pool(os.getpid) for _ in range(20)))) <= pids, "more workers than allowed"
        own = [start(k.process(hold, port.number)) for _ in range(3)]
        assert len({(await port.up()).pid for _ in own} | pids) == 5, "process() shared a process"
        for job in own:
            job.cancel()


@together
async def threads_from_sync_code():
    pair = threading.Barrier(2, timeout=LIMIT / 2)  # passes only if two run at once

    def job(i):
        pair.wait()
        return i, thread_name()
    numbers, names = zip(*await kosut.thread(kosut.Kosut(workers=2).threads, job, range(6)))
    assert numbers == (0, 1, 2, 3, 4, 5) and len(set(names)) == 2, (numbers, names)


@together
async def thread_calls():
    assert await kosut.thread(square, 3, times=2) == 18 and await kosut.thread(lambda: 5) == 5
    await raises(ValueError, kosut.thread(fail, ValueError))
    for odd in sys.exit, lambda: fail(StopIteration), lambda: fail(BadRepr):
        await raises(RuntimeError, kosut.thread(odd))
    crowd = threading.Barrier(100, timeout=LIMIT / 2)  # passes only if no call queues behind another
    await asyncio.gather(*(kosut.thread(crowd.wait) for _ in range(100)))
    go, ran_on = threading.Event(), threading.Event()
    call = start(kosut.thread(lambda: (go.wait(LIMIT), ran_on.set())))
    await asyncio.sleep(0)
    call.cancel()
    await raises(asyncio.CancelledError, call)
    assert not ran_on.is_set(), "a cancelled thread call was waited for"
    go.set()
    assert await kosut.thread(ran_on.wait, LIMIT / 2), "a cancelled thread call did not run on"


@together
async def background_failures_are_logged():
    async def broken():
        raise RuntimeError("logged, not lost")
    logged, handler = asyncio.get_running_loop().create_future(), logging.Handler()
    handler.emit = logged.set_result
    kosut.log.addHandler(handler)
    kosut.background(broken())
    assert "logged, not lost" in str((await logged).exc_info)
    kosut.log.removeHandler(handler)


@together
async def stream():
    """Order kept, items read as results are taken, an error at its turn; leaving early cancels the rest."""
    async with kosut.Kosut(workers=2) as k, Port() as port:
        read, got = [], []
        results = k.stream(square, (read.append(i) or i for i in range(100)))
        assert [await anext(results) for _ in range(3)] == [0, 1, 4]
        assert len(read) <= 3 + 2 * k.workers, f"{len(read)} items read for 3 results"
        assert [r async for r in results] == [i * i for i in range(3, 100)]
        assert [r async for r in k.stream(square, [])] == []

        async def failing():
            async for r in k.stream(fail_from_two, range(100)):
                got.append(r)
                if r == 1:
                    await full(k)  # the jobs read ahead failed by now: nobody takes those errors, no warning either
        await raises(ValueError, failing())
        assert got == [0, 1], got
        async for _ in k.stream(pass_or_hold, [0] + [port.number] * 50):
            break
        await full(k)  # hangs if one of them still runs


# MARK: errors
@together
async def errors_cost_no_worker():
    """Each is the job's own error, whatever it raises and wherever pickling fails; the worker goes on."""
    async with kosut.Kosut(workers=1) as k:
        worker = await k.pool(os.getpid)
        e = await raises(ValueError, k.pool(fail, ValueError, "text"), "text")
        assert "in fail" in str(e.__cause__), "the worker's traceback is lost"
        e = await raises(RuntimeError, k.pool(fail, TwoArgs, 1, 2), "TwoArgs: 1 2")
        assert "in fail" in str(e.__cause__), "the worker's traceback is lost"
        await raises(NoCause, k.pool(fail, NoCause))
        await raises(RuntimeError, k.pool(fail, BadStr, 1, 2))
        await raises(RuntimeError, k.pool(fail, BadRepr))
        await raises(RuntimeError, k.pool(sys.exit, 3), "SystemExit")
        await raises(Exception, k.pool(lambda: 1), "ickl")
        await raises(FileNotFoundError, k.pool(id, FailsToDump()))
        await raises(RuntimeError, k.pool(id, FailsToDump(SystemExit)), "SystemExit")
        await raises(FileNotFoundError, k.pool(id, FailsToLoad()))
        await raises(RuntimeError, k.pool(FailsToDump), "did not pickle")
        await raises(RuntimeError, k.pool(threading.Lock), "did not pickle")
        await raises(FileNotFoundError, k.pool(FailsToLoad))
        assert await k.pool(os.getpid) == worker, "an error cost the worker"


@together
async def pickling_stays_off_the_loop():
    async with kosut.Kosut(workers=1) as k:
        await k.pool(id, Traveler())
        assert thread_name() not in [*Traveler.dumped_on, await k.pool(Traveler)], "pickled on the event loop's thread"


@together
async def a_crash_fails_only_its_job():
    """The job beside it finishes, the crashed one's child ends, and the pool goes on."""
    async with kosut.Kosut(workers=2) as k, Port() as jobs, Port() as children:
        beside = start(k.pool(hold, jobs.number))
        neighbour = await jobs.up()
        crash = start(k.pool(leave_child, children.number, jobs.number, crash=True))
        child, crashing = await children.up(), await jobs.up()
        crashing.let_go()
        e = await raises(kosut.WorkerDied, crash)
        assert (e.pid, e.exitcode, e.starting) == (crashing.pid, 3, False), e
        await child.ended(PROMPT)
        neighbour.let_go()
        assert await beside == neighbour.pid
        await full(k)


@together
async def a_segfault_is_a_crash():
    await raises(kosut.WorkerDied, kosut.process(faulthandler._sigsegv))  # a real one, raised in C


@together
async def a_replacement_starts_at_once():
    async with kosut.Kosut(workers=1) as k:
        await raises(kosut.WorkerDied, k.pool(os._exit, 3))
        assert k._idle, "no replacement was started"
        spare = k._idle[0]
        assert await k.pool(os.getpid) == spare.proc.pid, "the next job did not use the replacement"


@together
async def a_dead_waiter_thread_hangs_nothing():
    async with kosut.Kosut(workers=1) as k:
        await k.pool(square, 1)
        k._idle[0].proc.join = sys.exit  # the waiter's error handler now ends its thread: only the 1 s check is left
        await raises(kosut.WorkerDied, k.pool(os._exit, 3))


@alone
async def no_worker_can_be_made():
    """Out of handles: a crash is still reported, a job that needs a worker fails, and neither costs the slot."""
    async with kosut.Kosut(workers=1) as k:
        await k.pool(square, 1)
        real, kosut._Worker = kosut._Worker, lambda priority: fail(OSError, "too many open files")
        try:
            await raises(kosut.WorkerDied, k.pool(os._exit, 3))
            await raises(OSError, k.pool(square, 3))
        finally:
            kosut._Worker = real
        assert await k.pool(square, 3) == 9


# MARK: stopping
@together
async def a_cancel_ends_the_job_and_its_child():
    async with kosut.Kosut(workers=1) as k, Port() as port:
        job = start(k.pool(with_child, port.number))
        child = await port.up()
        job.cancel()
        await child.ended(PROMPT)
        assert await k.pool(square, 3) == 9


@together
async def a_timeout_ends_the_whole_tree():
    limit = asyncio.timeout(None)

    async def limited():
        async with limit:
            await kosut.process(with_child, port.number, deep=True)
    async with Port() as port:
        job = start(limited())
        grandchild = await port.up()
        limit.reschedule(0)  # it runs out now, not at a guessed time
        await raises(TimeoutError, job)
        await grandchild.ended(PROMPT)


@together
async def a_failed_map_cancels_the_rest():
    async with kosut.Kosut(workers=2) as k, Port() as port:
        await raises(ValueError, k.map(fail_or_hold, [0] + [port.number] * 20), "first")
        await full(k)  # hangs if one of them still runs


@together
async def a_waiting_job_never_starts_after_cancel_or_close():
    """close: the running job finishes, then its worker and what it left end; another pool does not wait."""
    async with kosut.Kosut(workers=1) as k, kosut.Kosut(workers=1) as other:
        async with Port() as me, Port() as children, Port() as never:
            running = start(k.pool(leave_child, children.number, me.number))
            child, job = await children.up(), await me.up()
            cancelled, queued = [start(k.pool(hold, never.number)) for _ in range(2)]
            assert await other.pool(square, 3) == 9
            cancelled.cancel()
            k.close()
            job.let_go()
            await running
            await raises(asyncio.CancelledError, cancelled)
            for refused in queued, k.pool(square, 1), k.process(square, 1):
                await raises(RuntimeError, refused, "closed")
            await child.ended(PROMPT)
            assert never.calls.empty(), "a job that waited for a slot still ran"


@alone  # the gate is an environment variable
async def a_worker_still_starting():
    """Slow imports: a cancel ends it before the job runs, and its death fails the job, whatever its size."""
    async with kosut.Kosut(workers=1) as k, Port() as gate, Port() as never:
        os.environ["KOSUT_TEST_GATE"] = str(gate.number)
        try:
            for size in 50_000_000, 1:  # the large one blocks the send to a worker that does not read yet
                job = start(k.process(len, bytes(size)))
                os.kill((await gate.up()).pid, 9)
                assert (await raises(kosut.WorkerDied, job)).starting
            if POSIX:  # Ctrl+C reaches it too, until it has a process group of its own
                job = start(k.process(square, 3))
                worker = await gate.up()
                os.kill(worker.pid, signal.SIGINT)
                worker.let_go()
                assert await job == 9
            for run in k.process, k.pool:
                job = start(run(hold, never.number))
                worker = await gate.up()
                job.cancel()
                await worker.ended(PROMPT)
            spare = await gate.up()  # the pool's replacement
            before = set(kosut._live)
            job = start(k.process(hold, never.number))
            while not (unborn := kosut._live - before):
                await asyncio.sleep(0)
            (unborn,) = unborn
            job.cancel()  # its process does not exist yet: it must end as soon as it does, not when it has started up
            while unborn.proc.pid is None or unborn.proc.is_alive():
                await asyncio.sleep(0.05)
        finally:
            del os.environ["KOSUT_TEST_GATE"]
        spare.let_go()
        assert await k.pool(square, 3) == 9, "the slot is lost"
        assert never.calls.empty(), "a job cancelled during the start still ran"


@together
async def what_ignores_sigterm_is_killed_after_the_grace():
    """A cancelled job, and a child whose job returned or crashed. Windows ends them at once."""
    async def killed(held):
        took = await held.ended(KILLED)
        assert not POSIX or took > GRACE - 1, f"killed after {took:.1f} s, before the grace was over"

    async def job():
        async with kosut.Kosut(workers=1) as k, Port() as port:
            task = start(k.pool(hold, port.number, stubborn=True))
            held = await port.up()
            task.cancel()
            await raises(asyncio.CancelledError, task)  # at once: the grace is counted from here
            await killed(held)
            assert await k.pool(square, 3) == 9

    async def child(crash):
        async with Port() as children, Port() as me:
            task = start(kosut.process(leave_child, children.number, me.number, True, crash))
            held = await children.up()
            (await me.up()).let_go()
            await (raises(kosut.WorkerDied, task) if crash else task)
            await killed(held)
    await asyncio.gather(job(), child(crash=False), child(crash=True))


@together
async def a_closed_loop_leaves_no_job():
    """Its loop closes while it runs: it still ends, by SIGKILL if it must, and is reaped."""
    k, up = kosut.Kosut(workers=1), threading.Event()

    async def leave_running():
        start(k.pool(hold, port.number, stubborn=True))
        await asyncio.to_thread(up.wait, LIMIT)
    async with Port() as port:
        loop = start(kosut.thread(asyncio.run, leave_running()))
        job = await port.up()
        up.set()
        await loop
        await job.ended(KILLED)
        while POSIX:
            try:
                os.kill(job.pid, 0)  # a zombie counts
            except ProcessLookupError:
                break
            await asyncio.sleep(0.05)
    k.close()


if POSIX:
    @together
    async def a_job_may_catch_sigterm():
        async with Port() as port:
            job = start(kosut.process(cleans_up, port.number))
            held = await port.up()
            job.cancel()
            assert (await port.up()).pid == held.pid, "its handler did not run"

    @together
    async def a_fork_in_a_job_does_not_answer_for_it():
        async with kosut.Kosut(workers=1) as k:
            assert [await k.pool(forks), await k.pool(square, 3), await k.pool(square, 4)] == ["the parent", 9, 16]

    @alone
    async def a_fork_of_the_caller_leaves_its_workers():
        async with kosut.Kosut(workers=1) as k, Port() as port:
            job = start(k.pool(hold, port.number))
            held = await port.up()
            if (copy := os.fork()) == 0:
                try:
                    kosut._close_all()  # what its exit runs
                finally:
                    os._exit(0)
            await asyncio.to_thread(os.waitpid, copy, 0)
            held.let_go()
            assert await job == held.pid
else:
    @together
    async def ctrl_c_is_the_callers():
        """A console sends it to the workers too: the caller decides, its running jobs go on."""
        assert await kosut.pool(signal.getsignal, signal.SIGINT) == signal.SIG_IGN


# MARK: event loops and memory
@together
async def one_event_loop_at_a_time():
    async with kosut.Kosut(workers=1) as k:
        async def busy():  # more jobs than workers, so they wait on the loop's own semaphore
            return await asyncio.gather(*(k.pool(square, i) for i in range(4)))
        for _ in range(2):
            assert await kosut.thread(asyncio.run, busy()) == [0, 1, 4, 9]
        assert await busy() == [0, 1, 4, 9]
        await raises(RuntimeError, kosut.thread(asyncio.run, k.pool(square, 2)), "event loop")


@together
async def two_loops_may_take_turns():
    """A loop stops with a job still waiting for a slot, another uses the pool, and the first goes on."""
    def turns():
        k, first, second = kosut.Kosut(workers=1), asyncio.new_event_loop(), asyncio.new_event_loop()
        jobs = [first.create_task(k.pool(square, i)) for i in range(3)]
        first.run_until_complete(asyncio.sleep(0))
        assert second.run_until_complete(k.pool(square, 5)) == 25
        assert first.run_until_complete(asyncio.wait_for(asyncio.gather(*jobs), LIMIT / 2)) == [0, 1, 4]
        k.close()
        first.close()
        second.close()
    await kosut.thread(turns)


@alone
async def nothing_is_kept():
    """Arguments, results and timers go when the call ends: not at the next job, the next check or the next gc."""
    async def gone(ref):
        if not sys._is_gil_enabled():  # there an object is freed when the thread that made it runs again
            await k.pool(square, 1)
        for _ in range(10):
            await asyncio.sleep(0.05)
            if ref() is None:
                return True

    def timers():
        return sum(not t.cancelled() for t in asyncio.get_running_loop()._scheduled)
    async with kosut.Kosut(workers=1) as k:
        before = timers()
        await k.pool(square, 1)
        assert timers() == before, "a finished job left its 1 s check running"
        gc.disable()
        try:
            assert await gone(weakref.ref(await k.pool(Blob))), "a finished job kept its result"
            for run, job in (k.pool, id), (k.pool, fail_with), (kosut.thread, fail_with):
                blob = Blob()
                ref = weakref.ref(blob)
                await (run(job, blob) if job is id else raises(ValueError, run(job, blob)))
                del blob
                assert await gone(ref), f"{run.__name__}({job.__name__}) kept its arguments"
        finally:
            gc.enable()


def open_handles():
    """How many system handles (Windows) or file descriptors this process holds."""
    if POSIX:
        return len(os.listdir("/dev/fd"))
    count, kernel32 = ctypes.c_uint32(), ctypes.WinDLL("kernel32")
    kernel32.GetProcessHandleCount(ctypes.c_void_p(-1), ctypes.byref(count))  # -1: this process
    return count.value


@alone
async def a_worker_stopped_while_starting_leaves_no_handle():
    async def stop_one():
        job = start(kosut.process(square, 1))
        await asyncio.sleep(0.02)
        job.cancel()
        await asyncio.wait([job])

    async def settled():
        while kosut._live - others:
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.3)
        gc.collect()
        return open_handles()
    others = set(kosut._live)  # the shared pool's
    await stop_one()  # what the first one opens for good
    before = await settled()
    for _ in range(20):
        await stop_one()
    kept = await settled() - before
    assert kept < 10, f"20 workers stopped while starting left {kept} handles open"


# MARK: whole programs
def program(*args, **options):
    return asyncio.create_subprocess_exec(sys.executable, *map(str, args), **options)


async def leave(how, me, port):
    """The program of the cases below: it starts something on `port`, and leaves when it is let go on `me`."""
    if how == "printed":
        return await asyncio.gather(*(kosut.pool(print, "printed by a job") for _ in range(3)))
    if how == "while_a_worker_starts":  # a pause between the new process and the data it starts from
        spawn = multiprocessing.util.spawnv_passfds

        def slowly(path, args, fds):
            pid = spawn(path, args, fds)
            time.sleep("spawn_main" in str(args))  # not for the stdlib's resource tracker
            return pid
        multiprocessing.util.spawnv_passfds = slowly
        start(kosut.process(abs, 1))
        return await asyncio.sleep(0.5)
    job = start({"in_a_thread": lambda: kosut.thread(hold, port),
                 "that_cleans_up": lambda: kosut.pool(cleans_up, port),
                 "that_ignores_sigterm": lambda: kosut.pool(hold, port, stubborn=True),
                 "whose_child_ignores_sigterm": lambda: kosut.process(leave_child, port, me, stubborn=True)
                 }.get(how, lambda: kosut.pool(with_child, port))())
    if how == "whose_child_ignores_sigterm":
        await job
    await kosut.thread(hold, me)
    if how == "of_a_killed_program":
        os._exit(0)  # no cleanup at all, like a crash


def leaves_nothing(how, within):
    async def exit_case():
        async with Port() as me, Port() as port:
            p = await program(__file__, "--leave", how, me.number, port.number,
                              creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
            held = await port.up()
            if how == "whose_child_ignores_sigterm":
                (await me.up()).let_go()  # the job: it returns, its child stays
            caller = await me.up()
            if how == "at_ctrl_c":
                p.send_signal(signal.SIGINT if POSIX else signal.CTRL_BREAK_EVENT)
            else:
                caller.let_go()
            await held.ended(within)
            async with asyncio.timeout(within):
                assert await p.wait() == 0 or how == "at_ctrl_c", p.returncode
    exit_case.__name__ = f"exit_ends_a_job_{how}"
    together(exit_case)


for how in "with_a_child", "in_a_thread", "of_a_killed_program", "at_ctrl_c":
    leaves_nothing(how, PROMPT)
for how in "that_ignores_sigterm", "whose_child_ignores_sigterm":
    leaves_nothing(how, KILLED)


@together
async def exit_while_the_loop_runs_on_a_thread():
    """Its loop goes on during the exit: when one job ends, the waiting one must not get a worker nobody would end."""
    async with Port() as me, Port() as port:
        p = await program(__file__, "--on-a-thread", me.number, port.number)
        held = [await port.up() for _ in range(2)]  # kept: dropped, it would close the job's connection
        (await me.up()).let_go()
        try:
            async with asyncio.timeout(KILLED):
                await p.wait()
        finally:
            if p.returncode is None:
                p.kill()


if POSIX:
    @together
    async def exit_lets_a_job_clean_up():
        async with Port() as me, Port() as port:
            p = await program(__file__, "--leave", "that_cleans_up", me.number, port.number)
            held = await port.up()
            (await me.up()).let_go()
            for _ in range(2):
                held = await port.up()
                await asyncio.sleep(0.3)  # time for a second SIGTERM, which would cut it short
                held.let_go()
            assert await p.wait() == 0

    @together
    async def exit_while_a_worker_starts():
        p = await program(__file__, "--leave", "while_a_worker_starts", 0, 0)
        try:
            async with asyncio.timeout(KILLED):
                assert await p.wait() == 0
        finally:
            if p.returncode is None:
                p.kill()


@together
async def prints_reach_a_piped_stdout():
    p = await program(__file__, "--leave", "printed", 0, 0, stdout=subprocess.PIPE)
    out, _ = await p.communicate()
    assert out.count(b"printed by a job") == 3, out


UNGUARDED = """import asyncio, os, kosut
async def main():
    if os.environ.get("COPY"): await asyncio.sleep(600)  # the second copy: a program that never calls kosut
    os.environ["COPY"] = "1"; print(await kosut.pool(abs, 3))
asyncio.run(main())
"""


@together
async def a_main_file_without_the_guard_fails():
    with tempfile.TemporaryDirectory() as folder:
        script = os.path.join(folder, "unguarded.py")
        with open(script, "w") as f:
            f.write(UNGUARDED)
        p = await program(script, stderr=subprocess.PIPE)
        try:
            _, err = await p.communicate()
        finally:
            if p.returncode is None:
                p.kill()
    assert p.returncode and b"died while starting" in err and b"__main__" in err, err


if __name__ == "__main__":
    if sys.argv[1:2] == ["--on-a-thread"]:
        me, port = map(int, sys.argv[2:])
        k = kosut.Kosut(workers=2)

        async def jobs():
            await asyncio.gather(k.pool(hold, port, stubborn=True), k.pool(hold, port), k.pool(hold, port),
                                 return_exceptions=True)
        threading.Thread(target=asyncio.run, args=(jobs(),), daemon=True).start()
        hold(me)
    elif sys.argv[1:2] == ["--leave"]:
        work = leave(sys.argv[2], *map(int, sys.argv[3:]))
        if sys.argv[2] == "at_ctrl_c":
            with contextlib.suppress(KeyboardInterrupt):
                asyncio.run(work)
        else:  # not asyncio.run, which would cancel the job: only kosut's exit hook may end it
            asyncio.new_event_loop().run_until_complete(work)
    else:
        main()
