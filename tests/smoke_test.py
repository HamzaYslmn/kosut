"""Run against the built wheel: `uv run --isolated --no-project --with dist/*.whl tests/smoke_test.py`."""
import asyncio
import contextlib
import faulthandler
import gc
import os
import pickle
import signal
import subprocess
import sys
import tempfile
import threading
import time
import weakref

import kosut

faulthandler.dump_traceback_later(120)  # a stall prints every thread's stack, in workers too

if __name__ == "__mp_main__" and os.getenv("KOSUT_TEST_SLOW_START"):
    time.sleep(3)  # only the worker spawned while this is set: a slow start-up, like heavy imports under load


def square(x, times=1):
    return x * x * times


def pid():
    return os.getpid()


def die():
    os._exit(3)  # a hard crash, like a segfault or an OOM kill


def slow_square(x):
    time.sleep(1)
    return x * x


def fail():
    raise ValueError("from the worker")


def size(b):
    return len(b)


class TwoArgs(Exception):
    def __init__(self, a, b):
        super().__init__(f"{a} {b}")


def raise_two_args():
    raise TwoArgs(1, 2)  # does not unpickle on the caller's side


class NoCause(Exception):
    def __setattr__(self, name, value):  # refuses the traceback kosut attaches
        if name == "__cause__":
            raise AttributeError(name)
        super().__setattr__(name, value)


def raise_no_cause():
    raise NoCause("x")


def fail_first_or_sleep(x):
    if x == 0:
        raise ValueError("first")
    time.sleep(0.5)
    return x


def job_with_child(path):
    """Starts a child that counts up in `path` and waits for it: a stop must end both."""
    counting_child(path).wait()


def counting_child(path, ignore_term=False):
    ignore = "import signal; signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" if ignore_term else ""
    return subprocess.Popen([sys.executable, "-c", f"{ignore}import time\n"
                             f"for i in range(600): open({path!r}, 'w').write(str(i)); time.sleep(0.05)"])


def leaves_stubborn_child(path, crash):
    """Leaves a child that ignores SIGTERM, then returns or crashes: the child must still end."""
    counting_child(path, ignore_term=True)
    while not os.path.exists(path):
        time.sleep(0.01)
    if crash:
        os._exit(3)


def crash_with_child(path):
    """Starts a child that counts up in `path`, then crashes: the child must not outlive the worker."""
    counting_child(path)
    while not os.path.exists(path):
        time.sleep(0.01)
    os._exit(3)


def touch(path):
    open(path, "w").write("ran")


def ignores_term(path):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    open(path, "w").write(str(os.getpid()))
    time.sleep(60)


def stop_iteration():
    raise StopIteration


class ExitOnPickle:
    def __reduce__(self):
        raise SystemExit(3)


class BadRepr(StopIteration):
    def __repr__(self):
        raise ValueError("a repr that raises")


def raise_bad_repr():
    raise BadRepr


UNGUARDED = """import asyncio, os, kosut
def square(x): return x * x
async def main():
    if os.environ.get("COPY"): await asyncio.sleep(15)  # the second copy: a program that never calls kosut
    os.environ["COPY"] = "1"; print(await kosut.pool(square, 3))
asyncio.run(main())
"""


class Blob:
    pass


def cleans_up(path):
    """Catches SIGTERM to clean up, as any Unix program may."""
    def on_term(*_):
        open(path, "w").write("cleaned")
        sys.exit()
    signal.signal(signal.SIGTERM, on_term)
    open(path, "w").write("running")
    time.sleep(30)


async def starting(run, *args):
    """Starts run(*args) on a worker that takes 3 s to start; returns the worker and the task."""
    os.environ["KOSUT_TEST_SLOW_START"] = "1"
    before = set(kosut._live)
    task = asyncio.ensure_future(run(*args))
    await wait_until(lambda: any(w.proc.pid for w in set(kosut._live) - before), "no worker spawned")
    del os.environ["KOSUT_TEST_SLOW_START"]
    (w,) = set(kosut._live) - before
    return w, task


def alive(pid):
    try:
        os.kill(pid, 0)  # a zombie counts: kosut must reap what it ends
        return True
    except OSError:
        return False


async def wait_until(check, what, limit=10):
    t = time.monotonic()
    while not check():
        assert time.monotonic() - t < limit, what
        await asyncio.sleep(0.05)


async def ended(beat, what):
    """Waits until the counter in `beat` stays put for 0.6 s; returns how long that took."""
    t = time.monotonic()
    while time.monotonic() - t < 10:
        last = open(beat).read()
        await asyncio.sleep(0.6)
        if open(beat).read() == last:
            return time.monotonic() - t
    raise AssertionError(what)


async def started_with_child(run, beat=None):
    beat = beat or os.path.join(tempfile.mkdtemp(), "beat")
    task = asyncio.ensure_future(run(job_with_child, beat))
    await wait_until(lambda: os.path.exists(beat), "the child never started")
    return task, beat


async def main():
    # pool, map, process, keyword arguments, the worker cap
    workers = kosut._default.workers
    assert await kosut.pool(square, 7) == 49
    assert await kosut.pool(square, 3, times=2) == 18
    assert sorted(await asyncio.gather(*(kosut.pool(square, i) for i in range(10)))) == [i * i for i in range(10)]
    assert len(kosut._live) <= workers, "more workers than the pool size"
    assert await kosut.map(square, range(1000)) == [i * i for i in range(1000)]
    assert await kosut.map(square, []) == []
    assert await kosut.process(square, 5) == 25

    # threads: order kept, at most `workers` at once; the default size comes from KOSUT_WORKERS
    assert kosut.threads(square, range(5)) == [0, 1, 4, 9, 16] and kosut.threads(square, [3]) == [9]
    names = kosut.Kosut(workers=2).threads(lambda _: (time.sleep(0.05), threading.current_thread().name)[1], range(6))
    assert len(set(names)) == 2, names
    os.environ["KOSUT_WORKERS"] = "3"
    assert kosut.Kosut().workers == 3
    del os.environ["KOSUT_WORKERS"]

    # a crash fails only its own job, the pool goes on
    crash, other = await asyncio.gather(kosut.pool(die), kosut.pool(slow_square, 4), return_exceptions=True)
    assert isinstance(crash, kosut.WorkerDied) and crash.exitcode == 3, crash
    assert other == 16, other
    assert await kosut.pool(square, 3) == 9
    async with kosut.Kosut(workers=1) as k:  # the dead worker's replacement starts at once, before the next job
        with contextlib.suppress(kosut.WorkerDied):
            await k.pool(die)
        (spare,) = k._idle
        await wait_until(lambda: spare.proc.pid is not None, "no replacement was started")
        assert await k.pool(pid) == spare.proc.pid, "the next job did not use the replacement"

    # errors keep the worker's traceback; ones that do not unpickle arrive as text; WorkerDied crosses a pipe
    try:
        await kosut.pool(fail)
        raise AssertionError("must raise")
    except ValueError as e:
        assert "fail" in str(e.__cause__), e.__cause__
    try:
        await kosut.pool(raise_two_args)
        raise AssertionError("must raise")
    except RuntimeError as e:
        assert "TwoArgs: 1 2" in str(e) and "raise_two_args" in str(e.__cause__), (e, e.__cause__)
    try:
        async with asyncio.timeout(10):  # it once hung the await
            await kosut.pool(raise_no_cause)
        raise AssertionError("must raise")
    except NoCause:
        pass
    assert pickle.loads(pickle.dumps(kosut.WorkerDied(1, 3))).exitcode == 3

    # map: one failure cancels the rest of the batch
    t = time.monotonic()
    try:
        await kosut.map(fail_first_or_sleep, range(20 * workers))
        raise AssertionError("must raise")
    except ValueError:
        pass
    assert await kosut.pool(square, 2) == 4
    assert time.monotonic() - t < 3, "a failed map left its batch running"

    # a cancel or a timeout ends the job and the process it started, and the pool goes on
    for run in (kosut.pool, kosut.process):
        task, beat = await started_with_child(run)
        task.cancel()
        print(f"{run.__name__}: cancel ended the job and its child in {await ended(beat, 'child left running'):.1f} s")
    t = time.monotonic()
    try:
        async with asyncio.timeout(0.3):
            await kosut.process(slow_square, 2)
        raise AssertionError("must time out")
    except TimeoutError:
        assert time.monotonic() - t < 3
    assert await kosut.pool(square, 6) == 36

    if os.name != "nt":  # a job may catch SIGTERM to clean up
        flag = os.path.join(tempfile.mkdtemp(), "flag")
        task = asyncio.ensure_future(kosut.process(cleans_up, flag))
        await wait_until(lambda: os.path.exists(flag), "the job never started")
        task.cancel()
        await wait_until(lambda: open(flag).read() == "cleaned", "the job's SIGTERM handler did not run")

    # a crash ends the processes its job started too
    beat = os.path.join(tempfile.mkdtemp(), "beat")
    try:
        await kosut.pool(crash_with_child, beat)
        raise AssertionError("must fail")
    except kosut.WorkerDied:
        pass
    await ended(beat, "a crashed worker left its job's child running")

    # a worker still starting (slow imports): a cancel ends it before the job runs
    flag = os.path.join(tempfile.mkdtemp(), "flag")
    w, task = await starting(kosut.process, touch, flag)
    task.cancel()
    await wait_until(lambda: not w.proc.is_alive(), "a worker cancelled while starting kept running", 2)
    assert not os.path.exists(flag), "a job cancelled during worker start-up still ran"

    # a worker killed while starting, with a large or a tiny job sent to it: the job fails, it does not hang
    for payload in (b"x" * 50_000_000, b"x"):
        w, task = await starting(kosut.process, size, payload)
        w.proc.kill()
        try:
            await asyncio.wait_for(task, 10)
            raise AssertionError("must fail")
        except kosut.WorkerDied:
            pass
        except TimeoutError:
            raise AssertionError(f"a {len(payload)} byte job sent to a killed worker hung")

    # an idle worker does not keep its last job's arguments alive
    async with kosut.Kosut(workers=1) as k:
        b = Blob()
        ref = weakref.ref(b)
        await k.pool(id, b)
        del b
        await asyncio.sleep(0.05)
        gc.collect()
        assert ref() is None, "an idle worker kept its last job's arguments"

    # its own pool per Kosut; the per-job checks stop with their job
    async with kosut.Kosut(workers=1) as k:
        assert len({await k.pool(pid) for _ in range(3)}) == 1, "a warm worker was not reused"
        for _ in range(50):
            await k.pool(square, 1)
        await asyncio.sleep(1.2)  # the per-job checks expire after 1 s
        assert not asyncio.get_running_loop()._scheduled, "a finished job left its check running"
    try:
        kosut.Kosut(workers=0)
        raise AssertionError("workers=0 must be refused")
    except ValueError:
        pass

    # the waiter thread dies: the 1 s check still fails the job instead of hanging it
    async with kosut.Kosut(workers=1) as k:
        await k.pool(square, 1)
        (w,) = k._idle
        w.proc.join = None  # the waiter's error handler now raises inside the thread
        try:
            await asyncio.wait_for(k.pool(die), 10)
            raise AssertionError("must fail")
        except kosut.WorkerDied:
            pass
        except TimeoutError:
            raise AssertionError("a dead waiter thread hung the job")

    # odd failures never leave a call waiting: a SystemExit while pickling the arguments, an error whose repr raises
    async with kosut.Kosut(workers=1) as k:
        for call in (lambda: k.pool(square, ExitOnPickle()), lambda: k.process(raise_bad_repr),
                     lambda: kosut.thread(raise_bad_repr)):
            try:
                await asyncio.wait_for(call(), 15)
                raise AssertionError("must raise")
            except RuntimeError:
                pass
        assert await k.pool(square, 3) == 9, "a bad argument cost the worker"

    # a child that ignores SIGTERM still ends after the grace: the job returned, or its worker crashed
    for crash in (False, True):
        beat = os.path.join(tempfile.mkdtemp(), "beat")
        with contextlib.suppress(kosut.WorkerDied):
            await kosut.process(leaves_stubborn_child, beat, crash)
        await asyncio.sleep(kosut._GRACE)
        await ended(beat, f"a child that ignores SIGTERM outlived its job (crash={crash})")

    if os.name != "nt":  # a job running when its event loop closes still gets its SIGKILL, and is reaped
        flag = os.path.join(tempfile.mkdtemp(), "flag")
        k = kosut.Kosut(workers=1)

        async def leave_running():
            asyncio.ensure_future(k.pool(ignores_term, flag))
            await wait_until(lambda: os.path.exists(flag) and open(flag).read(), "the job never started")
        await asyncio.to_thread(asyncio.run, leave_running())
        worker = int(open(flag).read())
        await wait_until(lambda: not alive(worker), "a job outlived its closed loop", kosut._GRACE + 4)

    if os.name != "nt":  # a cancelled job that ignores SIGTERM is killed after the grace, and frees its slot
        flag = os.path.join(tempfile.mkdtemp(), "flag")
        async with kosut.Kosut(workers=1) as k:
            task = asyncio.ensure_future(k.pool(ignores_term, flag))
            await wait_until(lambda: os.path.exists(flag), "the job never started")
            task.cancel()
            t = time.monotonic()
            assert await asyncio.wait_for(k.pool(square, 3), 15) == 9
            assert time.monotonic() - t < kosut._GRACE + 4, "the slot came back late"

    # a main file without the guard: its copy in the worker starts a loop, and the call fails in seconds
    script = os.path.join(tempfile.mkdtemp(), "unguarded.py")
    open(script, "w").write(UNGUARDED)
    t = time.monotonic()
    run = subprocess.run([sys.executable, script], capture_output=True, text=True, timeout=30)
    assert run.returncode and "died while starting" in run.stderr and "__main__" in run.stderr, run.stderr[-800:]
    assert time.monotonic() - t < 10, f"an unguarded main took {time.monotonic() - t:.0f} s to fail"

    # thread: a result, an error, a lambda; a cancel returns at once; odd exits do not hang the await
    assert await kosut.thread(square, 3, times=2) == 18 and await kosut.thread(lambda: 5) == 5
    try:
        await kosut.thread(fail)
        raise AssertionError("must raise")
    except ValueError:
        pass
    for odd in (sys.exit, stop_iteration):
        try:
            await asyncio.wait_for(kosut.thread(odd), 5)
            raise AssertionError("must raise")
        except RuntimeError:
            pass
    later = threading.Event()
    t = time.monotonic()
    try:
        await asyncio.wait_for(kosut.thread(lambda: (time.sleep(0.5), later.set())), 0.1)
    except TimeoutError:
        assert time.monotonic() - t < 0.3, "a cancelled thread call did not return at once"
    await asyncio.sleep(0.6)
    assert later.is_set(), "the thread call did not run on"
    held = threading.Event()  # every thread of asyncio's shared pool is stuck: kosut.thread still runs
    stuck = [asyncio.to_thread(held.wait) for _ in range(min(32, (os.process_cpu_count() or 1) + 4))]
    stuck = [asyncio.ensure_future(s) for s in stuck]
    try:
        assert await asyncio.wait_for(kosut.thread(square, 3), 5) == 9
    finally:
        held.set()
        await asyncio.gather(*stuck)

    # a closed Kosut refuses jobs, and a job still running at close does not bring its worker back
    k = kosut.Kosut(workers=1)
    task = asyncio.ensure_future(k.pool(pid))
    await asyncio.sleep(0)
    k.close()
    await task
    assert not k._idle, "a closed Kosut kept a worker"
    try:
        await k.pool(square, 1)
        raise AssertionError("a closed Kosut must refuse")
    except RuntimeError:
        pass
    k = kosut.Kosut(workers=1)  # a job still waiting for a slot at close never starts
    first, queued = asyncio.ensure_future(k.pool(slow_square, 2)), asyncio.ensure_future(k.pool(touch, "x"))
    await asyncio.sleep(0)
    k.close()
    assert await first == 4
    try:
        await queued
        raise AssertionError("a job queued before close ran after it")
    except RuntimeError:
        pass

    done = asyncio.Event()

    async def mark():
        done.set()

    async def broken():
        raise RuntimeError("logged, not lost")
    kosut.background(mark())
    kosut.background(broken())
    await asyncio.wait_for(done.wait(), 5)
    await asyncio.sleep(0.1)


async def again():
    """A second event loop: tests and scripts call asyncio.run more than once."""
    n = kosut._default.workers + 3
    assert await asyncio.gather(*(kosut.pool(square, i) for i in range(n))) == [i * i for i in range(n)]


async def child_driver(beat, how):
    """Starts a job with a child, then leaves with the job still running: a normal exit, or dying on the spot."""
    if how == "thread":  # a thread call still running at exit
        with open(beat, "w") as f:
            f.write("0")
        try:
            await asyncio.wait_for(kosut.thread(time.sleep, 600), 0.5)
        except TimeoutError:
            return
    if how == "ignores":  # a job that ignores SIGTERM still running at exit
        asyncio.ensure_future(kosut.pool(ignores_term, beat + ".flag"))
        await wait_until(lambda: os.path.exists(beat + ".flag"), "the job never started")
        with open(beat, "w") as f:
            f.write("0")
        return
    await started_with_child(kosut.pool, beat)
    if how == "dies":
        os._exit(0)  # no cleanup at all, like a crash


async def check_driver(how):
    beat = os.path.join(tempfile.mkdtemp(), "beat")
    t = time.monotonic()
    subprocess.run([sys.executable, __file__, how, beat], check=True, timeout=15)
    took = time.monotonic() - t
    await ended(beat, f"the job's child outlived a caller that {how}")
    return took


if __name__ == "__main__":
    if sys.argv[1:2] == ["prints"]:  # pool workers that printed, then are ended at exit
        async def prints():
            await asyncio.gather(*(kosut.pool(print, "printed by a job") for _ in range(3)))
        asyncio.run(prints())
        sys.exit()
    if sys.argv[1:2] in (["exits"], ["dies"], ["thread"], ["ignores"]):
        # not asyncio.run, which would cancel the job: only kosut's exit hook may end it
        asyncio.new_event_loop().run_until_complete(child_driver(sys.argv[2], sys.argv[1]))
        sys.exit()
    asyncio.run(main())
    asyncio.run(again())
    took = asyncio.run(check_driver("exits"))
    assert took < 10, f"exit waited {took:.0f} s for a running job"
    asyncio.run(check_driver("dies"))
    out = subprocess.run([sys.executable, __file__, "prints"], capture_output=True, text=True, timeout=60).stdout
    assert out.count("printed by a job") == 3, f"a job's print was lost on a piped stdout: {out!r}"
    took = asyncio.run(check_driver("thread"))
    assert took < 10, f"exit waited {took:.0f} s for a thread call"
    if os.name != "nt":
        took = asyncio.run(check_driver("ignores"))
        assert took < kosut._GRACE + 8, f"exit waited {took:.0f} s for a job that ignores SIGTERM"
    print(f"kosut ok, {kosut._default.workers} workers")
