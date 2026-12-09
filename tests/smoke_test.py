"""Run against the built wheel: `uv run --isolated --no-project --with dist/*.whl tests/smoke_test.py`."""
import asyncio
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


def counting_child(path):
    return subprocess.Popen([sys.executable, "-c",
                             f"import time\nfor i in range(600): open({path!r}, 'w').write(str(i)); time.sleep(0.05)"])


def crash_with_child(path):
    """Starts a child that counts up in `path`, then crashes: the child must not outlive the worker."""
    counting_child(path)
    while not os.path.exists(path):
        time.sleep(0.01)
    os._exit(3)


def touch(path):
    open(path, "w").write("ran")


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
    await wait_until(lambda: set(kosut._live) - before, "no worker spawned")
    del os.environ["KOSUT_TEST_SLOW_START"]
    (w,) = set(kosut._live) - before
    return w, task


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

    # settings: its own pool per Kosut, worker recycling, idle timeout, validation
    async with kosut.Kosut(workers=1, max_tasks=1) as k:
        assert len({await k.pool(pid) for _ in range(3)}) == 3, "max_tasks=1 reused a worker"
    async with kosut.Kosut(workers=1, idle_timeout=0.3) as k:
        await k.pool(square, 1)
        await asyncio.sleep(0.8)
        assert not k._idle, "idle_timeout left idle workers"
    async with kosut.Kosut(workers=1, idle_timeout=60) as k:
        for _ in range(50):
            await k.pool(square, 1)
        await asyncio.sleep(1.2)  # the per-job liveness timers expire after 1 s
        assert len(asyncio.get_running_loop()._scheduled) <= 1, "one idle timer per job"
    for bad in ({"workers": 0}, {"max_tasks": -1}, {"idle_timeout": -1}):
        try:
            kosut.Kosut(**bad)
            raise AssertionError(f"{bad} must be refused")
        except ValueError:
            pass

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
    if sys.argv[1:2] in (["exits"], ["dies"]):
        # not asyncio.run, which would cancel the job: only kosut's exit hook may end it
        asyncio.new_event_loop().run_until_complete(child_driver(sys.argv[2], sys.argv[1]))
        sys.exit()
    asyncio.run(main())
    asyncio.run(again())
    took = asyncio.run(check_driver("exits"))
    assert took < 10, f"exit waited {took:.0f} s for a running job"
    asyncio.run(check_driver("dies"))
    print(f"kosut ok, {kosut._default.workers} workers")
