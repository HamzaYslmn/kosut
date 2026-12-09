"""Real-world uses of kosut, run against an installed kosut: `python tests/use_cases.py [case ...]`.

Each case is one kind of workload: pure Python CPU work, a C extension (numpy), a Rust extension (pydantic_core),
a Rust binary, subprocess trees, native crashes, bad pickles, cancel storms, nested and separate pools, per-item deadlines,
blocking calls on threads, a server under load, an I/O and CPU pipeline, Ctrl+C. A case whose tool is missing is skipped, not failed.
"""
import asyncio
import faulthandler
import hashlib
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import zlib

import kosut

faulthandler.dump_traceback_later(120)  # a stall prints every thread's stack, in workers too
CASES = []
HERE = os.path.abspath(__file__)


def case(fn):
    CASES.append(fn)
    return fn


class Skip(Exception):
    pass


# MARK: jobs (module level, so they pickle)
def fib(n):
    return n if n < 2 else fib(n - 1) + fib(n - 2)


def square(x):
    return x * x


def pid(_=None):
    return os.getpid()


def numpy_sum(a):
    return float(a.sum())


def numpy_make(n):
    import numpy as np
    return np.arange(n, dtype=np.float64)


def rust_validate(values):
    from pydantic_core import SchemaValidator, core_schema
    v = SchemaValidator(core_schema.list_schema(core_schema.int_schema()))
    return v.validate_python(values)


def run_binary(args):
    return subprocess.run(args, capture_output=True, text=True, check=True).stdout.strip()


def run_and_wait(args):
    subprocess.run(args)


def stream_lines(n):
    p = subprocess.Popen([sys.executable, "-c", f"for i in range({n}): print('line', i, flush=True)"],
                         stdout=subprocess.PIPE, text=True)
    return [line.strip() for line in p.stdout]


def child_with_grandchild(path):
    """A child Python that starts a grandchild which counts up in `path`: a tree two levels deep."""
    grandchild = f"import time\nfor i in range(600): open({path!r}, 'w').write(str(i)); time.sleep(0.05)"
    child = f"import subprocess, sys\nsubprocess.run([sys.executable, '-c', {grandchild!r}])"
    subprocess.run([sys.executable, "-c", child])


def segfault():
    faulthandler._sigsegv()  # a real SIGSEGV raised in C (ctypes.string_at(0) is caught as OSError on Windows)


def slow(x, secs=1.0):
    time.sleep(secs)
    return x


def returns_lock():
    return threading.Lock()  # does not pickle


class CustomError(Exception):
    def __init__(self, code):
        super().__init__(f"code {code}")
        self.code = code


def raise_custom(code):
    raise CustomError(code)


def exits(code):
    sys.exit(code)


def nested(x):
    return asyncio.run(kosut.pool(square, x))  # a job that runs kosut itself


def digests(chunks):
    """A job that fans out over threads itself: hashlib releases the GIL."""
    return kosut.threads(lambda c: hashlib.sha256(c).hexdigest(), chunks)


def read(path):
    with open(path, "rb") as f:
        return f.read()


def write(path, data):
    with open(path, "wb") as f:
        f.write(data)


_calls = 0


def bump():
    global _calls
    _calls += 1
    return _calls


COUNTER = "import sys, time\nfor i in range(600): open(sys.argv[1], 'w').write(str(i)); time.sleep(0.05)"


async def interrupted(beat):
    """The driver for ctrl_c_stops_everything: jobs with children, then it waits for Ctrl+C."""
    for _ in range(3):
        asyncio.ensure_future(kosut.pool(run_and_wait, [sys.executable, "-c", COUNTER, beat]))
    await asyncio.sleep(120)


# MARK: helpers
_model = None


def predict(x):
    """The README recipe: one model per worker, loaded on first use."""
    global _model
    if _model is None:
        time.sleep(0.3)  # a slow load
        _model = (os.getpid(), time.time())
    return _model[0], x * 2


async def max_lag_during(coro):
    """Run `coro` and measure how late the event loop wakes a 10 ms sleep meanwhile."""
    lags, done = [0.0], False

    async def probe():
        while not done:
            t = time.perf_counter()
            await asyncio.sleep(0.01)
            lags.append(time.perf_counter() - t - 0.01)
    p = asyncio.ensure_future(probe())
    try:
        return await coro, max(lags)
    finally:
        done = True
        await p


async def until(check, what, limit=10):
    t = time.monotonic()
    while not check():
        assert time.monotonic() - t < limit, what
        await asyncio.sleep(0.05)


def counting(path):
    """Whether something still writes to `path`."""
    a = open(path).read()
    time.sleep(0.5)
    return open(path).read() != a


def tmp(name):
    return os.path.join(tempfile.mkdtemp(), name)


# MARK: cases
@case
async def cpu_work_runs_in_parallel():
    """Pure Python CPU work: the pool beats running it in one process, and the event loop stays free."""
    n = max(2 * kosut._default.workers, 16)  # enough work to beat fixed costs on a small, fast machine
    t = time.perf_counter()
    for _ in range(n):
        fib(27)
    serial = time.perf_counter() - t
    await kosut.map(fib, [20] * kosut._default.workers)  # warm every worker: a cold start is not CPU work
    t = time.perf_counter()
    results, lag = await max_lag_during(kosut.map(fib, [27] * n))
    pooled = time.perf_counter() - t
    assert results == [fib(27)] * n
    if kosut._default.workers > 1:
        assert pooled < serial / 1.3, f"no speed-up: serial {serial:.2f} s, pool {pooled:.2f} s"
    assert lag < 0.1, f"the event loop stalled {lag * 1000:.0f} ms"
    return f"serial {serial:.2f} s, pool {pooled:.2f} s, worst loop lag {lag * 1000:.0f} ms"


@case
async def numpy_large_arrays():
    """A C extension and large payloads: an 80 MB array in, a 40 MB array out."""
    try:
        import numpy as np
    except ImportError:
        raise Skip("numpy not installed")
    a = np.ones(10_000_000)
    t = time.perf_counter()
    assert await kosut.pool(numpy_sum, a) == 10_000_000.0
    b = await kosut.pool(numpy_make, 5_000_000)
    assert b.shape == (5_000_000,) and b[-1] == 4_999_999
    return f"80 MB in + 40 MB out in {time.perf_counter() - t:.2f} s"


@case
async def rust_extension():
    """A Rust extension module (pydantic_core) used inside pool jobs."""
    try:
        import pydantic_core  # noqa: F401
    except ImportError:
        raise Skip("pydantic_core not installed")
    assert await kosut.pool(rust_validate, ["1", 2, "3"]) == [1, 2, 3]
    try:
        await kosut.pool(rust_validate, ["x"])
        raise AssertionError("must fail validation")
    except Exception as e:
        assert "int" in str(e).lower(), e
    return "validates and raises across the process boundary"


RUST = r"""
use std::{env, fs, thread, time::Duration};
fn main() {
    let a: Vec<String> = env::args().collect();
    match a[1].as_str() {
        "sum" => { let n: u64 = a[2].parse().unwrap(); println!("{}", (1..=n).sum::<u64>()); }
        "beat" => for i in 0..600 { fs::write(&a[2], i.to_string()).unwrap(); thread::sleep(Duration::from_millis(50)); },
        _ => std::process::exit(2),
    }
}
"""


@case
async def rust_binary():
    """A compiled Rust program run by jobs: its output comes back, and a cancel ends it."""
    rustc = shutil.which("rustc")
    if not rustc:
        raise Skip("no Rust compiler")
    d = tempfile.mkdtemp()
    src, exe = os.path.join(d, "main.rs"), os.path.join(d, "kosut_rs" + (".exe" if os.name == "nt" else ""))
    open(src, "w").write(RUST)
    subprocess.run([rustc, "-O", src, "-o", exe], check=True, capture_output=True)
    assert await kosut.pool(run_binary, [exe, "sum", "1000000"]) == "500000500000"
    beat = os.path.join(d, "beat")
    task = asyncio.ensure_future(kosut.process(run_and_wait, [exe, "beat", beat]))
    await until(lambda: os.path.exists(beat), "the Rust program never started")
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await asyncio.sleep(1)
    assert not counting(beat), "the Rust program outlived the cancel"
    return "output returned; a cancelled Rust program was ended"


@case
async def subprocess_trees():
    """Jobs that manage subprocesses: output is streamed back, and a timeout kills a two-level tree."""
    assert await kosut.pool(stream_lines, 3) == ["line 0", "line 1", "line 2"]
    beat = tmp("beat")
    try:
        async with asyncio.timeout(2):
            await kosut.process(child_with_grandchild, beat)
        raise AssertionError("must time out")
    except TimeoutError:
        pass
    await asyncio.sleep(1)
    assert os.path.exists(beat) and not counting(beat), "the grandchild outlived the timeout"
    return "streamed output; a timeout ended child and grandchild"


@case
async def native_crash():
    """A segfault fails only its own job; the job beside it finishes and the pool goes on."""
    crash, other = await asyncio.gather(kosut.pool(segfault), kosut.pool(slow, 7), return_exceptions=True)
    assert isinstance(crash, kosut.WorkerDied), crash
    assert other == 7, other
    assert await kosut.pool(square, 5) == 25
    return f"WorkerDied, exit code {crash.exitcode}; the neighbour finished"


@case
async def bad_pickles_and_errors():
    """Unpicklable jobs and results, custom exceptions and sys.exit are each the job's own error."""
    try:
        await kosut.pool(lambda: 1)
        raise AssertionError("a lambda must not pickle")
    except AssertionError:
        raise
    except Exception:
        pass
    try:
        await kosut.pool(returns_lock)
        raise AssertionError("a lock must not pickle")
    except RuntimeError as e:
        assert "pickle" in str(e), e
    try:
        await kosut.pool(raise_custom, 42)
        raise AssertionError("must raise")
    except CustomError as e:
        assert e.code == 42 and "raise_custom" in str(e.__cause__)
    try:
        await kosut.pool(exits, 3)
        raise AssertionError("must raise")
    except RuntimeError as e:
        assert "SystemExit" in str(e), e
    assert await kosut.pool(square, 6) == 36
    return "each failed alone; the pool kept working"


@case
async def cancel_storm():
    """Thousands of cancelled jobs on one worker: the loop stays free and the pool recovers."""
    async with kosut.Kosut(workers=1) as k:
        await k.pool(square, 1)

        async def storm():
            for _ in range(20):
                tasks = [asyncio.ensure_future(k.pool(slow, i, 0.01)) for i in range(100)]
                await asyncio.sleep(0.02)
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        t = time.perf_counter()
        _, lag = await max_lag_during(storm())
        assert await asyncio.wait_for(k.pool(square, 9), 30) == 81
    # free-threaded Python on macOS stalls ~0.24 s in this storm (measured in CI); Linux, Windows and the GIL build
    # stay under 0.1 s
    limit = 0.5 if sys.platform == "darwin" and not sys._is_gil_enabled() else 0.1
    assert lag < limit, f"the event loop stalled {lag * 1000:.0f} ms"
    return f"2000 cancels in {time.perf_counter() - t:.1f} s, worst loop lag {lag * 1000:.0f} ms"


@case
async def nested_and_separate_pools():
    """A job may run kosut itself; separate Kosut instances do not wait on each other."""
    assert await kosut.process(nested, 4) == 16
    async with kosut.Kosut(workers=1) as busy, kosut.Kosut(workers=1) as free:
        await free.pool(square, 1)
        blocker = asyncio.ensure_future(busy.pool(slow, 1, 3))
        await asyncio.sleep(0.5)
        t = time.perf_counter()
        assert await free.pool(square, 2) == 4
        quick = time.perf_counter() - t
        await blocker
    assert quick < 1, f"a separate pool waited {quick:.1f} s"
    return f"nested job ok; separate pool answered in {quick * 1000:.0f} ms"


@case
async def many_processes_and_taskgroups():
    """Many own-process jobs at once, and jobs under asyncio.TaskGroup with a failing sibling."""
    pids = await asyncio.gather(*(kosut.process(pid) for _ in range(12)))
    assert len(set(pids)) == 12
    try:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(kosut.pool(slow, 1, 2))
            tg.create_task(kosut.pool(raise_custom, 1))
        raise AssertionError("must raise")
    except ExceptionGroup as eg:
        assert eg.subgroup(CustomError) is not None
    assert await kosut.pool(square, 3) == 9
    return "12 own processes; TaskGroup cancelled the sibling and the pool went on"


@case
async def warm_model_per_worker():
    """The README recipes: warming every worker loads the model once each; later calls reuse it."""
    k = kosut.Kosut(workers=3)
    warm = await asyncio.gather(*(k.pool(predict, 0) for _ in range(3)))
    assert len({p for p, _ in warm}) == 3, f"warm-up reached {len({p for p, _ in warm})} of 3 workers"
    t = time.perf_counter()
    later = await asyncio.gather(*(k.pool(predict, i) for i in range(30)))
    took = time.perf_counter() - t
    assert {p for p, _ in later} <= {p for p, _ in warm}, "a call landed on a new worker"
    assert [y for _, y in later] == [i * 2 for i in range(30)]
    assert took < 0.3, f"a warm call loaded the model again: {took:.2f} s"
    k.close()
    return f"3 workers warmed, 30 calls in {took * 1000:.0f} ms"


@case
async def per_item_deadlines():
    """A batch where each item has its own deadline: the slow ones time out alone, the rest arrive, the pool goes on."""
    async with kosut.Kosut(workers=4) as k:
        await asyncio.gather(*(k.pool(slow, 0, 0.5) for _ in range(4)))  # warm: the deadlines then time jobs only

        async def one(i):
            async with asyncio.timeout(3):
                return await k.pool(slow, i, 30 if i % 4 == 0 else 0.05)
        t = time.perf_counter()
        results = await asyncio.gather(*(one(i) for i in range(12)), return_exceptions=True)
        took = time.perf_counter() - t
        assert [i for i, r in enumerate(results) if isinstance(r, TimeoutError)] == [0, 4, 8], results
        assert [r for r in results if not isinstance(r, BaseException)] == [i for i in range(12) if i % 4]
        assert await asyncio.wait_for(k.pool(square, 3), 15) == 9
    assert took < 5, f"the batch took {took:.1f} s"
    return f"3 of 12 timed out, 9 arrived, in {took:.1f} s; the pool went on"


@case
async def blocking_calls_on_threads():
    """Many calls that wait (files, sockets, sleep) at once: none queues behind another, the loop stays free."""
    t = time.perf_counter()
    _, lag = await max_lag_during(asyncio.gather(*(kosut.thread(time.sleep, 0.3) for _ in range(200))))
    took = time.perf_counter() - t
    assert took < 2, f"200 waiting calls took {took:.1f} s: they queued"
    assert lag < 0.1, f"the event loop stalled {lag * 1000:.0f} ms"
    return f"200 x 0.3 s waits in {took:.2f} s, worst loop lag {lag * 1000:.0f} ms"


@case
async def server_stays_responsive():
    """An asyncio TCP server answers pings while the pool runs heavy CPU work."""
    async def echo(reader, writer):
        while line := await reader.readline():
            writer.write(line)
            await writer.drain()
        writer.close()
    server = await asyncio.start_server(echo, "127.0.0.1", 0)
    reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
    await kosut.map(fib, [20] * kosut._default.workers)  # warm: the case times serving, not start-up
    heavy = asyncio.ensure_future(kosut.map(fib, [30] * (2 * kosut._default.workers)))
    waits = []
    while not heavy.done() or len(waits) < 20:
        t = time.perf_counter()
        writer.write(b"ping\n")
        await writer.drain()
        assert await reader.readline() == b"ping\n"
        waits.append(time.perf_counter() - t)
        await asyncio.sleep(0.005)
    await heavy
    writer.close()
    server.close()
    worst = max(waits)
    assert worst < 0.1, f"a ping waited {worst * 1000:.0f} ms behind CPU work"
    return f"{len(waits)} pings during the work, worst {worst * 1000:.1f} ms"


@case
async def io_cpu_pipeline():
    """Per file: read on a thread, compress on the pool, write on a thread; every file round-trips."""
    d = tempfile.mkdtemp()
    paths = [os.path.join(d, f"f{i}") for i in range(16)]
    for i, path in enumerate(paths):
        write(path, os.urandom(1000) * 1000 + bytes([i]))  # 1 MB, compressible

    async def handle(path):
        packed = await kosut.pool(zlib.compress, await kosut.thread(read, path), 6)
        await kosut.thread(write, path + ".z", packed)
    t = time.perf_counter()
    await asyncio.gather(*(handle(p) for p in paths))
    took = time.perf_counter() - t
    assert all(zlib.decompress(read(p + ".z")) == read(p) for p in paths)
    return f"16 MB read, compressed and written in {took:.2f} s"


@case
async def threads_inside_a_job():
    """A pool job that fans out over threads (kosut.threads), the way a solver backfills its own work."""
    chunks = [os.urandom(1 << 20) for _ in range(8)]
    assert await kosut.pool(digests, chunks) == [hashlib.sha256(c).hexdigest() for c in chunks]
    return "8 chunks hashed on threads inside a worker"


@case
async def results_as_they_finish():
    """asyncio.as_completed over pool jobs: the quick ones arrive first."""
    async with kosut.Kosut(workers=3) as k:
        await asyncio.gather(*(k.pool(slow, 0, 0.3) for _ in range(3)))  # warm
        jobs = [k.pool(slow, secs, secs) for secs in (0.9, 0.1, 0.5)]
        order = [await job for job in asyncio.as_completed(jobs)]
    assert order == [0.1, 0.5, 0.9], order
    return "finished in the order of their length"


@case
async def ctrl_c_stops_everything():
    """Ctrl+C on a program with jobs running: it exits within seconds and their children end."""
    beat = tmp("beat")
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    driver = subprocess.Popen([sys.executable, HERE, "--interrupted", beat], creationflags=flags)
    try:
        await until(lambda: os.path.exists(beat), "the jobs never started", 20)
        t = time.perf_counter()
        driver.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
        await asyncio.to_thread(driver.wait, 15)
        took = time.perf_counter() - t
    finally:
        driver.kill()
    await asyncio.sleep(0.5)
    assert not counting(beat), "a job's child outlived Ctrl+C"
    assert took < 8, f"Ctrl+C took {took:.1f} s to exit"
    return f"exited {took:.1f} s after Ctrl+C, children gone"


@case
async def pool_keeps_state_process_forgets():
    """Module state lives on in a warm worker, never across process() calls: pick per job."""
    async with kosut.Kosut(workers=1) as k:
        assert [await k.pool(bump) for _ in range(3)] == [1, 2, 3]
    assert [await kosut.process(bump) for _ in range(2)] == [1, 1]
    return "pool: 1, 2, 3; process: 1, 1"


async def main(names):
    picked = [c for c in CASES if not names or c.__name__ in names]
    failed = 0
    for c in picked:
        t = time.perf_counter()
        try:
            note = await c()
            print(f"PASS  {c.__name__:32} {time.perf_counter() - t:5.1f} s  {note}", flush=True)
        except Skip as e:
            print(f"SKIP  {c.__name__:32}          {e}", flush=True)
        except BaseException as e:
            failed += 1
            print(f"FAIL  {c.__name__:32} {time.perf_counter() - t:5.1f} s  {type(e).__name__}: {e}", flush=True)
    print(f"{len(picked) - failed}/{len(picked)} cases passed or skipped on {sys.platform}, "
          f"Python {sys.version.split()[0]}, {kosut._default.workers} workers", flush=True)
    return failed


if __name__ == "__main__":
    if sys.argv[1:2] == ["--interrupted"]:
        sys.exit(asyncio.run(interrupted(sys.argv[2])))
    sys.exit(asyncio.run(main(sys.argv[1:])))
