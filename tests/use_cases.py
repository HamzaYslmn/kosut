"""Real workloads on an installed kosut: `python tests/use_cases.py [case ...]`.

CPU work beside a server, a storm of cancels, C and Rust extensions, a compiled binary. What kosut promises job by job
is in smoke_test.py. A case whose tool is missing is skipped, not failed.
"""
import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
import time

import kosut
from harness import PROMPT, Port, Skip, alone, full, main, raises, square


# MARK: jobs (module level, so they pickle)
def fib(n):
    return n if n < 2 else fib(n - 1) + fib(n - 2)


def numpy_sum(a):
    return float(a.sum())


def numpy_make(n):
    import numpy as np
    return np.arange(n, dtype=np.float64)


def rust_validate(values):
    from pydantic_core import SchemaValidator, core_schema
    return SchemaValidator(core_schema.list_schema(core_schema.int_schema())).validate_python(values)


def run_binary(args):
    return subprocess.run(args, capture_output=True, text=True, check=True).stdout.strip()


# MARK: helpers
async def worst_ping(work):
    """The longest an asyncio TCP server in this loop takes to answer while `work` runs, in seconds; and its result."""
    async def echo(reader, writer):
        while line := await reader.readline():
            writer.write(line)
        writer.close()
    async with await asyncio.start_server(echo, "127.0.0.1", 0) as server:
        reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname())
        work, worst = asyncio.ensure_future(work), 0.0
        while not work.done():
            t = time.perf_counter()
            await asyncio.sleep(0.005)
            writer.write(b"ping\n")
            await reader.readline()
            worst = max(worst, time.perf_counter() - t - 0.005)
        writer.close()
    return worst, await work


async def calm(attempt):
    """One good attempt in three: a busy machine's noise comes and goes, a call that blocks the loop stays."""
    for _ in range(3):
        good, note = await attempt()
        if good:
            return note
    raise AssertionError(note)


# MARK: cases
@alone
async def cpu_work_beside_a_server():
    """Pure Python CPU work: the pool beats running it in this process, and a server here answers meanwhile."""
    workers = kosut._default.workers
    n = max(2 * workers, 16)  # enough work to beat fixed costs on a small, fast machine

    async def attempt():
        t = time.perf_counter()
        expected = [fib(27) for _ in range(n)]
        serial, t = time.perf_counter() - t, time.perf_counter()
        ping, results = await worst_ping(kosut.map(fib, [27] * n))
        pooled = time.perf_counter() - t
        assert results == expected
        return (ping < 0.1 and (workers == 1 or pooled < serial / 1.3),
                f"serial {serial:.2f} s, pool {pooled:.2f} s, worst ping {ping * 1000:.0f} ms")
    await full(kosut._default)  # warm: a process start is not CPU work
    return await calm(attempt)


@alone
async def cancel_storm():
    """Thousands of cancelled jobs on one worker: the loop stays free and the pool recovers."""
    async with kosut.Kosut(workers=1) as k:
        async def storm():
            for _ in range(20):
                tasks = [asyncio.ensure_future(k.pool(time.sleep, 0.01)) for _ in range(100)]
                await asyncio.sleep(0.02)
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        async def attempt():
            ping, _ = await worst_ping(storm())
            assert await k.pool(square, 9) == 81
            # free-threaded Python on macOS stalls ~0.24 s here (measured in CI); every other build stays under 0.1 s
            limit = 0.5 if sys.platform == "darwin" and not sys._is_gil_enabled() else 0.1
            return ping < limit, f"2000 cancels, worst ping {ping * 1000:.0f} ms"
        await k.pool(square, 1)
        return await calm(attempt)


@alone
async def numpy_large_arrays():
    """A C extension and large payloads: an 80 MB array in, a 40 MB array out."""
    try:
        import numpy as np
    except ImportError:
        raise Skip("numpy not installed")
    assert await kosut.pool(numpy_sum, np.ones(10_000_000)) == 10_000_000.0
    b = await kosut.pool(numpy_make, 5_000_000)
    assert b.shape == (5_000_000,) and b[-1] == 4_999_999


@alone
async def rust_extension():
    """pydantic_core inside pool jobs: it validates, and its own error type crosses the process boundary."""
    try:
        import pydantic_core  # noqa: F401
    except ImportError:
        raise Skip("pydantic_core not installed")
    assert await kosut.pool(rust_validate, ["1", 2, "3"]) == [1, 2, 3]
    await raises(Exception, kosut.pool(rust_validate, ["x"]), "integer")


RUST = r"""
use std::{env, io::{Read, Write}, net::TcpStream};
fn main() {
    let n: u64 = env::args().nth(2).unwrap().parse().unwrap();
    if env::args().nth(1).unwrap() == "sum" { println!("{}", (1..=n).sum::<u64>()); return; }
    let mut port = TcpStream::connect(("127.0.0.1", n as u16)).unwrap();
    writeln!(port, "{}", std::process::id()).unwrap();
    let _ = port.read(&mut [0]);
}
"""


@alone
async def rust_binary():
    """A compiled Rust program run by jobs: its output comes back, and a cancel ends it."""
    rustc = shutil.which("rustc")
    if not rustc:
        raise Skip("no Rust compiler")
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        exe = os.path.join(folder, "kosut_rs.exe")
        await kosut.thread(subprocess.run, [rustc, "-O", "-", "-o", exe], input=RUST.encode(), check=True)
        assert await kosut.pool(run_binary, [exe, "sum", "1000000"]) == "500000500000"
        async with Port() as port:
            job = asyncio.ensure_future(kosut.process(run_binary, [exe, "hold", str(port.number)]))
            held = await port.up()
            job.cancel()
            await held.ended(PROMPT)


if __name__ == "__main__":
    main()
