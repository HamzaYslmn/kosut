![kosut](./docs/banner.webp)

# kosut

Run heavy work from asyncio without blocking the event loop: worker processes with cancel, timeouts and crash
isolation, and threads, behind six calls. No call waits forever on a dead worker. No dependencies.

```bash
uv add kosut
```

## First example

```python
import asyncio
import kosut

def count_primes(n):  # plain CPU work: it would block the event loop
    return sum(all(i % d for d in range(2, int(i**0.5) + 1)) for i in range(2, n))

async def main():
    print(await kosut.pool(count_primes, 100_000))                 # one job on a worker process
    print(await kosut.map(count_primes, [10_000, 20_000, 30_000])) # many jobs in parallel, order kept

if __name__ == "__main__":  # needed: workers import this file (without it they stop with an error)
    asyncio.run(main())
```

## Which call?

| You want to | Call |
|---|---|
| run CPU work: pure Python, a C or Rust extension | `await kosut.pool(fn, *args, **kwargs)` |
| run it over many items | `await kosut.map(fn, items)` |
| run a long job, or one that may crash or leak memory | `await kosut.process(fn, *args, **kwargs)` |
| run a program (a CLI, a compiled binary) | `await kosut.process(run_tool, args)`, where `run_tool` calls `subprocess.run` |
| run a call that waits (a file, a socket), or CPU work on free-threaded Python | `await kosut.thread(fn, *args, **kwargs)` |
| map over threads from sync code, such as inside a job | `kosut.threads(fn, items)` |
| start a coroutine and not wait for it | `kosut.background(coro)` |
| keep heavy jobs from starving light ones | a second pool: `kosut.Kosut(workers=2)` |

A job is a module-level function, not a lambda: it is sent to the worker by name, and its arguments and result are
copied with pickle. In a notebook or the REPL, put jobs in an importable module.

## Stopping a job

Cancel the `await`, or time it out with `asyncio.timeout()`:

```python
async with asyncio.timeout(60):
    await kosut.process(solve, job)
```

The OS then ends the job with every process it started: `SIGTERM` to its process group on Linux and macOS (a job can
catch it to clean up; one that ignores it gets `SIGKILL` 5 s later), at once on Windows. A cancelled `pool` job's
worker is replaced by a fresh one. The same happens if your program exits or crashes with jobs running, or a worker
crashes: nothing is left behind, and your program's exit waits at most 5 s. If your program is killed outright on
Linux or macOS, a child of the job that ignores `SIGTERM` can outlive it, and a job deep in C code stops when that
code returns.

A thread cannot be stopped: a cancelled `kosut.thread` returns at once and the call runs on, and exit does not wait for
it. A process that left the job's group (a daemon, a new session) is not ended. The timeout also counts the wait for a
free worker and a new worker's start (about 0.3 s, more with heavy imports).

## Errors

- An exception in a job is raised at the `await`, with the worker's traceback attached.
- A worker crash (segfault, out of memory) fails only its own job, with `kosut.WorkerDied` (`.exitcode`, `.pid`);
  the pool replaces the worker. A worker that dies before it serves says so (`.starting`), with the guard hint.
- `sys.exit()` in a job comes back as a `RuntimeError`; it never stops your program.

## Settings

The module-level calls share a default pool; for other settings, make your own:

```python
heavy = kosut.Kosut(workers=2)
await heavy.pool(render, page)

async with kosut.Kosut(workers=1) as k:   # its workers stop when the block ends
    await k.map(check, items)
```

| Setting | Default | Meaning |
|---|---|---|
| `workers` | `$KOSUT_WORKERS`, else CPUs - 1 | `pool` and `map` jobs, and `threads`, at once; extra jobs wait their turn. `process` and `thread` are not capped |

CPUs respects the container's CPU limit (cgroup v2). `map` chunks its items by itself. Use a `Kosut` from one event
loop at a time; `asyncio.run` after `asyncio.run` is fine.

## Recipes

```python
# load a model once per worker: cache it in the job's module
_model = None
def predict(x):
    global _model
    _model = _model or load_model()
    return _model(x)

# warm every worker at startup, so the first requests are fast
k = kosut.Kosut(workers=8)
await asyncio.gather(*(k.pool(predict, 0) for _ in range(k.workers)))

# a fresh process per job, at most 4 at once; the time limit counts from the job's turn
limit = asyncio.Semaphore(4)
async with limit:
    async with asyncio.timeout(60):
        await kosut.process(solve, job)

# results as they finish
tasks = [asyncio.ensure_future(kosut.pool(f, x)) for x in xs]
async for task in asyncio.as_completed(tasks):
    print(await task)

# from sync code: workers stay warm between runs
results = asyncio.run(kosut.map(f, xs))
```

`tests/use_cases.py` runs kosut with C and Rust extensions, binaries, subprocess trees, real segfaults and thousands
of cancels. Python 3.14+, tested on 3.14, 3.15 and free-threaded 3.14t.

## Compared

The same scenarios on kosut 1.0.2 and the libraries you would otherwise reach for, 4 workers each, Windows / Linux
(Docker on the same desktop). Medians; the full tables, setup and every range are in
[docs/benchmarks.md](https://github.com/HamzaYslmn/kosut/blob/main/docs/benchmarks.md).

| | tiny job round trip | 20000 tiny jobs at once | worst loop stall meanwhile | map, 200000 items | 1 MB in and out |
|---|---|---|---|---|---|
| **kosut** | 87 / 259 us | 6716 / 2951 per s | 22 / 15 ms | 0.023 / 0.040 s | 2.5 / 3.0 ms |
| ProcessPoolExecutor | 273 / 392 us | 2920 / 3469 per s | 12 / 3 ms | 0.053 / 0.066 s | 2.5 / 4.4 ms |
| pebble | 240 / 376 us | 4743 / 4878 per s | 1 / 3 ms | 0.193 / 0.179 s | 2.6 / 3.6 ms |
| loky | 360 / 439 us | 2755 / 3717 per s | 7 / 3 ms | 0.060 / 0.068 s | 2.7 / 4.5 ms |
| anyio | 71 / 156 us | 16558 / 12026 per s | 271 / 192 ms | 0.024 / 0.023 s | 3.3 / 4.7 ms |
| trio-parallel | 68 / 158 us | 14713 / 9382 per s | 0 / 0 ms | 0.022 / 0.025 s | 1.9 / 5.6 ms |
| mpire | 218 / 351 us | 6605 / 4140 per s | 2 / 4 ms | 2.73 / 0.59 s | 2.7 / 4.6 ms |
| aiomultiprocess | 46.8 / 10.5 ms | 12435 / 14567 per s | 570 / 220 ms | 8.6 / 11.4 s | 47 / 12 ms |

| | next job after a cancel | timeout of a job that started a child | caller killed outright | exit with a job running | a worker crashes | `sys.exit()` in a job |
|---|---|---|---|---|---|---|
| **kosut** | 0.0005 s | child ended | nothing left | 0.02 s, nothing left | only that job fails | an ordinary error |
| ProcessPoolExecutor | none in 15 s | job and child left running | all left running | waits for the job | the pool breaks | stops the caller |
| pebble | 0.001 s | child left running | all left running | child left running | only that job fails | stops the caller |
| loky | none in 15 s | job and child left running | all left running | waits for the job | the pool breaks | stops the caller |
| anyio | 0.33 / 0.06 s | child left running | all left running | child left running | only that job fails | stops the caller |
| trio-parallel | 0.31 / 0.07 s | child left running | all left running | child left running | only that job fails | stops the caller |
| mpire | none in 15 s | job and child left running | all left running | child left running / hangs | the pool hangs | to its error callback |
| aiomultiprocess | jobs never started | job and child left running | all left running | hangs | hangs | hangs |

kosut is the only one that ends everything a job started, in every case. Its cost: tiny jobs pass through a thread
on the caller's side, so anyio and trio-parallel move 2 to 4 times more of them per second, which stops mattering
once a job runs for a few milliseconds.

## License

[GNU AGPL v3](https://github.com/HamzaYslmn/kosut/blob/main/LICENSE) or later. Copyright (C) 2026 Hamza Yeşilmen.
