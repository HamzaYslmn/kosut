![kosut](./docs/banner.webp)

# kosut

Run heavy work from asyncio without blocking the event loop: worker processes with cancel, timeouts and crash
isolation, and threads. No call waits forever on a dead worker. No dependencies. Python 3.14+.

```bash
uv add kosut
```

```python
import asyncio
import kosut

def count_primes(n):  # plain CPU work: it would block the event loop
    return sum(all(i % d for d in range(2, int(i**0.5) + 1)) for i in range(2, n))

async def main():
    print(await kosut.pool(count_primes, 100_000))                 # one job on a worker process
    print(await kosut.map(count_primes, [10_000, 20_000, 30_000])) # many jobs in parallel, order kept

if __name__ == "__main__":  # needed: workers import this file
    asyncio.run(main())
```

## Which call?

| You want to | Call |
|---|---|
| run CPU work: pure Python, a C or Rust extension | `await kosut.pool(fn, *args, **kwargs)` |
| run it over many items | `await kosut.map(fn, items)` |
| the same, one result at a time: more items or results than fit in memory | `async for r in kosut.stream(fn, items)` |
| run a long job, one that may crash or leak memory, or a program (`fn` calls `subprocess.run`) | `await kosut.process(fn, *args, **kwargs)` |
| run a call that waits (a file, a socket), or CPU work on free-threaded Python | `await kosut.thread(fn, *args, **kwargs)` |
| map over threads in sync code, such as inside a job (it blocks) | `kosut.threads(fn, items)` |
| start a coroutine and not wait for it; the loop's end cancels it | `kosut.background(coro)` |

At most `workers` jobs of `pool`, `map` and `stream` run at once, and the rest wait; `process` and `thread` start at
once, however many there are. `map` groups its items into chunks. `stream` reads its items (an open file, say) as you
take the results and runs one job per item, so give it items worth a job: a millisecond or more.

**What a worker sees.** It imports the function's module and your main file, and gets a pickled copy of the arguments:

- The function must be at the top level of a module: not a lambda, a nested function or an `async def`. In a notebook
  or the REPL, put it in a file and import it.
- What runs under the `__main__` guard does not run in a worker: set up logging and globals at the top of the module.
- A job changes its own copy. A method works too, but `self` stays as it was in your program.
- On Windows, neither the arguments nor the result of one job can pass 4 GB.

## Stopping a job

Cancel the `await`, or time it out:

```python
async with asyncio.timeout(60):
    await kosut.process(solve, job)
```

The timeout also counts the wait for a free worker and a new worker's start (about 0.3 s, more with heavy imports).

The OS ends the job with every process it started: at once on Windows; on Linux and macOS with `SIGTERM`, which a job
can catch to clean up, and `SIGKILL` 5 s later. The pool replaces the worker. The same happens when a worker crashes,
and when your program exits or crashes with jobs running: its exit waits at most 5 s. Ctrl+C reaches your program, not
its workers, so a server that handles it can let running jobs finish.

The limits:

- A thread cannot be stopped: a cancelled `kosut.thread` returns at once and the call runs on. Exit does not wait.
- A process that left the job's group (a daemon, a new session) is not ended.
- If your program is killed outright on Linux or macOS, a job deep in C code stops when that code returns, and a child
  of the job that ignores `SIGTERM` can outlive it.

## Errors

- An exception in a job is raised at the `await`, with the worker's traceback. One that does not unpickle (often a
  custom `__init__` with other arguments) comes as a `RuntimeError` with its text, and so does `sys.exit()`.
- A worker crash (segfault, out of memory) fails only its own job, with `kosut.WorkerDied` (`.exitcode`, `.pid`, and
  `.starting` if it died before it could run the job).

## Your own pool

The calls above share a default pool. Make another to keep heavy jobs from starving light ones, or to set its size:

```python
heavy = kosut.Kosut(workers=2)
await heavy.pool(render, page)

async with kosut.Kosut(workers=1) as k:   # its workers stop when the block ends
    await k.map(check, items)
```

A heavy pool can give way to everything else:

```python
heavy = kosut.Kosut(priority="low")   # "normal" (the default), "low" or "lowest"
await heavy.process(solve, job)       # full speed on an idle machine; steps back while others need the CPU
```

| | Windows | Linux, macOS |
|---|---|---|
| `normal` | unchanged | unchanged |
| `low` | Below Normal | nice 10 |
| `lowest` | Idle | nice 19 |

It covers `pool`, `map`, `stream` and `process`, with every process a job starts, and needs no special rights. On Linux
such a job is also the first to go when memory runs out.
Outside a container, a Linux desktop may share the CPU per session first, which weakens the effect.

`workers` is `$KOSUT_WORKERS`, else the CPUs less one (a container's cgroup v2 limit counts). It also caps `threads`.

A `Kosut` serves one running event loop. One `asyncio.run` after another is fine, and the workers stay warm. A call
from a second loop while the first runs is refused: a program with a loop per thread gives each its own `Kosut`, and a
threaded sync server shares one loop, as below.

## Recipes

```python
# a threaded sync server (Flask, Django): one loop on a side thread serves every request
loop = asyncio.new_event_loop()
threading.Thread(target=loop.run_forever, daemon=True).start()
result = asyncio.run_coroutine_threadsafe(kosut.pool(f, x), loop).result()  # in a request

# load a model once per worker: cache it in the job's module
@functools.cache
def model():
    return load_model()
def predict(x):
    return model()(x)

# and warm every worker at startup, so the first requests are fast
k = kosut.Kosut(workers=8)
await asyncio.gather(*(k.pool(predict, 0) for _ in range(k.workers)))

# a fresh process per job, at most 4 at once; the time limit counts from the job's turn
limit = asyncio.Semaphore(4)
async with limit, asyncio.timeout(60):
    await kosut.process(solve, job)

# a library that leaks memory: fresh workers per batch
for batch in itertools.batched(items, 500):
    async with kosut.Kosut() as k:
        await k.map(leaky, batch)

# results as they finish, whatever the order
async for task in asyncio.as_completed([kosut.pool(f, x) for x in xs]):
    print(await task)
```

`tests/` runs kosut with C and Rust extensions, binaries, subprocess trees, real segfaults and thousands
of cancels, on Python 3.14, 3.15 and free-threaded 3.14t.

## Compared

kosut 1.0.2 and the libraries you would otherwise reach for, 4 workers each, Windows / Linux:

| | next job after a cancel | timeout of a job that started a child | caller killed outright | exit with a job running | a worker crashes | `sys.exit()` in a job |
|---|---|---|---|---|---|---|
| **kosut** | 0.0005 s | child ended | nothing left (but see the limits above) | 0.02 s, nothing left | only that job fails | an ordinary error |
| ProcessPoolExecutor | none in 15 s | job and child left running | all left running | waits for the job | the pool breaks | stops the caller |
| pebble | 0.001 s | child left running | all left running | child left running | only that job fails | stops the caller |
| loky | none in 15 s | job and child left running | all left running | waits for the job | the pool breaks | stops the caller |
| anyio | 0.33 / 0.06 s | child left running | all left running | child left running | only that job fails | stops the caller |
| trio-parallel | 0.31 / 0.07 s | child left running | all left running | child left running | only that job fails | stops the caller |
| mpire | none in 15 s | job and child left running | all left running | child left running / hangs | the pool hangs | to its error callback |
| aiomultiprocess | jobs never started | job and child left running | all left running | hangs | hangs | hangs |

A tiny job's round trip takes 87 / 259 us on kosut, 273 / 392 us on ProcessPoolExecutor and 71 / 156 us on anyio. Tiny
jobs pass through a thread on the caller's side, so anyio and trio-parallel move 2 to 4 times more of them per second,
which stops mattering once a job runs for a few milliseconds. The speed tables and the setup are in
[docs/benchmarks.md](https://github.com/HamzaYslmn/kosut/blob/main/docs/benchmarks.md).

## License

[GNU AGPL v3](https://github.com/HamzaYslmn/kosut/blob/main/LICENSE) or later. Copyright (C) 2026 Hamza Yeşilmen.
