![kosut](./docs/banner.webp)

# kosut

Run heavy work from asyncio without blocking the event loop: worker processes with cancel, timeouts and crash
isolation, and threads, behind five calls. No dependencies.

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

if __name__ == "__main__":  # needed: workers import this file
    asyncio.run(main())
```

## Which call?

| You want to | Call |
|---|---|
| run CPU work: pure Python, NumPy, a C or Rust extension | `await kosut.pool(fn, *args, **kwargs)` |
| run it over many items | `await kosut.map(fn, items)` |
| run a long job, or one that may crash or leak memory | `await kosut.process(fn, *args, **kwargs)` |
| run a program (a CLI, a compiled binary) | `await kosut.process(run_tool, args)`, where `run_tool` calls `subprocess.run` |
| map over threads in sync code: calls that wait (I/O, a subprocess), or CPU work on free-threaded Python | `kosut.threads(fn, items)` |
| start a coroutine and not wait for it | `kosut.background(coro)` |
| keep heavy jobs from starving light ones | a second pool: `kosut.Kosut(workers=2)` |

A job is a function defined at module level, not a lambda: it is sent to the worker by name, and its arguments and
result are copied with pickle. In a notebook or the REPL, put jobs in an importable module.

## Stopping a job

Cancel the `await`, or time it out with asyncio's own `asyncio.timeout()`:

```python
async with asyncio.timeout(60):
    await kosut.process(solve, job)
```

The OS then ends the job together with every process it started. On Linux and macOS that is `SIGTERM` to the job's
process group, so a job that needs to clean up can catch it; on Windows the job ends at once. A cancelled
`pool` job's worker is replaced, and the next job starts on a fresh one. The same happens if your program exits or
crashes with jobs still running, or a worker crashes: nothing is left behind.

On Linux and macOS, a job that ignores `SIGTERM` keeps running, keeps its worker, and your program waits for it at
exit; so does a process that left the job's group (a daemon, a new session). The timeout also counts the wait for a
free worker and a new worker's start (about 0.3 s, more with heavy imports).

## Errors

- An exception in a job is raised at the `await`, with the worker's traceback attached.
- A worker that crashes (segfault, out of memory) fails only its own job with `kosut.WorkerDied`
  (`.exitcode`, `.pid`). The pool replaces it.
- `sys.exit()` in a job comes back as a `RuntimeError`; it never stops your program.

## Settings

The module-level calls share a default pool. For other settings, make your own:

```python
heavy = kosut.Kosut(workers=2, max_tasks=100)
await heavy.pool(render, page)

async with kosut.Kosut(workers=1) as k:   # its workers stop when the block ends
    await k.map(check, items)
```

| Setting | Default | Meaning |
|---|---|---|
| `workers` | `$KOSUT_WORKERS`, else CPUs - 1 | `pool` and `map` jobs, and `threads`, at once; extra jobs wait their turn. `process` is not capped |
| `max_tasks` | 0 (off) | replace a worker after this many jobs |
| `idle_timeout` | 0 (off) | stop a worker idle this many seconds, to free its memory |

CPUs respects the container's CPU limit (cgroup v2). `map` splits its items into chunks by itself. Workers run at a
lower priority (nice 10) on Linux and macOS, so the event loop gets the CPU first. Use a `Kosut` from one event loop
at a time; `asyncio.run` after `asyncio.run` is fine.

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

# a fresh process per job, at most 4 at once
fresh = kosut.Kosut(workers=4, max_tasks=1)

# one call that only waits (a file, a socket), from async code: asyncio already has this
await asyncio.to_thread(read_file, path)
```

`tests/use_cases.py` runs kosut with NumPy, Rust extensions and binaries, subprocess trees, real segfaults and
thousands of cancels. Python 3.14+, tested on 3.14, 3.15 and free-threaded 3.14t.

## License

[GNU AGPL v3](https://github.com/HamzaYslmn/kosut/blob/main/LICENSE) or later. Copyright (C) 2026 Hamza Yeşilmen.
