"""Shared by smoke_test.py and use_cases.py: the runner, and a port that tells when a process runs and when it ended.

No limit here guesses how long a start takes. A process connects to a Port once it runs, and the OS closes the
connection when the process ends: a case waits for either one, however slow the machine is.
"""
import asyncio
import contextlib
import faulthandler
import gc
import inspect
import os
import signal
import socket
import subprocess
import sys
import time
import traceback

import kosut

LIMIT = 120  # seconds for one case: only a call that hangs gets here (55 s seen with 14 suites at once on 8 CPUs)
POSIX = os.name != "nt"
# seconds, a process start never included: for what must not wait for the grace, and for what ends with it. Windows
# has no grace, but a busy one takes seconds to end a process (6.8 s seen)
PROMPT, KILLED = (kosut._GRACE - 1, kosut._GRACE + 4) if POSIX else (20, 20)
_together, _alone, _warnings = [], [], []


class Skip(Exception):
    """The tool a case needs is not installed."""


# MARK: jobs (module level, so they pickle)
def square(x, times=1):
    return x * x * times


def hold(port, stubborn=False):
    """Runs until the test answers on `port`, or until something ends this process."""
    if stubborn:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    with socket.create_connection(("127.0.0.1", port)) as s:
        s.sendall(b"%d\n" % os.getpid())
        s.recv(1)
    return os.getpid()


def start_child(port, stubborn=False, deep=False):
    """A process of the job's own that holds `port`; deep: with one more process between them."""
    code = f"import os, signal, socket\n{inspect.getsource(hold)}\nhold({port}, {stubborn})"
    between = [sys.executable, "-c", "import subprocess, sys; subprocess.run(sys.argv[1:])"] if deep else []
    return subprocess.Popen([*between, sys.executable, "-c", code])


def with_child(port, deep=False):
    start_child(port, deep=deep).wait()


# MARK: helpers
class Port:
    """Where processes connect; `up` gives the next one. Leaving the block lets go of all, so no case leaves any."""

    async def __aenter__(self):
        self.calls, self._writers = asyncio.Queue(), []

        def connected(reader, writer):
            self._writers.append(writer)  # also keeps it open: a dropped writer closes its connection
            self.calls.put_nowait((reader, writer))
        self._server = await asyncio.start_server(connected, "127.0.0.1", 0)
        self.number = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        self._server.close()
        self._server.close_clients()
        for writer in self._writers:
            with contextlib.suppress(ConnectionError):  # how Windows closes the connection of a process it ended
                await writer.wait_closed()

    async def up(self):
        reader, writer = await self.calls.get()
        return Held(int(await reader.readline()), reader, writer)


class Held:
    """One process that holds a Port."""

    def __init__(self, pid, reader, writer):
        self.pid, self._reader, self._writer = pid, reader, writer

    def let_go(self):
        self._writer.write(b"x")

    async def ended(self, within=LIMIT):
        """Wait for its end; returns the seconds that took."""
        t = time.monotonic()
        try:
            async with asyncio.timeout(within):
                with contextlib.suppress(ConnectionError):  # Windows resets the connection of a process it ended
                    await self._reader.read()
        except TimeoutError:
            raise AssertionError(f"process {self.pid} still runs after {within} s") from None
        return time.monotonic() - t


async def raises(error, awaitable, text=""):
    """The error that `awaitable` must raise."""
    try:
        result = await awaitable
    except error as e:
        assert text in "".join(traceback.format_exception_only(e)), e
        return e
    raise AssertionError(f"no {error.__name__}, but {result!r}")


async def full(k):
    """Fill k: one job per worker, each running until all of them run. Returns their process ids."""
    async with Port() as port:
        jobs = asyncio.ensure_future(k.map(hold, [port.number] * k.workers))
        for job in [await port.up() for _ in range(k.workers)]:
            job.let_go()
        return set(await jobs)


# MARK: the runner
def together(fn):
    """A case with pools of its own: it runs beside the others."""
    _together.append(fn)


def alone(fn):
    """A case that measures time, or changes something the others share."""
    _alone.append(fn)


async def _run(names):
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: _warnings.append(context))
    failed, turn = [], asyncio.Semaphore(8)  # 16 or all at once took longer: the starts wait on each other

    async def one(fn):
        async with turn:
            faulthandler.dump_traceback_later(2 * LIMIT, exit=True)  # the loop itself is stuck: show where
            t = time.monotonic()
            try:
                async with asyncio.timeout(LIMIT):
                    word, note = "PASS", await fn() or ""
            except Skip as e:
                word, note = "SKIP", e
            except BaseException:  # a SystemExit that got out of a job is one failure too, not the end of the run
                failed.append(fn.__name__)
                word, note = "FAIL", "\n" + traceback.format_exc()
            print(f"{word}  {fn.__name__:36} {time.monotonic() - t:5.1f} s  {note}", flush=True)

    # from the end: the cases that wait for the grace are there, and the others run meanwhile
    await asyncio.gather(*(one(fn) for fn in reversed(_together) if not names or fn.__name__ in names))
    for fn in _alone:
        if not names or fn.__name__ in names:
            await one(fn)

    async def no_stray_warnings():
        gc.collect()  # asyncio reports an error nobody read when its task is freed
        assert not _warnings, _warnings
    await one(no_stray_warnings)
    return failed


def main():
    """Run the cases named on the command line, or all; the exit code is the number that failed."""
    t = time.monotonic()
    failed = asyncio.run(_run(sys.argv[1:]))
    print(f"{'FAILED: ' + ', '.join(failed) if failed else 'kosut ok'}, {time.monotonic() - t:.0f} s, {sys.platform}, "
          f"Python {sys.version.split()[0]}, {kosut._default.workers} workers", flush=True)
    sys.exit(len(failed))
