# SPDX-License-Identifier: MIT
"""Canonical shared helpers for tests (see ``tests/conftest.py`` for fixtures).

Created by diffing the copies scattered across ``tests/``:

* :func:`until`: the async poll helper appeared in several files; the copies
  differed only in the default ``timeout`` (2.0, 3.0 or 5.0 seconds) and in the
  predicate annotation (``Callable[[], bool]`` or ``Any``).  This canonical
  version keeps the shared loop and ``AssertionError`` message and defaults to
  3.0 seconds; callers that relied on a different default pass it explicitly.
* :func:`cancel`: the copies were bit-identical.
* :class:`StubThread`: the three copies differed only in their ready/join
  timeout (5 s in two files, 20 s in one) and in whether ``submit`` was
  provided.  This version has a ``timeout`` parameter (default 5.0 s) and the
  ``submit`` method, so it is a superset.
* :func:`wait_until`: the sync poll copies were identical aside from a default
  ``timeout`` of 2.0 (two files) or 20.0 (one file); the canonical default is
  2.0 seconds.
* :func:`sigint_when`: the two copies differed only in their docstring; the
  canonical version keeps the richer explanation of why a real SIGINT is used.
* :func:`sync_options`: the sync-facade keyword-option builders differed only in
  the stream path (fixed per file) and extra options such as ``keepalive`` and
  ``params``; both are parameters here.
* :func:`spawn` / :func:`cleanup`: the async task timeout wrapper and
  multi-task cancel/await helpers were identical apart from the per-file
  timeout (passed by the caller, default 15 s).
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import threading
import time
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from tests.connect_stub import ConnectStub

T = TypeVar("T")


async def until(predicate: Callable[[], bool], timeout: float = 3.0) -> None:
    """Poll *predicate* every 10 ms until it is true or *timeout* elapses."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met in time")
        await asyncio.sleep(0.01)


async def cancel(task: asyncio.Task[Any]) -> None:
    """Cancel *task* and await it, suppressing cancellation and errors."""
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await task


def spawn(coro: Awaitable[T], timeout: float = 15.0) -> asyncio.Task[T]:
    """Schedule *coro* with a test timeout, returning the wrapper task."""
    return asyncio.ensure_future(asyncio.wait_for(coro, timeout))


async def cleanup(*tasks: asyncio.Task[Any]) -> None:
    """Cancel *tasks* and await them, suppressing cancellation and errors."""
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


def sync_options(stub: ConnectStub, path: str | None = None, **extra: Any) -> dict[str, Any]:
    """Keyword options for the sync file facade against *stub*.

    ``path`` maps to ``stream_path`` and is omitted when ``None`` (shortcuts
    that take the path positionally); ``extra`` can add ``keepalive_interval``,
    ``params`` or other client options.
    """
    options: dict[str, Any] = {
        "access_token": stub.bearer_token,
        "connect_timeout": 10,
        "connect_api_url": stub.connect_api_url,
    }
    if path is not None:
        options["stream_path"] = path
    options.update(extra)
    return options


class StubThread:
    """Run a :class:`ConnectStub` on its own event loop in a thread."""

    def __init__(self, timeout: float = 5.0, **kwargs: Any) -> None:
        self.timeout = timeout
        self.stub: ConnectStub | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self._ready = threading.Event()
        self._stop: asyncio.Event | None = None
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, kwargs=kwargs, daemon=True)

    def __enter__(self) -> StubThread:
        self._thread.start()
        assert self._ready.wait(self.timeout), "stub did not start"
        if self._error is not None:
            raise self._error
        return self

    def __exit__(self, *exc: Any) -> None:
        if self.loop is not None and self._stop is not None:
            self.loop.call_soon_threadsafe(self._stop.set)
        self._thread.join(self.timeout)

    def _run(self, **kwargs: Any) -> None:
        try:
            asyncio.run(self._main(**kwargs))
        except BaseException as exc:  # pragma: no cover - only on setup failure
            self._error = exc
            self._ready.set()

    async def _main(self, **kwargs: Any) -> None:
        async with ConnectStub(**kwargs) as stub:
            self.stub = stub
            self.loop = asyncio.get_running_loop()
            self._stop = asyncio.Event()
            self._ready.set()
            await self._stop.wait()

    def submit(self, coro: Any) -> Any:
        assert self.loop is not None
        return asyncio.run_coroutine_threadsafe(coro, self.loop)


def wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> bool:
    """Poll *predicate* synchronously every 10 ms for up to *timeout* seconds."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def sigint_when(predicate: Callable[[], bool], timeout: float = 5.0) -> threading.Thread:
    """Send a real SIGINT to the main thread once *predicate* holds.

    ``_thread.interrupt_main()`` does not wake a thread blocked in a lock
    (``Future.result()``), while a real SIGINT does.  A separate thread is used
    because the test's main thread is blocked inside the sync facade.
    """

    def run() -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if predicate():
                    break
            except Exception:
                pass
            time.sleep(0.01)
        os.kill(os.getpid(), signal.SIGINT)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread
