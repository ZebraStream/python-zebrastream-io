# SPDX-License-Identifier: MIT
"""Shared event-loop thread for the synchronous facade (offline stub tests)."""

from __future__ import annotations

import asyncio
import concurrent.futures
import gc
import inspect
import logging
import os
import signal
import sys
import textwrap
import threading
import time
import traceback
import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import pytest
from aiohttp import web

import zebrastream.io.file as zfile
from tests._common import sync_options
from tests._staged_helpers import connect_once
from tests.connect_stub import ConnectStub
from zebrastream.io import PeerRejectedError
from zebrastream.io._core import MIN_TRANSFER_BUFFER_SIZE, AsyncReader, AsyncWriter
from zebrastream.io.file import EventLoopThread, Reader, Writer, open_cached

PATH = "/event-loop/test"
TIMEOUT = 20.0
SRC = str(Path(__file__).resolve().parent.parent / "src")


async def _until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met in time")
        await asyncio.sleep(0.01)


def _spawn_thread(fn: Callable[[], Any]) -> tuple[threading.Thread, concurrent.futures.Future[Any]]:
    """Run ``fn`` in a daemon thread, so a regression timeout cannot hang exit."""
    future: concurrent.futures.Future[Any] = concurrent.futures.Future()

    def run() -> None:
        try:
            future.set_result(fn())
        except BaseException as exc:  # noqa: BLE001 - handed to the awaiting test
            future.set_exception(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, future


async def _await_future(future: concurrent.futures.Future[Any], timeout: float = TIMEOUT) -> Any:
    return await asyncio.wait_for(asyncio.wrap_future(future), timeout)


def _signal_read_started(monkeypatch: pytest.MonkeyPatch, expected: int = 1) -> threading.Event:
    started = threading.Event()
    lock = threading.Lock()
    seen = 0
    original = AsyncReader.read_variable_block

    async def read_variable_block(self: AsyncReader, n: int) -> bytes:
        nonlocal seen
        with lock:
            seen += 1
            if seen >= expected:
                started.set()
        return await original(self, n)

    monkeypatch.setattr(AsyncReader, "read_variable_block", read_variable_block)
    return started


@pytest.fixture(autouse=True)
def _no_leaked_event_loop_threads() -> Any:
    """Fail a test that leaves a zebrastream-io-loop thread behind."""
    before = {thread.ident for thread in threading.enumerate() if thread.name == "zebrastream-io-loop"}
    yield
    deadline = time.monotonic() + 5.0
    while True:
        current = {thread.ident for thread in threading.enumerate() if thread.name == "zebrastream-io-loop"}
        if current <= before or time.monotonic() >= deadline:
            break
        time.sleep(0.01)
    leaked = current - before
    assert not leaked, f"leaked event loop thread(s): {leaked}"


async def _start_blocked_reader(
    stub: ConnectStub,
    path: str,
    *,
    event_loop: EventLoopThread | None = None,
    read_started: threading.Event | None = None,
    wait_for_started: bool = True,
) -> tuple[dict[str, Any], concurrent.futures.Future[Any], Any]:
    """Start a sync Reader in a worker thread and leave its read() blocked."""
    state: dict[str, Any] = {}
    kwargs = sync_options(stub, path)
    if event_loop is not None:
        kwargs["event_loop"] = event_loop

    def reader_fn() -> None:
        try:
            reader = Reader(**kwargs)
            state["reader"] = reader
            try:
                state["read"] = ("return", reader.read(10))
            except BaseException as exc:  # noqa: BLE001 - recorded as the observation
                state["read"] = ("exc", type(exc), str(exc))
        except BaseException as exc:  # noqa: BLE001 - recorded as a construction failure
            state["ctor"] = ("exc", type(exc), str(exc))

    _thread, future = _spawn_thread(reader_fn)
    await _until(lambda: len(stub.wait_requests) >= 1)
    outcome = await connect_once(stub, "write", path)
    await _until(lambda: "reader" in state or "ctor" in state)
    if read_started is not None and wait_for_started:
        await _until(read_started.is_set)
    return state, future, outcome


def _call_in_thread(fn: Callable[[], Any]) -> concurrent.futures.Future[Any]:
    _thread, future = _spawn_thread(fn)
    return future


async def _open_writer(
    stub: ConnectStub,
    path: str = PATH,
    *,
    event_loop: EventLoopThread | None = None,
) -> Writer:
    state: dict[str, Any] = {}
    kwargs = sync_options(stub, path)
    if event_loop is not None:
        kwargs["event_loop"] = event_loop

    def open_it() -> None:
        state["writer"] = Writer(**kwargs)

    thread, future = _spawn_thread(open_it)
    await _until(lambda: len(stub.wait_requests) >= 1)
    await connect_once(stub, "read", path)
    await _await_future(future)
    thread.join(TIMEOUT)
    return state["writer"]


@pytest.mark.anyio
@pytest.mark.parametrize("shared", [False, True], ids=["private", "shared"])
async def test_close_from_other_thread_fails_blocked_read(monkeypatch: pytest.MonkeyPatch, shared: bool) -> None:
    """close() from another thread unblocks read() with the closed-file ValueError; close() still raises."""
    started = _signal_read_started(monkeypatch)
    loop = EventLoopThread() if shared else None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state, read_future, _outcome = await _start_blocked_reader(
                stub, PATH, event_loop=loop, read_started=started
            )
            close_future = _call_in_thread(state["reader"].close)
            with pytest.raises(OSError) as excinfo:
                await _await_future(close_future)
            assert str(excinfo.value).startswith("close failed: ")
            await _await_future(read_future)
            observation = state["read"]
            assert observation[0] == "exc"
            assert observation[1] is ValueError
            assert observation[2] == "I/O operation on closed file"
            assert state["reader"].closed is True
            if shared:
                assert loop is not None and loop.closed is False
    finally:
        if loop is not None:
            loop.close()


@pytest.mark.anyio
async def test_read_loop_does_not_mistake_close_for_eof(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ``while chunk := reader.read(n)`` loop must see an error, not a silent None/EOF."""
    started = _signal_read_started(monkeypatch)
    state: dict[str, Any] = {}

    async with ConnectStub(accept_window=5.0) as stub:

        def read_loop() -> None:
            try:
                reader = Reader(**sync_options(stub, PATH))
                state["reader"] = reader
                while True:
                    chunk = reader.read(10)
                    if not chunk:
                        state["result"] = ("eof", None)
                        return
            except BaseException as exc:  # noqa: BLE001 - recorded as the observation
                state["result"] = ("exc", type(exc), str(exc))

        thread, future = _spawn_thread(read_loop)
        await _until(lambda: len(stub.wait_requests) >= 1)
        await connect_once(stub, "write", PATH)
        await _until(lambda: "reader" in state)
        await _until(started.is_set)
        with pytest.raises(OSError):
            await _await_future(_call_in_thread(state["reader"].close))
        await _await_future(future)
        thread.join(TIMEOUT)
        assert state["result"] == ("exc", ValueError, "I/O operation on closed file")


@pytest.mark.anyio
@pytest.mark.parametrize("shared", [False, True], ids=["private", "shared"])
async def test_close_from_other_thread_fails_blocked_write(monkeypatch: pytest.MonkeyPatch, shared: bool) -> None:
    """A blocked write() interrupted by close() raises instead of reporting success.

    The stub holds the upload without reading the request body, so a large
    write fills the transfer buffer and blocks in the backpressured async
    write.  ``stop`` is replaced with a clean no-op so ``close()`` reaches the
    portal cancellation while the write is still blocked; a real ``stop``
    waits for the held upload to drain.
    """
    upload_entered = asyncio.Event()
    release_upload = asyncio.Event()
    upload_finished = asyncio.Event()

    async def held_write(self: Any, request: Any) -> Any:
        upload_entered.set()
        try:
            await release_upload.wait()
        finally:
            upload_finished.set()
        return web.Response(status=200, text="[STATE:TRANSFER_SUCCESSFUL]\n")

    async def no_stop(self: Any) -> None:
        pass

    monkeypatch.setattr(ConnectStub, "_handle_data_write", held_write)
    monkeypatch.setattr(AsyncWriter, "stop", no_stop)
    loop = EventLoopThread() if shared else None
    writer: Writer | None = None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            try:
                state: dict[str, Any] = {}
                options: dict[str, Any] = dict(sync_options(stub, PATH))
                options.update(write_buffer_size=1024, transfer_buffer_multiplier=1)
                if loop is not None:
                    options["event_loop"] = loop

                def open_writer() -> None:
                    state["writer"] = Writer(**options)

                thread, future = _spawn_thread(open_writer)
                await _until(lambda: len(stub.wait_requests) >= 1)
                await connect_once(stub, "read", PATH)
                await _await_future(future)
                thread.join(TIMEOUT)
                writer = state["writer"]

                payload = b"x" * (16 * 1024 * 1024)

                def do_write() -> None:
                    try:
                        state["write"] = ("return", writer.write(payload))
                    except BaseException as exc:  # noqa: BLE001 - recorded as the observation
                        state["write"] = ("exc", type(exc), str(exc))

                write_thread, write_future = _spawn_thread(do_write)
                await _until(upload_entered.is_set)
                manager = writer._async_manager
                assert manager is not None
                instance = manager.instance
                assert instance is not None
                await _until(lambda: len(instance._transfer_buffer) >= MIN_TRANSFER_BUFFER_SIZE)
                assert not write_future.done()

                await _await_future(_call_in_thread(writer.close))
                await _await_future(write_future)
                write_thread.join(TIMEOUT)
                assert writer.closed is True
                assert state["write"] == ("exc", ValueError, "I/O operation on closed file")
            finally:
                release_upload.set()
                await asyncio.wait_for(upload_finished.wait(), TIMEOUT)
                if writer is not None and not writer.closed:
                    try:
                        writer._abort()
                    except Exception:
                        pass
    finally:
        if loop is not None:
            loop.close()


@pytest.mark.anyio
@pytest.mark.parametrize("shared", [False, True], ids=["private", "shared"])
async def test_abort_from_other_thread_unblocks_blocked_read(monkeypatch: pytest.MonkeyPatch, shared: bool) -> None:
    """Characterization pinned on the old code: abort() unblocks read() with the closed-file ValueError."""
    started = _signal_read_started(monkeypatch)
    loop = EventLoopThread() if shared else None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state, read_future, _outcome = await _start_blocked_reader(
                stub, PATH, event_loop=loop, read_started=started
            )
            await _await_future(_call_in_thread(state["reader"]._abort))
            await _await_future(read_future)
            observation = state["read"]
            assert observation[0] == "exc"
            assert observation[1] is ValueError
            assert observation[2] == "I/O operation on closed file"
            assert state["reader"].closed is True
            if shared:
                assert loop is not None and loop.closed is False
    finally:
        if loop is not None:
            loop.close()


def test_cancel_before_loop_task_starts_fails_blocked_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """close() before the loop task starts still fails the call with the closed-file ValueError."""

    class _LeaseManager:
        _is_closed = False

    loop = EventLoopThread()
    portal = zfile._StreamPortal(loop, loop._lease(_LeaseManager()))

    class _Instance:
        async def read_variable_block(self, n: int) -> bytes:
            await asyncio.sleep(3600)
            return b"data"

    class _Manager:
        _is_closed = False

        def __init__(self) -> None:
            self.portal = portal

        def _require_instance(self) -> Any:
            return _Instance()

        def close(self) -> None:
            pass

    reader = Reader.__new__(Reader)
    object.__setattr__(reader, "_async_manager", _Manager())

    submitted = threading.Event()
    allow_start = threading.Event()
    original_start = loop._start_task_soon

    def gated_start(self: EventLoopThread, func: Callable[..., Any], *args: Any) -> Any:
        if getattr(func, "__name__", "") == "_run":
            submitted.set()
            assert allow_start.wait(TIMEOUT)
        return original_start(func, *args)

    monkeypatch.setattr(EventLoopThread, "_start_task_soon", gated_start)

    result: dict[str, Any] = {}

    def call_read() -> None:
        try:
            result["value"] = reader.read(10)
        except BaseException as exc:  # noqa: BLE001 - recorded as the observation
            result["exc"] = (type(exc), str(exc))

    reader_thread, _reader_future = _spawn_thread(call_read)
    try:
        assert submitted.wait(TIMEOUT)
        close_thread, close_future = _spawn_thread(portal.close)
        deadline = time.monotonic() + TIMEOUT
        while not (portal._closed and all(record.cancelled for record in portal._in_flight)):
            assert time.monotonic() < deadline, "close() did not mark the in-flight call cancelled"
            time.sleep(0.01)
        allow_start.set()
        close_future.result(TIMEOUT)
        reader_thread.join(TIMEOUT)
        close_thread.join(TIMEOUT)
        assert not reader_thread.is_alive()
    finally:
        allow_start.set()
        loop.close()

    assert result == {"exc": (ValueError, "I/O operation on closed file")}


@pytest.mark.anyio
async def test_two_concurrent_streams_on_shared_loop_closing_one_leaves_other() -> None:
    loop = EventLoopThread()
    path_one = "/event-loop/one"
    path_two = "/event-loop/two"
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            release_two = threading.Event()
            opened_two = threading.Event()
            state: dict[str, Any] = {}

            def run_one() -> None:
                with Writer(**sync_options(stub, path_one), event_loop=loop) as writer:
                    writer.write(b"one")

            def run_two() -> None:
                writer = Writer(**sync_options(stub, path_two), event_loop=loop)
                state["two"] = writer
                writer.write(b"two")
                opened_two.set()
                assert release_two.wait(TIMEOUT)
                writer.close()

            one_thread, one_future = _spawn_thread(run_one)
            two_thread, two_future = _spawn_thread(run_two)
            await _until(lambda: len(stub.wait_requests) >= 2)
            await asyncio.gather(connect_once(stub, "read", path_one), connect_once(stub, "read", path_two))

            await _await_future(one_future)
            one_thread.join(TIMEOUT)
            await _until(opened_two.is_set)
            assert loop.closed is False
            assert state["two"].closed is False
            release_two.set()
            await _await_future(two_future)
            two_thread.join(TIMEOUT)

            puts = {record.body for record in stub.data_requests if record.method == "PUT"}
            assert puts == {b"one", b"two"}
            assert loop.closed is False
    finally:
        loop.close()

    assert loop.closed is True


@pytest.mark.anyio
async def test_closing_shared_loop_aborts_open_streams(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io.file")
    loop = EventLoopThread()
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            stub.data_peer_wait = 1.0
            state: dict[str, Any] = {}

            def open_writer() -> None:
                state["writer"] = Writer(**sync_options(stub, PATH), event_loop=loop)

            _thread, future = _spawn_thread(open_writer)
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "read", PATH)
            await _await_future(future)
            writer = state["writer"]
            await _await_future(_call_in_thread(lambda: writer.write(b"partial")))

            await _await_future(_call_in_thread(loop.close))

            assert writer.closed is True
            with pytest.raises(ValueError, match="I/O operation on closed file"):
                writer.write(b"more")
            puts = [record for record in stub.data_requests if record.method == "PUT"]
            assert puts == []
            assert all(session.writer_body is None for session in stub._data_sessions.values())
            assert any(
                "Closing event loop thread" in record.getMessage() and "aborting" in record.getMessage()
                for record in caplog.records
            )
    finally:
        loop.close()


@pytest.mark.anyio
async def test_private_loop_thread_stops_when_stream_closes() -> None:
    private_loop: EventLoopThread | None = None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state: dict[str, Any] = {}

            def open_writer() -> None:
                state["writer"] = Writer(**sync_options(stub, PATH))

            thread, future = _spawn_thread(open_writer)
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "read", PATH)
            await _await_future(future)
            thread.join(TIMEOUT)
            writer = state["writer"]
            manager = writer._async_manager
            assert manager is not None
            private_loop = manager.portal._loop
            loop_thread = private_loop._thread
            assert loop_thread is not None and loop_thread.is_alive()
            await _await_future(_call_in_thread(writer.close))
            assert writer.closed is True
            assert private_loop.closed is True
            assert not loop_thread.is_alive()
    finally:
        if private_loop is not None and not private_loop.closed:
            private_loop.close()


def test_event_loop_thread_is_exported_from_file_only() -> None:
    import zebrastream.io as io_package

    assert "EventLoopThread" in zfile.__all__
    assert zfile.EventLoopThread is EventLoopThread
    assert not hasattr(io_package, "EventLoopThread")


def test_lazy_construction_and_context_manager() -> None:
    before = set(threading.enumerate())
    loop = EventLoopThread()
    assert loop.closed is False
    assert set(threading.enumerate()) == before
    with loop as entered:
        assert entered is loop
        assert loop.closed is False
    assert loop.closed is True
    assert set(threading.enumerate()) == before
    loop.close()  # idempotent


def test_event_loop_thread_public_api_is_minimal() -> None:
    public = sorted(name for name in dir(EventLoopThread) if not name.startswith("_"))
    assert public == ["close", "closed"]


def test_closed_loop_rejects_new_stream_before_network() -> None:
    loop = EventLoopThread()
    loop.close()
    kwargs: dict[str, Any] = {
        "stream_path": "/x",
        "connect_api_url": "http://127.0.0.1:1/v0",
        "event_loop": loop,
    }
    factories: list[Callable[[], Any]] = [
        lambda: Reader(**kwargs),
        lambda: Writer(**kwargs),
        lambda: zfile.open("rb", **kwargs),
        lambda: zfile.open("wb", **kwargs),
        lambda: open_cached("rb", **kwargs).__enter__(),
    ]
    for factory in factories:
        with pytest.raises(RuntimeError, match="^event loop thread is closed$"):
            factory()
    with pytest.raises(TypeError, match="event_loop"):
        Reader(stream_path="/x", connect_api_url="http://127.0.0.1:1/v0", event_loop=object())


@pytest.mark.anyio
async def test_calling_stream_from_loop_thread_fails_clearly() -> None:
    loop = EventLoopThread()
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state: dict[str, Any] = {}

            def open_reader() -> None:
                reader = Reader(**sync_options(stub, PATH), event_loop=loop)
                state["reader"] = reader
                try:
                    with pytest.raises(RuntimeError, match="event loop thread"):
                        loop._call(lambda: reader.read(1))
                    with pytest.raises(RuntimeError, match="event loop thread"):
                        loop._call(reader.close)
                    assert reader.closed is False
                    with pytest.raises(RuntimeError, match="cannot close the event loop thread"):
                        loop._call(loop.close)
                    assert loop.closed is False
                    assert loop._call(lambda: 42) == 42
                finally:
                    reader._abort()

            _thread, future = _spawn_thread(open_reader)
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "write", PATH)
            await _await_future(future)
    finally:
        loop.close()


@pytest.mark.anyio
async def test_many_caller_threads_each_with_their_own_stream_on_one_loop() -> None:
    count = 6
    paths = [f"/event-loop/many/{index}" for index in range(count)]
    loop = EventLoopThread()
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            done: dict[int, bool] = {}

            def worker(index: int) -> None:
                with Writer(**sync_options(stub, paths[index]), event_loop=loop) as writer:
                    writer.write(f"msg-{index}".encode())
                done[index] = True

            futures: list[concurrent.futures.Future[Any]] = []
            threads: list[threading.Thread] = []
            for index in range(count):
                thread, future = _spawn_thread(lambda index=index: worker(index))
                threads.append(thread)
                futures.append(future)
            await _until(lambda: len(stub.wait_requests) >= count)
            await asyncio.gather(*(connect_once(stub, "read", path) for path in paths))
            for future in futures:
                await _await_future(future)
            for thread in threads:
                thread.join(TIMEOUT)
            assert done == {index: True for index in range(count)}
            puts = {record.body for record in stub.data_requests if record.method == "PUT"}
            assert puts == {f"msg-{index}".encode() for index in range(count)}
            assert loop.closed is False
    finally:
        loop.close()


@pytest.mark.anyio
async def test_open_cached_accepts_event_loop() -> None:
    loop = EventLoopThread()
    path = "/event-loop/cached"
    payload = b"cached data"
    try:
        async with ConnectStub(accept_window=5.0) as stub:

            def read_cached() -> bytes:
                with open_cached("rb", **sync_options(stub, path), chunk_size=4, event_loop=loop) as handle:
                    return handle.read()

            thread, future = _spawn_thread(read_cached)
            await _until(lambda: len(stub.wait_requests) >= 1)
            outcome = await connect_once(stub, "write", path)
            async with AsyncWriter.open(outcome) as writer:
                await writer.write(payload)
            data = await _await_future(future)
            thread.join(TIMEOUT)
            assert data == payload
            assert loop.closed is False
    finally:
        loop.close()


@pytest.mark.anyio
async def test_closing_one_blocked_stream_leaves_other_call_on_shared_loop_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = _signal_read_started(monkeypatch, expected=2)
    loop = EventLoopThread()
    path_a = "/event-loop/a"
    path_b = "/event-loop/b"
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state_a, read_a, _outcome_a = await _start_blocked_reader(
                stub, path_a, event_loop=loop, read_started=started, wait_for_started=False
            )
            state_b, read_b, outcome_b = await _start_blocked_reader(
                stub, path_b, event_loop=loop, read_started=started
            )
            with pytest.raises(OSError):
                await _await_future(_call_in_thread(state_a["reader"].close))
            await _await_future(read_a)
            assert state_a["read"] == ("exc", ValueError, "I/O operation on closed file")
            assert not read_b.done()
            assert state_b["reader"].closed is False

            async with AsyncWriter.open(outcome_b) as writer:
                await writer.write(b"alive")
            await _await_future(read_b)
            assert state_b["read"] == ("return", b"alive")
            reader_b = state_b["reader"]
            assert reader_b.read() == b""
            reader_b.close()
            assert reader_b.closed is True
            assert loop.closed is False
    finally:
        loop.close()


def test_owner_gc_stops_loop_thread_with_no_open_streams() -> None:
    async def scenario() -> None:
        async with ConnectStub(accept_window=5.0) as stub:
            holder: dict[str, EventLoopThread] = {"loop": EventLoopThread()}

            def write(event_loop: EventLoopThread) -> None:
                with Writer(**sync_options(stub, PATH), event_loop=event_loop):
                    pass

            thread, future = _spawn_thread(lambda: write(holder["loop"]))
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "read", PATH)
            await _await_future(future)
            thread.join(TIMEOUT)
            loop = holder.pop("loop")
            loop_thread = loop._thread
            assert not loop.closed
            assert loop_thread is not None and loop_thread.is_alive()
            del loop
            gc.collect()
            assert not loop_thread.is_alive()

    asyncio.run(scenario())


def _background_loop_start() -> Any:
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=_background_loop_run, args=(loop,), name="test-stub-loop", daemon=True)
    thread.start()
    return loop, thread


def _background_loop_run(loop: asyncio.AbstractEventLoop) -> None:
    asyncio.set_event_loop(loop)
    loop.run_forever()


class _BackgroundLoop:
    """An asyncio loop in a background thread, so the main thread can block."""

    def __init__(self) -> None:
        self.loop, self.thread = _background_loop_start()

    def run(self, coro: Any, timeout: float = TIMEOUT) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)

    def submit(self, coro: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self.loop)

    def close(self) -> None:
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(TIMEOUT)
        self.loop.close()


async def _start_stub() -> ConnectStub:
    stub = ConnectStub(accept_window=5.0)
    await stub.__aenter__()
    return stub


async def _write_data(outcome: Any, payload: bytes) -> None:
    async with AsyncWriter.open(outcome) as writer:
        await writer.write(payload)


def _with_alarm(timeout: float) -> tuple[Any, Any]:
    """Install a SIGALRM timeout guard for a main-thread blocking test."""

    def handler(signum: int, frame: Any) -> None:
        raise TimeoutError("test timed out")

    return signal.signal(signal.SIGALRM, handler), signal.alarm(int(timeout))


@pytest.mark.skipif(not hasattr(signal, "SIGALRM"), reason="requires SIGALRM")
def test_keyboard_interrupt_cancels_only_the_blocked_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Characterization pinned on the old code: Ctrl-C cancels one call; download survives."""
    bg = _BackgroundLoop()
    stub = bg.run(_start_stub())
    path = "/event-loop/interrupt"
    outcome_box: dict[str, Any] = {}
    started = _signal_read_started(monkeypatch)
    cancel_interrupt = threading.Event()

    def accept_peer() -> None:
        outcome_box["outcome"] = bg.run(connect_once(stub, "write", path))

    def interrupter() -> None:
        deadline = time.monotonic() + TIMEOUT
        while not started.is_set():
            if time.monotonic() > deadline:
                return
            time.sleep(0.01)
        if cancel_interrupt.wait(0.05):
            return
        os.kill(os.getpid(), signal.SIGINT)

    old_alarm = _with_alarm(TIMEOUT)
    interrupt_thread = threading.Thread(target=interrupter, daemon=True)
    peer_thread = threading.Thread(target=accept_peer)
    interrupt_thread.start()
    peer_thread.start()
    try:
        reader = Reader(**sync_options(stub, path))
        with pytest.raises(KeyboardInterrupt):
            reader.read(10)
        peer_thread.join(TIMEOUT)
        assert not peer_thread.is_alive()
        outcome = outcome_box["outcome"]
        bg.run(_write_data(outcome, b"after interrupt"))
        assert reader.read() == b"after interrupt"
        reader.close()
    finally:
        cancel_interrupt.set()
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old_alarm[0])
        interrupt_thread.join(TIMEOUT)
        peer_thread.join(TIMEOUT)
        try:
            bg.run(stub.__aexit__(None, None, None))
        except Exception:
            pass
        bg.close()


@pytest.mark.skipif(not hasattr(signal, "SIGALRM"), reason="requires SIGALRM")
def test_keyboard_interrupt_on_shared_loop_cancels_only_the_calling_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bg = _BackgroundLoop()
    stub = bg.run(_start_stub())
    path_a = "/event-loop/shared-a"
    path_b = "/event-loop/shared-b"
    loop = EventLoopThread()
    outcome_a: dict[str, Any] = {}
    outcome_b: dict[str, Any] = {}
    state_b: dict[str, Any] = {}
    started = _signal_read_started(monkeypatch, expected=2)
    cancel_interrupt = threading.Event()

    def accept_peer(path: str, box: dict[str, Any]) -> None:
        box["outcome"] = bg.run(connect_once(stub, "write", path))

    def reader_b() -> None:
        reader = Reader(**sync_options(stub, path_b), event_loop=loop)
        state_b["reader"] = reader
        state_b["read"] = reader.read(10)

    def interrupter() -> None:
        deadline = time.monotonic() + TIMEOUT
        while not started.is_set():
            if time.monotonic() > deadline:
                return
            time.sleep(0.01)
        if cancel_interrupt.wait(0.05):
            return
        os.kill(os.getpid(), signal.SIGINT)

    old_alarm = _with_alarm(TIMEOUT)
    accept_a = threading.Thread(target=accept_peer, args=(path_a, outcome_a), daemon=True)
    accept_b = threading.Thread(target=accept_peer, args=(path_b, outcome_b), daemon=True)
    b_thread: threading.Thread | None = None
    interrupt_thread = threading.Thread(target=interrupter, daemon=True)
    try:
        accept_a.start()
        reader_a = Reader(**sync_options(stub, path_a), event_loop=loop)
        accept_a.join(TIMEOUT)
        assert "outcome" in outcome_a

        accept_b.start()
        b_thread, b_future = _spawn_thread(reader_b)
        while "reader" not in state_b and not b_future.done():
            time.sleep(0.01)
        assert "reader" in state_b
        interrupt_thread.start()
        with pytest.raises(KeyboardInterrupt):
            reader_a.read(10)
        interrupt_thread.join(TIMEOUT)
        accept_b.join(TIMEOUT)
        assert not b_future.done(), "interrupt cancelled another stream's call"

        bg.run(_write_data(outcome_b["outcome"], b"bee"))
        assert b_future.result(TIMEOUT) is None
        assert state_b["read"] == b"bee"
        reader_b_inst = state_b["reader"]
        assert reader_b_inst.read() == b""
        reader_b_inst.close()

        bg.run(_write_data(outcome_a["outcome"], b"ay"))
        assert reader_a.read() == b"ay"
        reader_a.close()
        assert loop.closed is False
    finally:
        cancel_interrupt.set()
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old_alarm[0])
        if b_thread is not None:
            b_thread.join(TIMEOUT)
        try:
            bg.run(stub.__aexit__(None, None, None))
        except Exception:
            pass
        bg.close()
        loop.close()


@pytest.mark.anyio
async def test_subprocess_global_loop_unclosed_stream_exits_cleanly() -> None:
    script = textwrap.dedent(
        """
        import sys
        import zebrastream.io.file as zfile

        LOOP = zfile.EventLoopThread()

        w = zfile.Writer(
            stream_path=sys.argv[2],
            access_token=sys.argv[3],
            connect_api_url=sys.argv[1],
            connect_timeout=10,
            event_loop=LOOP,
        )
        w.write(b"hello global")
        print("opened", flush=True)
        # exits without close() and without closing LOOP
        """
    )
    env = dict(os.environ, PYTHONPATH=SRC + os.pathsep + os.environ.get("PYTHONPATH", ""))
    async with ConnectStub(accept_window=5.0) as stub:
        stub.data_peer_wait = 1.0
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            script,
            stub.connect_api_url,
            PATH,
            stub.bearer_token,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            await _until(lambda: len(stub.wait_requests) >= 1)
            await connect_once(stub, "read", PATH)
            stdout, stderr = await asyncio.wait_for(proc.communicate(), 15)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        assert proc.returncode == 0, stderr.decode(errors="replace")
        assert b"opened" in stdout
        puts = [record for record in stub.data_requests if record.method == "PUT"]
        assert puts == []
        assert all(session.writer_body is None for session in stub._data_sessions.values())


def _wait_child(pid: int, timeout: float = TIMEOUT) -> int:
    deadline = time.monotonic() + timeout
    while True:
        try:
            waited, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            raise AssertionError("child process disappeared") from None
        if waited == pid:
            return status
        if time.monotonic() >= deadline:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)
            raise AssertionError("forked child timed out")
        time.sleep(0.01)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork")
@pytest.mark.parametrize("shared", [False, True], ids=["private", "shared"])
def test_fork_resets_loops_and_closes_prefork_streams_in_child(shared: bool) -> None:
    bg = _BackgroundLoop()
    stub = bg.run(_start_stub())
    loop = EventLoopThread() if shared else None
    path_pre = "/event-loop/prefork"
    path_child = "/event-loop/child"
    outcome_box: dict[str, Any] = {}

    def writer_options(path: str) -> dict[str, Any]:
        options = sync_options(stub, path)
        if loop is not None:
            options["event_loop"] = loop
        return options

    def accept_peer(path: str) -> Any:
        return bg.run(connect_once(stub, "read", path))

    pre_writer: Writer | None = None
    try:
        pre_thread, pre_future = _spawn_thread(lambda: Writer(**writer_options(path_pre)))
        # Wait for the pre-fork writer's Connect wait, then accept its peer.
        deadline = time.monotonic() + TIMEOUT
        while len(stub.wait_requests) < 1:
            assert time.monotonic() < deadline, "pre-fork wait did not arrive"
            time.sleep(0.01)
        outcome_box["reader"] = accept_peer(path_pre)
        pre_writer = pre_future.result(TIMEOUT)
        pre_thread.join(TIMEOUT)

        waits_before = len(stub.wait_requests)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:  # child
            try:
                if hasattr(signal, "SIGALRM"):
                    signal.alarm(int(TIMEOUT))
                with pytest.raises(ValueError, match="I/O operation on closed file"):
                    pre_writer.write(b"child-should-not-send")
                if not pre_writer.closed:
                    os._exit(4)
                pre_writer.close()

                with Reader(**writer_options(path_child)) as reader:
                    data = reader.read()
                if data != b"from parent":
                    os._exit(5)
                os._exit(0)
            except BaseException:
                os.write(2, traceback.format_exc().encode())
                os._exit(6)

        peer_future: Any = None
        try:
            # Wait for the child's new-stream Connect wait (watching the child
            # so an early exit fails fast), then serve its handshake.
            deadline = time.monotonic() + TIMEOUT
            child_status: int | None = None
            while len(stub.wait_requests) <= waits_before:
                waited, waited_status = os.waitpid(pid, os.WNOHANG)
                if waited == pid:
                    child_status = waited_status
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("timed out waiting for the child's Connect wait")
                time.sleep(0.01)
            if child_status is not None:
                assert os.WIFEXITED(child_status) and os.WEXITSTATUS(child_status) == 0, (
                    f"child exited early with status {child_status}"
                )
            peer_future = bg.submit(connect_once(stub, "write", path_child))
            outcome_box["child"] = peer_future.result(TIMEOUT)
            bg.run(_write_data(outcome_box["child"], b"from parent"))
            if child_status is None:
                child_status = _wait_child(pid)
            assert os.WIFEXITED(child_status), f"child did not exit cleanly: {child_status}"
            assert os.WEXITSTATUS(child_status) == 0, f"child exited with {os.WEXITSTATUS(child_status)}"

            # The parent's pre-fork stream is unaffected.
            pre_writer.write(b"parent")
            pre_writer.close()
            assert pre_writer.closed is True
            puts = {record.body for record in stub.data_requests if record.method == "PUT"}
            assert b"parent" in puts
            if loop is not None:
                assert loop.closed is False
        finally:
            if peer_future is not None and not peer_future.done():
                peer_future.cancel()
            try:
                waited, status = os.waitpid(pid, os.WNOHANG)
            except ChildProcessError:
                pass
            else:
                if waited == 0:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    os.waitpid(pid, 0)
    finally:
        if pre_writer is not None and not pre_writer.closed:
            try:
                pre_writer._abort()
            except Exception:
                pass
        if loop is not None:
            loop.close()
        try:
            bg.run(stub.__aexit__(None, None, None), timeout=5.0)
        except Exception:
            pass
        bg.close()


@pytest.mark.anyio
async def test_loop_close_interrupted_during_abort_still_stops_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = EventLoopThread()
    writer: Writer | None = None
    loop_thread: threading.Thread | None = None
    original_abort = zfile._AsyncInstanceManager.abort
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            writer = await _open_writer(stub, event_loop=loop)
            loop_thread = loop._thread
            assert loop_thread is not None and loop_thread.is_alive()

            def interrupted_abort(self: Any) -> None:
                raise KeyboardInterrupt

            monkeypatch.setattr(zfile._AsyncInstanceManager, "abort", interrupted_abort)
            close_future = _call_in_thread(loop.close)
            await _until(close_future.done)
            assert isinstance(close_future.exception(), KeyboardInterrupt)
            assert loop.closed is True
            assert not loop_thread.is_alive()
            await _await_future(_call_in_thread(loop.close), timeout=5.0)
    finally:
        monkeypatch.setattr(zfile._AsyncInstanceManager, "abort", original_abort)
        if loop_thread is not None and loop_thread.is_alive() and loop._portal is not None:
            zfile._stop_event_loop_portal(loop._portal, loop_thread)
        if loop.closed:
            loop._close_done.set()
        if writer is not None:
            try:
                writer._abort()
            except Exception:
                pass


@pytest.mark.anyio
async def test_loop_close_during_constructor_raises_runtime_error() -> None:
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:
        thread, future = _spawn_thread(lambda: Reader(**sync_options(stub, PATH), event_loop=loop))
        await _until(lambda: len(stub.wait_requests) >= 1)
        await _await_future(_call_in_thread(loop.close))
        with pytest.raises(RuntimeError, match="^event loop thread is closed$") as excinfo:
            await _await_future(future)
        assert excinfo.value.__cause__ is not None
        thread.join(TIMEOUT)
        assert loop.closed is True


@pytest.mark.anyio
async def test_loop_close_inside_decide_withdraws_pending_offer() -> None:
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:

        def decide(offer: Any) -> Any:
            loop.close()
            return zfile.Accept()

        thread, future = _spawn_thread(lambda: Reader(**sync_options(stub, PATH), decide=decide, event_loop=loop))
        await _until(lambda: len(stub.wait_requests) >= 1)
        peer_task = asyncio.create_task(connect_once(stub, "write", PATH))
        with pytest.raises(RuntimeError, match="^event loop thread is closed$") as excinfo:
            await _await_future(future)
        assert excinfo.value.__cause__ is not None
        with pytest.raises(PeerRejectedError):
            await asyncio.wait_for(peer_task, 5.0)
        assert stub.reject_requests
        thread.join(TIMEOUT)
        assert loop.closed is True


@pytest.mark.anyio
async def test_loop_close_racing_stream_close_raises_instead_of_losing_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:
        writer = await _open_writer(stub, event_loop=loop)
        writer.write(b"important data")
        stop_started = threading.Event()
        original_stop = AsyncWriter.stop

        async def slow_stop(self: Any) -> None:
            stop_started.set()
            await asyncio.sleep(10)
            await original_stop(self)

        monkeypatch.setattr(AsyncWriter, "stop", slow_stop)
        close_thread, close_future = _spawn_thread(writer.close)
        await _until(stop_started.is_set)
        await _await_future(_call_in_thread(loop.close))
        with pytest.raises(OSError, match="^close failed: event loop thread closed$") as excinfo:
            await _await_future(close_future)
        assert excinfo.value.__cause__ is not None
        close_thread.join(TIMEOUT)
        assert writer.closed is True
        puts = [record for record in stub.data_requests if record.method == "PUT"]
        assert puts == []
        assert all(session.writer_body is None for session in stub._data_sessions.values())


@pytest.mark.anyio
async def test_second_concurrent_loop_close_waits_for_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:
        writer = await _open_writer(stub, event_loop=loop)
        loop_thread = loop._thread
        assert loop_thread is not None
        abort_started = threading.Event()
        release_abort = threading.Event()
        original_abort = zfile._AsyncInstanceManager.abort

        def slow_abort(self: Any) -> None:
            abort_started.set()
            assert release_abort.wait(TIMEOUT)
            original_abort(self)

        monkeypatch.setattr(zfile._AsyncInstanceManager, "abort", slow_abort)
        first_thread, first_future = _spawn_thread(loop.close)
        try:
            await _until(abort_started.is_set)
            second_waiting = threading.Event()
            original_wait = loop._close_done.wait

            def wait(timeout: float | None = None) -> bool:
                second_waiting.set()
                return original_wait(timeout)

            monkeypatch.setattr(loop._close_done, "wait", wait)
            second_thread, second_future = _spawn_thread(loop.close)
            await _until(second_waiting.is_set)
            assert not second_future.done()
            release_abort.set()
            await _await_future(second_future)
            await _await_future(first_future)
            first_thread.join(TIMEOUT)
            second_thread.join(TIMEOUT)
        finally:
            release_abort.set()
            first_thread.join(TIMEOUT)
        assert loop.closed is True
        assert not loop_thread.is_alive()
        assert writer.closed is True


@pytest.mark.anyio
async def test_second_loop_close_on_loop_thread_does_not_wait_for_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:
        writer = await _open_writer(stub, event_loop=loop)
        abort_started = threading.Event()
        release_abort = threading.Event()
        original_abort = zfile._AsyncInstanceManager.abort

        def slow_abort(self: Any) -> None:
            abort_started.set()
            assert release_abort.wait(TIMEOUT)
            original_abort(self)

        monkeypatch.setattr(zfile._AsyncInstanceManager, "abort", slow_abort)
        first_thread, first_future = _spawn_thread(loop.close)
        try:
            await _until(abort_started.is_set)
            await _await_future(_call_in_thread(lambda: loop._call(loop.close)), timeout=5.0)
            assert loop.closed is True
            assert not first_future.done()
            release_abort.set()
            await _await_future(first_future)
            first_thread.join(TIMEOUT)
        finally:
            release_abort.set()
            loop._close_done.set()
            first_thread.join(5.0)
        assert writer.closed is True


def _block_read_ignoring_cancel(monkeypatch: pytest.MonkeyPatch) -> tuple[threading.Event, threading.Event]:
    """Make ``read_variable_block`` ignore cancellation until ``release`` is set."""
    release = threading.Event()
    started = threading.Event()
    original = AsyncReader.read_variable_block

    async def ignoring_cancel(self: AsyncReader, n: int) -> bytes:
        started.set()
        with anyio.CancelScope(shield=True):
            await asyncio.get_running_loop().run_in_executor(None, release.wait)
        return await original(self, n)

    monkeypatch.setattr(AsyncReader, "read_variable_block", ignoring_cancel)
    return release, started


@pytest.mark.anyio
async def test_close_timeout_abandons_call_that_ignores_cancellation(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io.file")
    release, started = _block_read_ignoring_cancel(monkeypatch)
    loop = EventLoopThread()
    loop_thread: threading.Thread | None = None
    read_future: concurrent.futures.Future[Any] | None = None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state, read_future, _outcome = await _start_blocked_reader(
                stub, PATH, event_loop=loop, read_started=started
            )
            loop_thread = loop._thread
            assert loop_thread is not None
            begin = time.monotonic()
            await _await_future(_call_in_thread(lambda: loop.close(timeout=0.5)))
            elapsed = time.monotonic() - begin
            assert elapsed < 2.0
            assert loop.closed is True
            assert state["reader"].closed is True
            messages = [record.getMessage() for record in caplog.records]
            assert "event loop thread did not stop within 0.5 s; abandoning it" in messages

            caplog.clear()
            second_begin = time.monotonic()
            loop.close(timeout=0.5)
            assert time.monotonic() - second_begin < 0.5
            assert loop.closed is True
            assert not [record for record in caplog.records if "abandoning it" in record.getMessage()]
    finally:
        release.set()
        if read_future is not None:
            await _await_future(read_future, timeout=5.0)
        if loop_thread is not None:
            loop_thread.join(TIMEOUT)


@pytest.mark.anyio
async def test_close_none_waits_for_call_that_ignores_cancellation(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io.file")
    release, started = _block_read_ignoring_cancel(monkeypatch)
    loop = EventLoopThread()
    loop_thread: threading.Thread | None = None
    read_future: concurrent.futures.Future[Any] | None = None
    try:
        async with ConnectStub(accept_window=5.0) as stub:
            state, read_future, _outcome = await _start_blocked_reader(
                stub, PATH, event_loop=loop, read_started=started
            )
            loop_thread = loop._thread
            assert loop_thread is not None
            close_future = _call_in_thread(lambda: loop.close(timeout=None))
            manager = state["reader"]._async_manager
            assert manager is not None
            portal = manager.portal
            await _until(lambda: portal._closed)
            assert not close_future.done()
            assert loop.closed is True

            release_timer = threading.Timer(0.05, release.set)
            release_timer.start()
            try:
                await _await_future(close_future, timeout=5.0)
            finally:
                release_timer.cancel()
            assert loop.closed is True
            assert not [record for record in caplog.records if "abandoning it" in record.getMessage()]
    finally:
        release.set()
        if read_future is not None:
            await _await_future(read_future, timeout=5.0)
        if loop_thread is not None:
            loop_thread.join(TIMEOUT)


@pytest.mark.anyio
async def test_close_normal_loop_is_not_slowed(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io.file")
    assert inspect.signature(EventLoopThread.close).parameters["timeout"].default == 10.0
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:
        writer = await _open_writer(stub, event_loop=loop)
        loop_thread = loop._thread
        assert loop_thread is not None
        begin = time.monotonic()
        await _await_future(_call_in_thread(lambda: loop.close(timeout=5.0)))
        assert time.monotonic() - begin < 2.0
        assert loop.closed is True
        assert writer.closed is True
        assert not loop_thread.is_alive()
        assert not [record for record in caplog.records if "abandoning it" in record.getMessage()]


@pytest.mark.anyio
async def test_second_concurrent_close_respects_its_own_timeout(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="zebrastream.io.file")
    loop = EventLoopThread()
    async with ConnectStub(accept_window=5.0) as stub:
        writer = await _open_writer(stub, event_loop=loop)
        loop_thread = loop._thread
        assert loop_thread is not None
        abort_started = threading.Event()
        release_abort = threading.Event()
        original_abort = zfile._AsyncInstanceManager.abort

        def slow_abort(self: Any) -> None:
            abort_started.set()
            assert release_abort.wait(TIMEOUT)
            original_abort(self)

        monkeypatch.setattr(zfile._AsyncInstanceManager, "abort", slow_abort)
        first_thread, first_future = _spawn_thread(lambda: loop.close(timeout=5.0))
        try:
            await _until(abort_started.is_set)
            begin = time.monotonic()
            second_thread, second_future = _spawn_thread(lambda: loop.close(timeout=0.2))
            await _await_future(second_future, timeout=5.0)
            assert time.monotonic() - begin < 2.0
            second_thread.join(TIMEOUT)
            assert loop.closed is True
            assert not first_future.done()
            messages = [record.getMessage() for record in caplog.records]
            assert "event loop thread did not stop within 0.2 s; abandoning it" in messages
            release_abort.set()
            await _await_future(first_future, timeout=5.0)
            first_thread.join(TIMEOUT)
        finally:
            release_abort.set()
            first_thread.join(TIMEOUT)
        assert not loop_thread.is_alive()
        assert writer.closed is True


def test_stream_portal_close_releases_lease_when_interrupted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeManager:
        _is_closed = True

    loop = EventLoopThread()
    token = loop._lease(_FakeManager())
    portal = zfile._StreamPortal(loop, token)
    portal._in_flight.add(zfile._InFlightCall())

    def interrupted_wait(timeout: float | None = None) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(portal._condition, "wait", interrupted_wait)
    try:
        with pytest.raises(KeyboardInterrupt):
            portal.close()
        assert token not in loop._tokens
    finally:
        loop.close()


def test_loop_del_on_its_own_loop_thread_hands_off_stop() -> None:
    class _FakeManager:
        _is_closed = True

    class _Owner:
        pass

    loop = EventLoopThread()
    owner = _Owner()
    owner.loop = loop  # type: ignore[attr-defined]
    owner.me = owner  # type: ignore[attr-defined]
    token = loop._lease(_FakeManager())
    loop._release(token)
    portal = loop._portal
    loop_thread = loop._thread
    assert portal is not None and loop_thread is not None
    assert loop_thread.is_alive()

    gc.disable()
    try:
        del owner, loop
        gc.enable()
        portal.call(gc.collect)
        deadline = time.monotonic() + 5.0
        while loop_thread.is_alive():
            assert time.monotonic() < deadline, "event loop thread was not stopped after handoff"
            time.sleep(0.01)
    finally:
        gc.enable()
        if loop_thread.is_alive():
            try:
                zfile._stop_event_loop_portal(portal, loop_thread)
            except Exception:
                pass
